// Package redisbroker provides Redis-backed implementations of the broker,
// presence store, and cluster control-plane adapters.
//
// Delivery: cluster command requests travel to the target incarnation's
// Redis Stream inbox (ml:cluster:cmd:stream:{nodeID}:{incarnationID}; in
// Redis Cluster mode the command-bus prefixes carry the {messageloop} hash
// tag) and are
// consumed through a per-stream consumer group (XREADGROUP + XAUTOCLAIM +
// XACK), giving at-least-once delivery with command-id dedupe (PR-KA-C3).
// Command results still travel over Redis Pub/Sub reply channels. Both
// directions are signed with HMAC-SHA256 (PR-KA-B4, see
// internal/cluster/hmac). The
// key comes from node configuration only (cluster.hmac_key or
// cluster.hmac_key_file) and is never written to Redis. Being able to write
// to the Redis instance is NOT enough to inject disconnect/takeover/publish
// commands: unsigned, badly signed, or skewed (±30s) envelopes are rejected
// before claiming or handling, and forged replies are discarded by the
// waiting sender. Commands still carry an IssuedBy audit field (sender
// NodeID); it is forgeable, sits outside the signed bytes, and is
// informational only. Redis network isolation remains defense in depth, but
// it is no longer the only boundary.
package redisbroker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"sync/atomic"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/deeplooplabs/messageloop/internal/cluster"
	clusterhmac "github.com/deeplooplabs/messageloop/internal/cluster/hmac"
	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/log"
	"github.com/deeplooplabs/messageloop/internal/metrics"
)

const (
	clusterCommandStreamPrefix = "ml:cluster:cmd:stream:"
	clusterCommandReplyPrefix  = "ml:cluster:cmd:reply:"
	clusterCommandStatePrefix  = "ml:cluster:cmd:state:"
	clusterCommandReplyKey     = "reply_channel"
	// clusterCommandGroupName is the fixed consumer group each inbox stream
	// carries; the consumer name is the incarnation ID (one live consumer per
	// incarnation).
	clusterCommandGroupName = "inbox"
	// clusterCommandStreamPayloadField is the single stream entry field
	// holding the command envelope JSON (including its Signature).
	clusterCommandStreamPayloadField = "payload"
	defaultCommandTimeout            = 5 * time.Second
	defaultCommandStateTTL           = 10 * time.Minute
	// DefaultTakeoverCommandTimeout is the send budget of the takeover
	// command family (takeover + its rollback re-activation) applied when
	// cluster.takeover_timeout is not injected (S1M-14, design §3.3 resume:
	// a dead owner's takeover fails in ~2s instead of hanging the full
	// generic command timeout on every resuming session).
	DefaultTakeoverCommandTimeout = 2 * time.Second
)

// Command bus tunables are variables (not constants) so tests can shorten
// them; the documented production defaults are set below.
var (
	// clusterCommandHandlerConcurrency bounds the number of cluster command
	// handlers running concurrently per node. The reader loop blocks on this
	// semaphore before dispatching, so at most this many commands run at
	// once and no command is dropped when the bus is saturated.
	clusterCommandHandlerConcurrency = 128
	// clusterCommandClaimLeaseTTL is the TTL of a pending command claim.
	// A crashed owner's claim expires within this window, after which a
	// later sender can re-claim the command instead of being locked in
	// pending for the full terminal-state TTL (defaultCommandStateTTL).
	clusterCommandClaimLeaseTTL = 30 * time.Second
	// clusterCommandClaimRenewInterval is how often an in-flight owner
	// renews its claim lease while the handler is still running.
	clusterCommandClaimRenewInterval = 10 * time.Second
	// clusterCommandHandlerTimeout bounds each handler execution. A stuck
	// handler (e.g. a blocked survey write) produces a terminal
	// CLUSTER_COMMAND_TIMEOUT result instead of pinning the command in
	// pending forever. NOTE: a handler that ignores its context keeps
	// occupying its concurrency slot until it returns; handlers must honor
	// ctx cancellation.
	clusterCommandHandlerTimeout = 10 * time.Second
	// clusterCommandReconnectBaseBackoff is the initial delay before the
	// first cluster command bus reconnection attempt. Variable so tests can
	// shorten it.
	clusterCommandReconnectBaseBackoff = 1 * time.Second
	// clusterCommandStreamMaxLen bounds each per-incarnation inbox stream via
	// approximate MAXLEN trimming on XADD, so an inbox cannot grow without
	// bound. Variable so tests can tune it.
	clusterCommandStreamMaxLen int64 = 10000
	// clusterCommandReadBlockTimeout is the XREADGROUP block timeout. When it
	// elapses with no new entries the reader runs an XAUTOCLAIM pass for
	// crash redelivery, so this also bounds the redelivery cadence. Variable
	// so tests can shorten it.
	clusterCommandReadBlockTimeout = 2 * time.Second
	// clusterCommandReadCount bounds the entries fetched per XREADGROUP or
	// XAUTOCLAIM call.
	clusterCommandReadCount int64 = 32
)

type redisClusterCommandBus struct {
	client        redis.UniversalClient
	opts          *Options
	nodeID        string
	incarnationID string
	// hmacKey signs and verifies every command/result envelope. It is copied
	// at construction and never written to Redis, logs, or metrics.
	hmacKey []byte
	// now is the clock used for IssuedAt stamping and skew checks; tests may
	// replace it. Nil means time.Now.
	now func() time.Time

	mu        sync.RWMutex
	handler   cluster.ClusterCommandHandler
	cancel    context.CancelFunc
	readerWG  sync.WaitGroup
	handlerWG sync.WaitGroup
	metrics   *metrics.Metrics
	start     bool
	stop      bool
	// commandTimeouts holds the per-command-type send budgets (S1M-14): the
	// takeover family is seeded with DefaultTakeoverCommandTimeout at
	// construction and overridden via SetTakeoverCommandTimeout; entries
	// absent or non-positive fall back to defaultCommandTimeout. Guarded by
	// mu.
	commandTimeouts map[cluster.ClusterCommandType]time.Duration

	// --- S1M-15 stable reply link (design §3.3:290-292) ---
	// One long-lived Pub/Sub subscription per SENDING node, on
	// clusterCommandReplyPrefix + its own incarnation ID. A single receiver
	// goroutine owns the subscription and dispatches every reply payload by
	// command_id through the pending table, so a takeover storm pays one
	// SUBSCRIBE for the process lifetime instead of one per command. The
	// pending table and lifecycle fields are guarded by replyLinkMu /
	// pendingMu respectively.
	replyLinkMu   sync.Mutex
	replyLaunched bool
	replyCancel   context.CancelFunc
	replyWG       sync.WaitGroup
	// replyReady is closed by the receiver goroutine once the stable
	// subscription is confirmed; SendCommand waits on it (bounded by the
	// command budget) so a command is only enqueued while this sender can
	// actually hear the reply. It is replaced with a fresh channel at the
	// top of every reconnect attempt.
	replyReady chan struct{}

	pendingMu sync.Mutex
	// pending maps command_id → waiter for commands enqueued but not yet
	// resolved. The receiver goroutine routes each verified reply into the
	// matching waiter; SendCommand removes its waiter when the wait ends.
	pending map[string]*commandReplyWaiter

	// disconnects counts unexpected stream-reader failures (reconnect
	// attempts); exposed for tests and operators.
	disconnects atomic.Uint64
}

// commandReplyWaiter receives the terminal result of one in-flight command
// from the reply-link receiver goroutine. Buffer capacity one is exact: the
// dispatcher delivers at most one resolvable event per command (a terminal
// result or the link-lost signal) — in-progress replies are dropped at the
// dispatcher because a waiting sender keeps waiting without them (P1-9).
type commandReplyWaiter struct {
	deliveries chan replyDelivery
}

// replyDelivery is one event routed to a waiter: a verified terminal result,
// or (lost) the transport-failure signal of a broken reply link.
type replyDelivery struct {
	result *cluster.ClusterCommandResult
	lost   bool
}

func (w *commandReplyWaiter) deliver(d replyDelivery) {
	select {
	case w.deliveries <- d:
	default:
		// A waiter receives at most one resolvable event; a second one means
		// the wait already ended. Never let a stuck waiter block the single
		// receiver goroutine.
	}
}

// minClusterCommandHMACKeyBytes is the minimum HMAC key length accepted by
// the bus. config.Validate rejects shorter keys first; the bus re-checks so a
// misconfigured process can never start an unprotected bus.
const minClusterCommandHMACKeyBytes = 32

// NewClusterCommandBus returns a Redis-backed request/reply ClusterCommandBus.
// hmacKey (at least 32 bytes) signs every outgoing envelope and gates every
// incoming one; Start fails when it is missing or too short.
//
// The takeover command family carries the 2s budget of
// DefaultTakeoverCommandTimeout from construction (S1M-14, design §3.3
// resume: cluster.takeover_timeout default); cmd wiring overrides it via
// SetTakeoverCommandTimeout. The remaining command types keep
// defaultCommandTimeout.
func NewClusterCommandBus(cfg config.RedisConfig, nodeID, incarnationID string, hmacKey []byte) cluster.ClusterCommandBus {
	opts := NewOptions(cfg)
	return &redisClusterCommandBus{
		client:        newRedisClient(opts),
		opts:          opts,
		nodeID:        nodeID,
		incarnationID: incarnationID,
		hmacKey:       append([]byte(nil), hmacKey...),
		now:           time.Now,
		pending:       make(map[string]*commandReplyWaiter),
		commandTimeouts: map[cluster.ClusterCommandType]time.Duration{
			cluster.ClusterCommandTakeover:        DefaultTakeoverCommandTimeout,
			cluster.ClusterCommandReactivateLease: DefaultTakeoverCommandTimeout,
		},
	}
}

// SetTakeoverCommandTimeout overrides the send budget of the takeover
// command family (takeover + rollback re-activation). Non-positive values
// are ignored so a parse failure in cmd wiring cannot strip the budget.
func (b *redisClusterCommandBus) SetTakeoverCommandTimeout(d time.Duration) {
	if d <= 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, cmdType := range []cluster.ClusterCommandType{cluster.ClusterCommandTakeover, cluster.ClusterCommandReactivateLease} {
		b.commandTimeouts[cmdType] = d
	}
}

// commandTimeout returns the effective send budget for one command type.
func (b *redisClusterCommandBus) commandTimeout(cmdType cluster.ClusterCommandType) time.Duration {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if d, ok := b.commandTimeouts[cmdType]; ok && d > 0 {
		return d
	}
	return defaultCommandTimeout
}

// nowTime returns the current time on the bus clock.
func (b *redisClusterCommandBus) nowTime() time.Time {
	if b.now != nil {
		return b.now()
	}
	return time.Now()
}

func (b *redisClusterCommandBus) SetHandler(handler cluster.ClusterCommandHandler) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.handler = handler
}

func (b *redisClusterCommandBus) SetMetrics(metrics *metrics.Metrics) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.metrics = metrics
}

func (b *redisClusterCommandBus) Start(ctx context.Context) error {
	b.mu.Lock()
	if b.start {
		b.mu.Unlock()
		return nil
	}
	if len(b.hmacKey) < minClusterCommandHMACKeyBytes {
		b.mu.Unlock()
		return fmt.Errorf("cluster command bus requires an HMAC key of at least %d bytes", minClusterCommandHMACKeyBytes)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	if err := b.client.Ping(pingCtx).Err(); err != nil {
		cancel()
		b.mu.Unlock()
		return err
	}
	cancel()

	busCtx, busCancel := context.WithCancel(ctx)
	b.cancel = busCancel
	b.start = true
	b.mu.Unlock()

	// Bound concurrent command handling: the reader blocks on the semaphore
	// before dispatching, so at most clusterCommandHandlerConcurrency
	// commands run at once and none is dropped under load.
	sem := make(chan struct{}, clusterCommandHandlerConcurrency)
	confirmed := make(chan error, 1)
	replyConfirmed := make(chan error, 1)

	b.readerWG.Add(1)
	go func() {
		defer b.readerWG.Done()
		// runCommandReaderWithRetry reports the first consumer-group creation
		// outcome on confirmed itself; later outcomes are absorbed by the
		// retry loop. Its only non-nil return is that same first-creation
		// error, already delivered on confirmed and acted on by the Start
		// select below, so the return value carries nothing new here.
		_ = b.runCommandReaderWithRetry(busCtx, sem, confirmed)
	}()

	// S1M-15: the stable reply link is part of Start's setup gates — a bus
	// that cannot hear its replies is broken, so the first subscription
	// attempt must succeed before Start returns (cluster startup rolls back
	// on component start errors). The link itself is started lazily-shared
	// with SendCommand: whichever comes first launches the single receiver
	// goroutine, and only the launcher reports the first-attempt outcome.
	linkLaunchedHere, err := b.ensureReplyLink(replyConfirmed)
	if err != nil {
		busCancel()
		b.mu.Lock()
		b.start = false
		b.cancel = nil
		b.mu.Unlock()
		b.readerWG.Wait()
		return err
	}

	// Both setup gates report their first outcome so Start can surface setup
	// failures synchronously; later failures are absorbed by the retry loops.
	confirmedGates := 1 // the inbox reader's consumer-group gate
	if linkLaunchedHere {
		confirmedGates++
	}
	for confirmedGates > 0 {
		select {
		case err := <-confirmed:
			if err != nil {
				b.rollbackStart(busCancel)
				return err
			}
			confirmedGates--
		case err := <-replyConfirmed:
			if err != nil {
				b.rollbackStart(busCancel)
				return err
			}
			confirmedGates--
		case <-ctx.Done():
			b.rollbackStart(busCancel)
			return ctx.Err()
		}
	}
	return nil
}

// rollbackStart undoes a failed Start: the bus context and the reply link
// are cancelled and both goroutine families are joined before Start returns,
// leaving the bus retryable (start=false).
func (b *redisClusterCommandBus) rollbackStart(busCancel context.CancelFunc) {
	busCancel()
	b.mu.Lock()
	b.start = false
	b.cancel = nil
	b.mu.Unlock()
	b.stopReplyLink()
	b.readerWG.Wait()
	b.replyWG.Wait()
}

// runCommandReaderWithRetry keeps the inbox stream reader alive, re-creating
// the consumer group and reconnecting with exponential backoff after
// unexpected failures. The outcome of the first consumer-group creation is
// reported on confirmed (nil once the group is live, or an error when the
// first attempt fails) so Start can fail synchronously. It returns nil once
// the bus is stopped.
func (b *redisClusterCommandBus) runCommandReaderWithRetry(ctx context.Context, sem chan struct{}, confirmed chan<- error) error {
	backoff := clusterCommandReconnectBaseBackoff
	const maxBackoff = 30 * time.Second
	first := true
	for {
		err := b.ensureConsumerGroup(ctx)
		if err == nil {
			// The first successful group creation unblocks Start; later
			// reconnects must not touch the confirmed channel again (Start
			// has returned and nobody drains it).
			if first {
				first = false
				confirmed <- nil
			}
			err = b.runCommandReader(ctx, sem)
			if err == nil {
				// runCommandReader returns nil only on intentional shutdown.
				return nil
			}
		} else if first {
			confirmed <- err
			return err
		}
		if ctx.Err() != nil || b.stopped() {
			return nil
		}
		log.WarnContext(ctx, "cluster command stream reader failed, retrying",
			"error", err, "backoff", backoff, "node_id", b.nodeID)
		b.recordCommandBusDisconnect()
		if !b.waitReconnectBackoff(ctx, &backoff, maxBackoff) {
			return nil
		}
	}
}

// ensureConsumerGroup creates the inbox stream's consumer group (and the
// stream itself via MKSTREAM) starting at the beginning of the stream, so
// entries XADDed before the group existed are still delivered. An existing
// group (BUSYGROUP) is not an error.
func (b *redisClusterCommandBus) ensureConsumerGroup(ctx context.Context) error {
	err := b.client.XGroupCreateMkStream(ctx, b.streamKey(b.nodeID, b.incarnationID), clusterCommandGroupName, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

// runCommandReader drains the inbox stream and dispatches each command to a
// bounded handler goroutine, XACKing the entry once handling returns. It
// returns nil when ctx is cancelled (the bus is shutting down) and an error
// when the stream read fails unexpectedly, so the caller can reconnect.
func (b *redisClusterCommandBus) runCommandReader(ctx context.Context, sem chan struct{}) error {
	streamKey := b.streamKey(b.nodeID, b.incarnationID)
	consumer := b.consumerName()
	for {
		// Crash redelivery: pull entries pending longer than the claim lease
		// TTL back to this consumer and run them through the same handling
		// path; command-id dedupe bounds side effects to one execution.
		if err := b.autoClaimPending(ctx, sem, streamKey, consumer); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		streams, err := b.client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    clusterCommandGroupName,
			Consumer: consumer,
			Streams:  []string{streamKey, ">"},
			Count:    clusterCommandReadCount,
			Block:    clusterCommandReadBlockTimeout,
		}).Result()
		if err != nil {
			if errors.Is(err, redis.Nil) {
				continue
			}
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		for _, stream := range streams {
			for _, message := range stream.Messages {
				b.dispatchStreamMessage(ctx, sem, streamKey, message)
			}
		}
	}
}

// autoClaimPending transfers entries idle in the pending list for at least
// clusterCommandClaimLeaseTTL to this consumer and dispatches them.
func (b *redisClusterCommandBus) autoClaimPending(ctx context.Context, sem chan struct{}, streamKey, consumer string) error {
	start := "0-0"
	for {
		messages, next, err := b.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream:   streamKey,
			Group:    clusterCommandGroupName,
			Consumer: consumer,
			MinIdle:  clusterCommandClaimLeaseTTL,
			Start:    start,
			Count:    clusterCommandReadCount,
		}).Result()
		if err != nil {
			return err
		}
		for _, message := range messages {
			b.dispatchStreamMessage(ctx, sem, streamKey, message)
		}
		if next == "0" || next == "0-0" {
			return nil
		}
		start = next
	}
}

// dispatchStreamMessage runs one stream entry through handleMessage on a
// bounded handler goroutine and XACKs it afterwards. The ACK happens for
// every outcome — success, handler failure, missing handler, and HMAC
// rejection alike — so a poison message is not redelivered forever; entries
// whose payload was trimmed by the approximate MAXLEN are ACKed without
// handling.
func (b *redisClusterCommandBus) dispatchStreamMessage(ctx context.Context, sem chan struct{}, streamKey string, message redis.XMessage) {
	sem <- struct{}{}
	b.handlerWG.Add(1)
	go func() {
		defer b.handlerWG.Done()
		defer func() { <-sem }()
		if payload, ok := message.Values[clusterCommandStreamPayloadField].(string); ok {
			b.handleMessage(ctx, payload)
		}
		if err := b.client.XAck(ctx, streamKey, clusterCommandGroupName, message.ID).Err(); err != nil && ctx.Err() == nil {
			log.WarnContext(ctx, "failed to ack cluster command stream entry",
				"stream", streamKey, "entry_id", message.ID, "error", err)
		}
	}()
}

// recordCommandBusDisconnect counts an unexpected bus disconnect (the Warn
// log lives in the retry loop).
func (b *redisClusterCommandBus) recordCommandBusDisconnect() {
	b.disconnects.Add(1)
}

// stopped reports whether Shutdown has been called, i.e. reconnection must
// stop even though ctx may not be cancelled yet.
func (b *redisClusterCommandBus) stopped() bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.stop
}

// waitReconnectBackoff sleeps for the current backoff and doubles it (capped)
// for the next attempt. Returns false when ctx is done, i.e. the caller must
// stop retrying.
func (b *redisClusterCommandBus) waitReconnectBackoff(ctx context.Context, backoff *time.Duration, maxBackoff time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(*backoff):
	}
	*backoff *= 2
	if *backoff > maxBackoff {
		*backoff = maxBackoff
	}
	return true
}

// --- S1M-15 stable reply link ---

// ensureReplyLink lazily launches the single reply-link receiver goroutine.
// The returned launched flag reports whether THIS call created the goroutine:
// only that caller (Start) consumes the first-attempt outcome on confirmed —
// a lazy SendCommand launch passes confirmed=nil and never reports. A shut
// down bus refuses to relaunch.
func (b *redisClusterCommandBus) ensureReplyLink(confirmed chan<- error) (bool, error) {
	b.replyLinkMu.Lock()
	defer b.replyLinkMu.Unlock()
	if b.replyLaunched {
		return false, nil
	}
	if b.stopped() {
		return false, errors.New("cluster command bus is shut down")
	}
	// The link outlives Start's caller context: it must keep serving
	// SendCommand callers that run outside a started bus (tests, pre-Start
	// sends) and is torn down by Shutdown via stopReplyLink.
	linkCtx, cancel := context.WithCancel(context.Background())
	b.replyCancel = cancel
	b.replyReady = make(chan struct{})
	b.replyLaunched = true
	b.replyWG.Add(1)
	go func() {
		defer b.replyWG.Done()
		b.runReplyLink(linkCtx, confirmed)
	}()
	return true, nil
}

// stopReplyLink cancels the reply-link receiver goroutine (no-op when it was
// never launched). Called by Shutdown and by a failed Start's rollback.
func (b *redisClusterCommandBus) stopReplyLink() {
	b.replyLinkMu.Lock()
	defer b.replyLinkMu.Unlock()
	if !b.replyLaunched {
		return
	}
	if b.replyCancel != nil {
		b.replyCancel()
	}
	b.replyLaunched = false
}

// markReplyReady closes the current readiness signal under the link lock;
// called once the stable subscription is confirmed.
func (b *redisClusterCommandBus) markReplyReady() {
	b.replyLinkMu.Lock()
	defer b.replyLinkMu.Unlock()
	if b.replyReady != nil {
		select {
		case <-b.replyReady:
		default:
			close(b.replyReady)
		}
	}
}

// resetReplyReady replaces the readiness signal with a fresh un-closed
// channel at the top of a reconnect attempt, so SendCommand callers wait
// for the next successful subscription instead of a stale closed channel.
func (b *redisClusterCommandBus) resetReplyReady() {
	b.replyLinkMu.Lock()
	defer b.replyLinkMu.Unlock()
	b.replyReady = make(chan struct{})
}

// currentReplyReady returns the current readiness signal.
func (b *redisClusterCommandBus) currentReplyReady() <-chan struct{} {
	b.replyLinkMu.Lock()
	defer b.replyLinkMu.Unlock()
	return b.replyReady
}

// runReplyLink keeps the stable reply subscription alive with the same
// reconnect discipline as the inbox stream reader: exponential backoff and a
// disconnect count for operators. The first-attempt outcome is reported on
// confirmed by runReplyLinkOnce (nil once subscribed, or the error when that
// attempt fails); a Start-gated first failure exits immediately so the Start
// rollback can join this goroutine. Every exit — broken subscription,
// backoff interruption, or clean shutdown — resolves the in-flight pending
// commands through the UNKNOWN path, the transport-failure semantics of the
// per-command reply channels this link replaced (design §3.3:290-292).
func (b *redisClusterCommandBus) runReplyLink(ctx context.Context, confirmed chan<- error) {
	backoff := clusterCommandReconnectBaseBackoff
	const maxBackoff = 30 * time.Second
	first := true
	for {
		err := b.runReplyLinkOnce(ctx, confirmed)
		firstGated := first && confirmed != nil
		first = false
		confirmed = nil // consumed by runReplyLinkOnce either way
		if ctx.Err() != nil || b.stopped() {
			b.resolvePendingLinkLost()
			return
		}
		// The subscription broke: replies published while it was down are
		// lost, so in-flight commands must not hang until their deadlines.
		b.resolvePendingLinkLost()
		if firstGated {
			// The Start-gated first attempt failed: Start has received the
			// error and rolls back; join it instead of retrying.
			return
		}
		b.recordCommandBusDisconnect()
		log.WarnContext(ctx, "cluster command reply link failed, retrying",
			"error", err, "backoff", backoff, "node_id", b.nodeID)
		if !b.waitReconnectBackoff(ctx, &backoff, maxBackoff) {
			b.resolvePendingLinkLost()
			return
		}
		b.resetReplyReady()
	}
}

// runReplyLinkOnce subscribes to this sender's stable reply channel and
// dispatches received payloads until an error (or shutdown) ends the
// subscription. It reports the subscription outcome on confirmed — nil once
// the subscription is confirmed (Start's setup gate), or the failure — and
// returns nil only on ctx cancellation.
func (b *redisClusterCommandBus) runReplyLinkOnce(ctx context.Context, confirmed chan<- error) error {
	pubsub := b.client.Subscribe(ctx, b.replyChannel())
	defer func() { _ = pubsub.Close() }()
	// go-redis's blocking read (ReceiveTimeout with no per-call deadline)
	// does not observe context cancellation on an idle connection: watch the
	// context here and close the Pub/Sub so the read unblocks at once — the
	// receiver must react to shutdown within the Shutdown budget, not on the
	// next inbound message.
	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	go func() {
		<-watchCtx.Done()
		_ = pubsub.Close()
	}()
	if _, err := pubsub.Receive(ctx); err != nil {
		if confirmed != nil {
			confirmed <- err
		}
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	b.markReplyReady()
	if confirmed != nil {
		confirmed <- nil
	}
	for {
		msg, err := pubsub.ReceiveMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		b.dispatchReply(ctx, msg.Payload)
	}
}

// dispatchReply routes one reply payload to its pending waiter: unsigned or
// badly signed replies are recorded and dropped (never returned to a
// waiting sender), non-terminal replies are dropped because a waiting sender
// keeps waiting without them (P1-9), and a command id without a waiter is a
// late reply whose sender already resolved (deadline, shutdown, or a lost
// link). Only terminal, correctly signed results are delivered.
func (b *redisClusterCommandBus) dispatchReply(ctx context.Context, payload string) {
	result := &cluster.ClusterCommandResult{}
	if err := json.Unmarshal([]byte(payload), result); err != nil {
		log.WarnContext(ctx, "cluster command reply payload is not a result",
			"error", err, "node_id", b.nodeID)
		return
	}
	// A forged or unsigned reply is not a reply: record the rejection and
	// drop it — the command keeps waiting until its deadline (which resolves
	// to unknown_final_state), never to a forged succeeded. Same gate the
	// per-command wait loop enforced before S1M-15.
	if err := clusterhmac.VerifyResult(b.hmacKey, result, b.nowTime()); err != nil {
		b.recordHMACReject(ctx, "reply", result.CommandID, err)
		return
	}
	// A pending/in_progress reply is not an answer (P1-9): the dedupe branch
	// publishes it when a duplicate delivery finds the command still
	// executing. Returning it made the sender read "still running" as a
	// failure while the side effect was happening — dropping it keeps the
	// wait until the terminal result or the deadline.
	if !result.Status.IsTerminal() {
		return
	}
	if waiter := b.lookupPending(result.CommandID); waiter != nil {
		waiter.deliver(replyDelivery{result: result})
	}
}

// registerPending installs a waiter for the command id.
func (b *redisClusterCommandBus) registerPending(commandID string) *commandReplyWaiter {
	waiter := &commandReplyWaiter{deliveries: make(chan replyDelivery, 1)}
	b.pendingMu.Lock()
	b.pending[commandID] = waiter
	b.pendingMu.Unlock()
	return waiter
}

// unregisterPending removes the waiter once its SendCommand wait ended.
func (b *redisClusterCommandBus) unregisterPending(commandID string) {
	b.pendingMu.Lock()
	delete(b.pending, commandID)
	b.pendingMu.Unlock()
}

// lookupPending returns the waiter registered for the command id, or nil.
func (b *redisClusterCommandBus) lookupPending(commandID string) *commandReplyWaiter {
	b.pendingMu.Lock()
	defer b.pendingMu.Unlock()
	return b.pending[commandID]
}

// resolvePendingLinkLost delivers the transport-failure signal to every
// in-flight waiter; each SendCommand resolves through the stored terminal
// state if one was persisted, else unknown_final_state.
func (b *redisClusterCommandBus) resolvePendingLinkLost() {
	b.pendingMu.Lock()
	waiters := make([]*commandReplyWaiter, 0, len(b.pending))
	for _, waiter := range b.pending {
		waiters = append(waiters, waiter)
	}
	b.pendingMu.Unlock()
	for _, waiter := range waiters {
		waiter.deliver(replyDelivery{lost: true})
	}
}

func (b *redisClusterCommandBus) Shutdown(ctx context.Context) error {
	b.mu.Lock()
	if b.stop {
		b.mu.Unlock()
		return nil
	}
	b.stop = true
	if b.cancel != nil {
		b.cancel()
	}
	b.mu.Unlock()
	// S1M-15: cancel the reply link too — its exit resolves in-flight
	// commands through the UNKNOWN path so waiting senders never hang on a
	// bus that is going away.
	b.stopReplyLink()

	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		b.readerWG.Wait()
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-readerDone:
	}
	handlersDone := make(chan struct{})
	go func() {
		defer close(handlersDone)
		b.handlerWG.Wait()
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-handlersDone:
	}
	replyDone := make(chan struct{})
	go func() {
		defer close(replyDone)
		b.replyWG.Wait()
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-replyDone:
	}
	// Delete this incarnation's inbox stream and its consumer group
	// (P1-18): the stream key is incarnation-scoped and never read again
	// after this process dies, so leaving it behind leaked one stream (plus
	// group, plus any undrained entries) per restart. Deleting our OWN
	// incarnation's stream is safe — no other node reads it; a crashed
	// process's stream is cleaned up by nothing yet and expires only via
	// MaxLen pressure, which is acceptable (the lease TTL already fences it).
	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cleanupCancel()
	ownStream := b.streamKey(b.nodeID, b.incarnationID)
	if err := b.client.XGroupDestroy(cleanupCtx, ownStream, clusterCommandGroupName).Err(); err != nil && err != redis.Nil {
		log.WarnContext(cleanupCtx, "failed to destroy the inbox consumer group on shutdown", "stream", ownStream, "error", err)
	}
	if err := b.client.Del(cleanupCtx, ownStream).Err(); err != nil {
		log.WarnContext(cleanupCtx, "failed to delete the inbox stream on shutdown", "stream", ownStream, "error", err)
	}
	return b.client.Close()
}

func (b *redisClusterCommandBus) SendCommand(ctx context.Context, cmd *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
	if cmd == nil || cmd.TargetNodeID == "" || cmd.TargetIncarnationID == "" {
		return nil, nil
	}

	// Stamp the sender identity for audit; see the package trust-boundary
	// comment — this is not a security mechanism.
	cmd.IssuedBy = b.nodeID

	commandCtx, cancel := b.ensureCommandTimeout(ctx, cmd.Type)
	defer cancel()

	if cmd.CommandID == "" {
		cmd.CommandID = uuid.NewString()
	}
	cmd.IssuedAt = b.nowTime()
	if cmd.Metadata == nil {
		cmd.Metadata = make(map[string]string)
	}
	if resolvedResult, err := b.resolveExistingCommand(commandCtx, cmd.CommandID); err != nil {
		return nil, err
	} else if resolvedResult != nil {
		b.recordDedupeHit(commandCtx, cmd, "send")
		return resolvedResult, nil
	}

	// Fast-fail when the target incarnation holds no live node lease: a dead
	// target would otherwise leave the sender waiting for the full command
	// deadline (defaultCommandTimeout) before resolving UnknownFinalState.
	alive, err := b.targetAlive(commandCtx, cmd.TargetNodeID, cmd.TargetIncarnationID)
	if err != nil {
		return nil, err
	}
	if !alive {
		return &cluster.ClusterCommandResult{
			CommandID:     cmd.CommandID,
			SessionID:     cmd.SessionID,
			NodeID:        cmd.TargetNodeID,
			IncarnationID: cmd.TargetIncarnationID,
			Status:        cluster.ClusterCommandStatusFailed,
			ErrorCode:     "TARGET_NODE_NOT_ALIVE",
			ErrorMessage:  "target node incarnation has no live lease",
		}, nil
	}

	// S1M-15: the reply channel is this sender's stable channel (one
	// long-lived subscription per node) instead of a per-command UUID
	// channel — the replying side still reads the channel out of the
	// command's metadata and PUBLISHes there, unchanged.
	cmd.Metadata[clusterCommandReplyKey] = b.replyChannel()

	// The stable reply link must be live before the command is enqueued: a
	// reply published before this sender subscribed would be lost. The wait
	// is bounded by the command budget, exactly like the per-command
	// Subscribe+Receive this replaced; a link that cannot come up fails the
	// send without enqueuing anything.
	if _, err := b.ensureReplyLink(nil); err != nil {
		return nil, err
	}
	select {
	case <-b.currentReplyReady():
	case <-commandCtx.Done():
		return nil, commandCtx.Err()
	}
	waiter := b.registerPending(cmd.CommandID)

	// Sign before enqueueing: an envelope that cannot be signed must never
	// reach the wire, and the signature must cover the final CommandID and
	// IssuedAt stamped above.
	if err := clusterhmac.SignCommand(b.hmacKey, cmd); err != nil {
		b.unregisterPending(cmd.CommandID)
		return nil, fmt.Errorf("sign cluster command: %w", err)
	}

	payload, err := json.Marshal(cmd)
	if err != nil {
		b.unregisterPending(cmd.CommandID)
		return nil, err
	}
	// Requests are appended to the target incarnation's inbox stream (never
	// published): the stream plus its consumer group gives at-least-once
	// delivery, and command-id dedupe bounds side effects to one execution.
	if err := b.client.XAdd(commandCtx, &redis.XAddArgs{
		Stream: b.streamKey(cmd.TargetNodeID, cmd.TargetIncarnationID),
		MaxLen: clusterCommandStreamMaxLen,
		Approx: true,
		Values: map[string]any{clusterCommandStreamPayloadField: string(payload)},
	}).Err(); err != nil {
		b.unregisterPending(cmd.CommandID)
		return nil, err
	}

	return b.waitForReply(commandCtx, cmd, waiter)
}

// targetAlive reports whether the target node incarnation currently holds a
// live node lease. SendCommand calls it before subscribing for the reply so
// a dead target fails fast instead of burning the full command deadline.
// The lease key layout matches redisSessionDirectory.nodeLeaseKey.
func (b *redisClusterCommandBus) targetAlive(ctx context.Context, nodeID, incarnationID string) (bool, error) {
	data, err := b.client.Get(ctx, b.opts.ClusterNodePrefix+nodeID+":"+incarnationID).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	lease := &cluster.ClusterNodeLease{}
	if err := json.Unmarshal([]byte(data), lease); err != nil {
		// Unreadable lease: be permissive and let the normal send path run
		// (the publish/reply machinery reports the real failure).
		return true, nil
	}
	return lease.ExpiresAt.IsZero() || lease.ExpiresAt.After(time.Now()), nil
}

// waitForReply waits until the reply-link dispatcher delivers the command's
// terminal result, the command deadline fires, or the link breaks. HMAC
// verification, command-id routing, and the non-terminal skip all happen in
// the dispatcher (S1M-15); this loop only resolves.
func (b *redisClusterCommandBus) waitForReply(ctx context.Context, cmd *cluster.ClusterCommand, waiter *commandReplyWaiter) (*cluster.ClusterCommandResult, error) {
	defer b.unregisterPending(cmd.CommandID)
	for {
		select {
		case <-ctx.Done():
			return b.resolveTimeout(ctx, cmd)
		case delivery, ok := <-waiter.deliveries:
			if !ok || delivery.lost {
				// The reply link broke (or the bus is shutting down) with the
				// command in flight: the reply may have been lost, so the
				// honest resolution is the stored terminal state when one was
				// persisted, else unknown_final_state — the transport-failure
				// semantics of the per-command reply channel close this link
				// replaced. A link loss racing the deadline prefers the
				// timeout resolution so the caller still observes
				// UnknownFinalState instead of a hard error (P1-C5).
				if ctx.Err() != nil {
					return b.resolveTimeout(ctx, cmd)
				}
				return b.resolveTimedOutCommand(ctx, cmd)
			}
			// The dispatcher only delivers terminal results for this exact
			// command id (verified HMAC, routed by command_id).
			if delivery.result != nil &&
				delivery.result.CommandID == cmd.CommandID &&
				delivery.result.Status.IsTerminal() {
				return delivery.result, nil
			}
		}
	}
}

// resolveTimeout records a reply timeout (when the deadline actually expired)
// and resolves the command through the timed-out path.
func (b *redisClusterCommandBus) resolveTimeout(ctx context.Context, cmd *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		b.recordCommandTimeout(ctx, cmd)
	}
	return b.resolveTimedOutCommand(ctx, cmd)
}

func (b *redisClusterCommandBus) BroadcastCommand(ctx context.Context, cmd *cluster.ClusterCommand) ([]*cluster.ClusterCommandResult, error) {
	if cmd == nil {
		return nil, nil
	}
	// Stamp the sender identity for audit; the per-goroutine copies below
	// inherit it. See the package trust-boundary comment.
	cmd.IssuedBy = b.nodeID
	if cmd.TargetNodeID != "" && cmd.TargetIncarnationID != "" {
		result, err := b.SendCommand(ctx, cmd)
		if result == nil || err != nil {
			return nil, err
		}
		return []*cluster.ClusterCommandResult{result}, nil
	}

	keys, err := scanKeys(ctx, b.client, b.opts.ClusterNodePrefix+"*")
	if err != nil {
		return nil, err
	}

	results := make([]*cluster.ClusterCommandResult, 0, len(keys))
	type broadcastOutcome struct {
		result *cluster.ClusterCommandResult
	}
	outcomes := make(chan broadcastOutcome, len(keys))
	var wg sync.WaitGroup
	for _, key := range keys {
		payload, getErr := b.client.Get(ctx, key).Result()
		if getErr != nil {
			continue
		}
		lease := &cluster.ClusterNodeLease{}
		if err := json.Unmarshal([]byte(payload), lease); err != nil {
			continue
		}
		if cmd.Metadata[cluster.ClusterCommandMetaExcludeSelf] == "true" && lease.NodeID == b.nodeID && lease.IncarnationID == b.incarnationID {
			continue
		}
		wg.Add(1)
		go func(lease *cluster.ClusterNodeLease) {
			defer wg.Done()
			// Deep-copy Metadata: every goroutine mutates its own copy inside
			// SendCommand (e.g. the reply_channel key), and sharing the map
			// between goroutines would race with concurrent map writes.
			copyCommand := *cmd
			copyCommand.Metadata = cloneCommandMetadata(cmd.Metadata)
			copyCommand.CommandID = uuid.NewString()
			copyCommand.TargetNodeID = lease.NodeID
			copyCommand.TargetIncarnationID = lease.IncarnationID
			result, sendErr := b.SendCommand(ctx, &copyCommand)
			if sendErr != nil {
				outcomes <- broadcastOutcome{result: &cluster.ClusterCommandResult{
					CommandID:     copyCommand.CommandID,
					SessionID:     copyCommand.SessionID,
					NodeID:        lease.NodeID,
					IncarnationID: lease.IncarnationID,
					Status:        cluster.ClusterCommandStatusFailed,
					ErrorCode:     "CLUSTER_COMMAND_SEND_FAILED",
					ErrorMessage:  sendErr.Error(),
				}}
				return
			}
			outcomes <- broadcastOutcome{result: result}
		}(lease)
	}
	go func() {
		wg.Wait()
		close(outcomes)
	}()
	for outcome := range outcomes {
		if outcome.result != nil {
			results = append(results, outcome.result)
		}
	}
	sort.Slice(results, func(i, j int) bool {
		if results[i].NodeID != results[j].NodeID {
			return results[i].NodeID < results[j].NodeID
		}
		return results[i].IncarnationID < results[j].IncarnationID
	})
	return results, nil
}

// streamKey returns the per-incarnation inbox stream for cluster command
// requests. Note it deliberately lives outside the ml:cluster:node: prefix so
// the C2 node-lease SCAN never touches it.
func (b *redisClusterCommandBus) streamKey(nodeID, incarnationID string) string {
	return b.opts.ClusterCommandStreamPrefix + nodeID + ":" + incarnationID
}

// consumerName returns this process's consumer name inside the inbox group:
// the incarnation ID, so only one live consumer exists per incarnation.
func (b *redisClusterCommandBus) consumerName() string {
	if b.incarnationID != "" {
		return b.incarnationID
	}
	return clusterCommandGroupName
}

// replyChannel returns this sender's stable reply channel (S1M-15, design
// §3.3:290-292): clusterCommandReplyPrefix + its own incarnation ID — the
// same channel family the per-command UUID channels used, so replying nodes
// keep reading the channel out of cmd.Metadata[clusterCommandReplyKey]
// unchanged.
func (b *redisClusterCommandBus) replyChannel() string {
	return b.opts.ClusterCommandReplyPrefix + b.incarnationID
}

func (b *redisClusterCommandBus) commandStateKey(commandID string) string {
	return b.opts.ClusterCommandStatePrefix + commandID
}

func (b *redisClusterCommandBus) handleMessage(ctx context.Context, payload string) {
	command := &cluster.ClusterCommand{}
	if err := json.Unmarshal([]byte(payload), command); err != nil {
		return
	}

	// HMAC hard gate: unsigned, badly signed, skewed, or id-less commands are
	// rejected BEFORE claiming — no handler run, no dedupe state write (an
	// attacker must not poison a victim's command id), no reply.
	if err := clusterhmac.VerifyCommand(b.hmacKey, command, b.nowTime()); err != nil {
		b.recordHMACReject(ctx, "command", command.CommandID, err)
		return
	}

	// Audit trail: record who issued the command. IssuedBy is filled by the
	// sending bus and is informational only (see the package trust-boundary
	// comment); it is forgeable and not part of the signed bytes.
	log.DebugContext(ctx, "cluster command received",
		"command_id", command.CommandID,
		"command_type", command.Type,
		"issued_by", command.IssuedBy,
		"node_id", b.nodeID,
	)

	result := &cluster.ClusterCommandResult{
		CommandID:     command.CommandID,
		SessionID:     command.SessionID,
		NodeID:        b.nodeID,
		IncarnationID: b.incarnationID,
		Status:        cluster.ClusterCommandStatusFailed,
		ErrorCode:     "CLUSTER_COMMAND_HANDLER_NOT_CONFIGURED",
		ErrorMessage:  "cluster command handler is not configured",
	}

	claimed, storedResult, err := b.claimCommandExecution(ctx, command)
	if err != nil {
		result.ErrorCode = "CLUSTER_COMMAND_DEDUPE_FAILED"
		result.ErrorMessage = err.Error()
		b.publishCommandResult(ctx, command, result)
		return
	}
	if !claimed {
		b.recordDedupeHit(ctx, command, "owner")
		result = storedResult
		if result == nil {
			result = &cluster.ClusterCommandResult{
				CommandID:     command.CommandID,
				SessionID:     command.SessionID,
				NodeID:        b.nodeID,
				IncarnationID: b.incarnationID,
				Status:        cluster.ClusterCommandStatusInProgress,
				ErrorCode:     "COMMAND_IN_PROGRESS",
				ErrorMessage:  "cluster command is already in progress",
			}
		}
		if result.Status == cluster.ClusterCommandStatusPending {
			result = cloneClusterCommandResult(result)
			result.Status = cluster.ClusterCommandStatusInProgress
			result.ErrorCode = "COMMAND_IN_PROGRESS"
			result.ErrorMessage = "cluster command is already in progress"
		}
		b.publishCommandResult(ctx, command, result)
		return
	}

	// Claimed. Hold a short owner lease on the pending state and renew it
	// while the handler runs. If this process dies mid-handling, the lease
	// expires within clusterCommandClaimLeaseTTL and a later sender can
	// re-claim the command instead of being locked in pending for the
	// 10-minute terminal-state TTL.
	renewCtx, stopRenew := context.WithCancel(ctx)
	defer stopRenew()
	go b.renewClaimLease(renewCtx, b.commandStateKey(command.CommandID))

	b.mu.RLock()
	handler := b.handler
	b.mu.RUnlock()
	if handler != nil {
		// Bound each handler execution with a per-command deadline: a
		// handler that blocks (e.g. a stuck survey write) must not pin the
		// command in pending forever.
		handlerCtx, cancel := context.WithTimeout(ctx, clusterCommandHandlerTimeout)
		handledResult, err := b.executeHandlerBounded(handlerCtx, handler, command)
		cancel()
		if err != nil {
			result.Status = cluster.ClusterCommandStatusFailed
			if errors.Is(err, context.DeadlineExceeded) {
				result.ErrorCode = "CLUSTER_COMMAND_TIMEOUT"
				result.ErrorMessage = "cluster command handler exceeded its execution deadline"
			} else {
				result.ErrorCode = "CLUSTER_COMMAND_HANDLER_FAILED"
				result.ErrorMessage = err.Error()
			}
		} else if handledResult != nil {
			result = handledResult
		}
	}
	if result.CommandID == "" {
		result.CommandID = command.CommandID
	}
	if result.SessionID == "" {
		result.SessionID = command.SessionID
	}
	if result.NodeID == "" {
		result.NodeID = b.nodeID
	}
	if result.IncarnationID == "" {
		result.IncarnationID = b.incarnationID
	}
	if result.Status == "" || result.Status == cluster.ClusterCommandStatusPending {
		result.Status = cluster.ClusterCommandStatusSucceeded
	}
	if storeErr := b.storeCommandResult(ctx, result); storeErr != nil {
		result = cloneClusterCommandResult(result)
		result.Status = cluster.ClusterCommandStatusUnknownFinalState
		result.ErrorCode = "UNKNOWN_FINAL_STATE"
		result.ErrorMessage = fmt.Sprintf("cluster command completed but terminal result could not be persisted: %v", storeErr)
		b.recordUnknownFinalState(ctx, command, result.ErrorMessage)
	}
	// The terminal state is persisted with its own long TTL; stop renewing
	// the pending claim lease so it never shortens the terminal result's
	// lifetime.
	stopRenew()
	b.publishCommandResult(ctx, command, result)
}

// ensureCommandTimeout applies the command's send budget when the caller
// context carries no deadline of its own (S1M-14): the takeover command
// family resolves through its injected budget (default 2s — a dead owner's
// takeover fails fast instead of hanging the generic timeout on every
// resuming session), every other type keeps defaultCommandTimeout. A caller
// deadline (e.g. the cluster survey's own budget) is never overridden.
func (b *redisClusterCommandBus) ensureCommandTimeout(ctx context.Context, cmdType cluster.ClusterCommandType) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, b.commandTimeout(cmdType))
}

func (b *redisClusterCommandBus) resolveExistingCommand(ctx context.Context, commandID string) (*cluster.ClusterCommandResult, error) {
	if commandID == "" {
		return nil, nil
	}
	storedResult, err := b.loadCommandResult(ctx, commandID)
	if err != nil || storedResult == nil {
		return storedResult, err
	}
	if storedResult.Status != cluster.ClusterCommandStatusPending {
		return storedResult, nil
	}
	resolved := cloneClusterCommandResult(storedResult)
	resolved.Status = cluster.ClusterCommandStatusInProgress
	resolved.ErrorCode = "COMMAND_IN_PROGRESS"
	resolved.ErrorMessage = "cluster command is already in progress"
	return resolved, nil
}

func (b *redisClusterCommandBus) claimCommandExecution(ctx context.Context, command *cluster.ClusterCommand) (bool, *cluster.ClusterCommandResult, error) {
	if command == nil || command.CommandID == "" {
		return false, nil, nil
	}
	pendingResult := &cluster.ClusterCommandResult{
		CommandID:     command.CommandID,
		SessionID:     command.SessionID,
		NodeID:        b.nodeID,
		IncarnationID: b.incarnationID,
		Status:        cluster.ClusterCommandStatusPending,
	}
	encodedPending, err := json.Marshal(pendingResult)
	if err != nil {
		return false, nil, err
	}
	// Claim with a short lease TTL (not the 10-minute terminal TTL): the
	// owner renews the lease while handling, so a crash is recovered once
	// the lease expires instead of locking the command in pending.
	claimed, err := b.client.SetNX(ctx, b.commandStateKey(command.CommandID), encodedPending, clusterCommandClaimLeaseTTL).Result() //nolint:staticcheck // SetNX is the clearest API for this pattern
	if err != nil {
		return false, nil, err
	}
	if claimed {
		return true, pendingResult, nil
	}
	storedResult, err := b.loadCommandResult(ctx, command.CommandID)
	if err != nil {
		return false, nil, err
	}
	if storedResult != nil {
		return false, storedResult, nil
	}
	claimed, err = b.client.SetNX(ctx, b.commandStateKey(command.CommandID), encodedPending, clusterCommandClaimLeaseTTL).Result() //nolint:staticcheck
	if err != nil {
		return false, nil, err
	}
	if claimed {
		return true, pendingResult, nil
	}
	storedResult, err = b.loadCommandResult(ctx, command.CommandID)
	return false, storedResult, err
}

func (b *redisClusterCommandBus) loadCommandResult(ctx context.Context, commandID string) (*cluster.ClusterCommandResult, error) {
	if commandID == "" {
		return nil, nil
	}
	data, err := b.client.Get(ctx, b.commandStateKey(commandID)).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	result := &cluster.ClusterCommandResult{}
	if err := json.Unmarshal([]byte(data), result); err != nil {
		return nil, err
	}
	// Pending blobs are this bus's own unsigned SetNX claim records, not
	// results. Everything else must carry the handler's HMAC (P1-8): an
	// unsigned or badly signed terminal state is treated as absent, so the
	// caller re-claims (and the handler may execute again — at-least-once
	// with a bounded duplicate risk) instead of trusting the forged verdict.
	if result.Status != cluster.ClusterCommandStatusPending {
		if err := clusterhmac.VerifyResultStored(b.hmacKey, result); err != nil {
			b.recordHMACReject(ctx, "state", result.CommandID, err)
			return nil, nil
		}
	}
	return result, nil
}

func (b *redisClusterCommandBus) storeCommandResult(ctx context.Context, result *cluster.ClusterCommandResult) error {
	if result == nil || result.CommandID == "" {
		return nil
	}
	// Sign BEFORE persisting (P1-8): the state key is writable by anyone with
	// Redis access, and both read paths (dedupe hits, timeout fallbacks) used
	// to trust its content unsigned — a forged "succeeded" terminal state
	// would be handed to waiting senders verbatim. The stored blob now
	// carries the HMAC and every read verifies it. Signing failure fails the
	// store, which the handler already converts to UNKNOWN_FINAL_STATE —
	// no unsigned terminal state may exist where a reader can see it.
	if result.IssuedAt.IsZero() {
		result.IssuedAt = b.nowTime()
	}
	if err := clusterhmac.SignResult(b.hmacKey, result); err != nil {
		return fmt.Errorf("sign cluster command result for state key: %w", err)
	}
	encodedResult, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return b.client.Set(ctx, b.commandStateKey(result.CommandID), encodedResult, defaultCommandStateTTL).Err()
}

func (b *redisClusterCommandBus) publishCommandResult(ctx context.Context, command *cluster.ClusterCommand, result *cluster.ClusterCommandResult) {
	if command == nil || result == nil {
		return
	}
	replyChannel := command.Metadata[clusterCommandReplyKey]
	if replyChannel == "" {
		return
	}
	if result.IssuedAt.IsZero() {
		result.IssuedAt = b.nowTime()
	}
	if err := clusterhmac.SignResult(b.hmacKey, result); err != nil {
		log.WarnContext(ctx, "failed to sign cluster command result", "command_id", command.CommandID, "error", err)
		return
	}
	encodedResult, err := json.Marshal(result)
	if err != nil {
		return
	}
	_ = b.client.Publish(ctx, replyChannel, encodedResult).Err()
}

// recordHMACReject counts and logs a rejected envelope (command or reply).
// The reason label comes from the verification error; the key is never
// logged or labeled.
func (b *redisClusterCommandBus) recordHMACReject(ctx context.Context, stage, commandID string, err error) {
	reason := string(clusterhmac.RejectBad)
	var verifyErr *clusterhmac.VerifyError
	if errors.As(err, &verifyErr) {
		reason = string(verifyErr.Reason)
	}
	if metrics := b.getMetrics(); metrics != nil {
		metrics.ClusterCommandHMACRejects.WithLabelValues(reason).Inc()
	}
	log.WarnContext(ctx, "cluster envelope rejected by HMAC verification",
		"stage", stage,
		"reason", reason,
		"command_id", commandID,
		"node_id", b.nodeID,
	)
}

func (b *redisClusterCommandBus) executeHandler(ctx context.Context, handler cluster.ClusterCommandHandler, command *cluster.ClusterCommand) (result *cluster.ClusterCommandResult, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			result = nil
			err = fmt.Errorf("panic in cluster command handler: %v", recovered)
		}
	}()
	return handler(ctx, command)
}

// executeHandlerBounded runs handler under a per-command deadline. A handler
// that does not return before ctx expires (e.g. it ignores its context) is
// abandoned: a terminal context.DeadlineExceeded error is returned and the
// still-running goroutine's eventual result is discarded, so a stuck handler
// cannot wedge the command bus. Handlers MUST respond to ctx cancellation: a
// handler that keeps running past its deadline continues to occupy its
// clusterCommandHandlerConcurrency slot until it returns.
func (b *redisClusterCommandBus) executeHandlerBounded(ctx context.Context, handler cluster.ClusterCommandHandler, command *cluster.ClusterCommand) (result *cluster.ClusterCommandResult, err error) {
	type outcome struct {
		result *cluster.ClusterCommandResult
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		result, err := b.executeHandler(ctx, handler, command)
		done <- outcome{result: result, err: err}
	}()
	select {
	case o := <-done:
		return o.result, o.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// renewClaimLease extends the pending claim's TTL while the handler runs so
// a long-running command is not stolen by a duplicate sender. It stops when
// ctx is cancelled, which happens once the terminal state has been persisted
// or handleMessage exits.
func (b *redisClusterCommandBus) renewClaimLease(ctx context.Context, key string) {
	ticker := time.NewTicker(clusterCommandClaimRenewInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := b.client.Expire(ctx, key, clusterCommandClaimLeaseTTL).Err(); err != nil {
				log.WarnContext(ctx, "failed to renew cluster command claim lease", "key", key, "error", err)
			}
		}
	}
}

func (b *redisClusterCommandBus) resolveTimedOutCommand(ctx context.Context, command *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
	if command == nil {
		return nil, ctx.Err()
	}
	storedResult, err := b.loadCommandResult(context.Background(), command.CommandID)
	if err != nil {
		return nil, err
	}
	if storedResult != nil && storedResult.Status != cluster.ClusterCommandStatusPending {
		return storedResult, nil
	}
	b.recordUnknownFinalState(ctx, command, "cluster command timed out before a terminal result was observed")
	return &cluster.ClusterCommandResult{
		CommandID:     command.CommandID,
		SessionID:     command.SessionID,
		NodeID:        command.TargetNodeID,
		IncarnationID: command.TargetIncarnationID,
		Status:        cluster.ClusterCommandStatusUnknownFinalState,
		ErrorCode:     "UNKNOWN_FINAL_STATE",
		ErrorMessage:  "cluster command timed out before a terminal result was observed",
	}, nil
}

func (b *redisClusterCommandBus) getMetrics() *metrics.Metrics {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.metrics
}

func (b *redisClusterCommandBus) recordDedupeHit(ctx context.Context, cmd *cluster.ClusterCommand, stage string) {
	if metrics := b.getMetrics(); metrics != nil {
		metrics.ClusterCommandDedupeHits.Inc()
	}
	if cmd == nil {
		return
	}
	log.DebugContext(ctx, "cluster command dedupe hit",
		"command_id", cmd.CommandID,
		"command_type", cmd.Type,
		"stage", stage,
		"target_node_id", cmd.TargetNodeID,
		"target_incarnation_id", cmd.TargetIncarnationID,
	)
}

func (b *redisClusterCommandBus) recordCommandTimeout(ctx context.Context, cmd *cluster.ClusterCommand) {
	if metrics := b.getMetrics(); metrics != nil {
		metrics.ClusterCommandTimeouts.Inc()
	}
	if cmd == nil {
		return
	}
	log.WarnContext(ctx, "cluster command timed out waiting for reply",
		"command_id", cmd.CommandID,
		"command_type", cmd.Type,
		"target_node_id", cmd.TargetNodeID,
		"target_incarnation_id", cmd.TargetIncarnationID,
	)
}

func (b *redisClusterCommandBus) recordUnknownFinalState(ctx context.Context, cmd *cluster.ClusterCommand, reason string) {
	if metrics := b.getMetrics(); metrics != nil {
		metrics.ClusterCommandUnknownFinalState.Inc()
	}
	if cmd == nil {
		return
	}
	log.WarnContext(ctx, "cluster command entered unknown final state",
		"command_id", cmd.CommandID,
		"command_type", cmd.Type,
		"target_node_id", cmd.TargetNodeID,
		"target_incarnation_id", cmd.TargetIncarnationID,
		"reason", reason,
	)
}

func cloneCommandMetadata(metadata map[string]string) map[string]string {
	if metadata == nil {
		return nil
	}
	clone := make(map[string]string, len(metadata))
	for key, value := range metadata {
		clone[key] = value
	}
	return clone
}

func cloneClusterCommandResult(result *cluster.ClusterCommandResult) *cluster.ClusterCommandResult {
	if result == nil {
		return nil
	}
	clone := *result
	if result.Metadata != nil {
		clone.Metadata = make(map[string]string, len(result.Metadata))
		for key, value := range result.Metadata {
			clone.Metadata[key] = value
		}
	}
	return &clone
}

var _ cluster.ClusterCommandBus = (*redisClusterCommandBus)(nil)
