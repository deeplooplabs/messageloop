package redisbroker

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/deeplooplabs/messageloop/internal/channel"
	"github.com/deeplooplabs/messageloop/internal/log"
	"github.com/deeplooplabs/messageloop/internal/occupancy"
	"github.com/deeplooplabs/messageloop/internal/stream"
)

// liveHealthCheckInterval is the idle period after which a live connection's
// health pinger sends a PING (S1M-16). The blocking Receive() loop replaced
// the go-redis Channel wrapper, which carried this health check internally;
// without it a half-open (black-holed) TCP connection would stall the
// consumer until the OS-level TCP timeouts instead of being detected and
// rebuilt.
const liveHealthCheckInterval = 3 * time.Second

// liveHealthPingTimeout bounds one health-check PING on a live connection.
const liveHealthPingTimeout = 5 * time.Second

// deliveryWorkers is the number of publication handler goroutines. Channels
// are hashed onto workers so a slow handler (e.g. a blocked client network
// write) cannot stall the pub/sub consumer loop, catch-up replay, or delivery
// on other channels; the same channel always lands on the same worker, so
// per-channel delivery order is preserved.
const deliveryWorkers = 16

// deliveryQueueSize bounds the per-worker buffered queue. When a worker's
// queue is full, the producer (consumer loop or catch-up) blocks, applying
// backpressure instead of buffering without bound.
const deliveryQueueSize = 256

// liveControlChannel is the stable control subscription on every pub/sub
// connection: its subscribe ack confirms liveness so Ready() can close even
// before any real interest exists, and it keeps the connection subscribed
// when the node has no interests at all. Nothing publishes to it; inbound
// messages on it are ignored. Client keys pass ValidateTopic, so the name is
// never special-cased in topic validation (A3 §5.2).
const liveControlChannel = "__live__"

// liveOpsBufferSize bounds each live connection's serial live-subscription
// change queue (S1M-16: one queue per connection, changes routed to the
// connection owning the channel/pattern). While that connection is down, its
// queue fills and further changes for it are dropped and counted — the
// reconnect rebuild in runPubSub re-derives the full desired set, so drops
// never lose interest (A3 §5.3).
const liveOpsBufferSize = 256

// liveOpAckTimeout bounds how long a Subscribe caller waits for the live
// subscription add to be confirmed on the active connection before giving up.
// Confirmation means Redis processed the subscribe: publications after that
// point are delivered in real time. On timeout the interest is still kept
// locally (and rebuilt on the next connection), so delivery is eventually
// consistent even when the ack is lost.
const liveOpAckTimeout = 5 * time.Second

// liveOp is one queued Redis live-subscription change: subscribe/unsubscribe
// an exact channel or a compiled glob pattern (full name, pubsub prefix
// included). done is closed by the consumer once the change is applied and
// confirmed (adds) or applied (removes); nil means fire-and-forget.
type liveOp struct {
	add     bool
	pattern bool // true → PSubscribe/PUnsubscribe, false → Subscribe/Unsubscribe
	channel string
	done    chan struct{}
}

// liveConn is one live-bus connection runner (S1M-16). The live bus keeps K
// parallel pub/sub connections (opts.LiveConnections, fixed at construction
// so reconnects never re-route interest); every Redis channel/pattern is
// assigned to exactly one connection by a stable hash (liveConnIndex), so a
// channel always flows through one connection and one delivery worker and
// the per-channel ordering contract is preserved. Each connection owns its
// subscription subset, its liveOp queue, its pending-ack table, and its own
// runPubSub consumer loop.
type liveConn struct {
	// idx is this connection's index in the broker's connection table.
	idx int
	// pubsub is the current *redis.PubSub, nil while disconnected (tests
	// close it to simulate a disconnect). Guarded by b.pubsubMu.
	pubsub *redis.PubSub
	// liveActive mirrors the names (full Redis channel/pattern names, pubsub
	// prefix included) currently subscribed on THIS connection; it is rebuilt
	// from scratch on every connection. Guarded by b.pubsubMu.
	liveActive map[string]struct{}
	// liveOps is this connection's serial queue of live-subscription changes
	// routed to it (a change only ever reaches the connection owning its
	// name). Consumed by this connection's runPubSub goroutine.
	liveOps chan liveOp
	// pendingLiveOps maps full Redis channel/pattern names to the
	// confirmation channels of add ops whose subscribe/psubscribe ack has
	// not arrived yet (a name can accumulate several waiters).
	// Consumer-goroutine-only (runPubSub), no lock needed.
	pendingLiveOps map[string][]chan struct{}
	// readyCounted marks that this connection's first control-channel ack has
	// been counted toward the broker-wide Ready (a connection that keeps
	// reconnecting never counts twice). Consumer-goroutine-only.
	readyCounted bool
}

// fnv1a32 is the 32-bit FNV-1a hash used for all live-bus routing (channel →
// connection, channel → delivery worker).
func fnv1a32(s string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h
}

// liveConnIndex hashes a Redis channel/pattern name (pubsub prefix included)
// onto the connection that owns it: fnv1a(name) % K. The mapping depends
// only on the name and the construction-time K, so subscriptions never drift
// across reconnects.
func (b *redisBroker) liveConnIndex(name string) int {
	return int(fnv1a32(name) % uint32(len(b.liveConns)))
}

// owningConn returns the connection that carries the given full Redis
// channel/pattern name.
func (b *redisBroker) owningConn(name string) *liveConn {
	return b.liveConns[b.liveConnIndex(name)]
}

// enqueueLiveOps queues live-subscription changes for the pub/sub consumers.
// Each change is routed to the connection owning its channel/pattern (the
// same fnv1a hash as the interest sharding), so a change never touches the
// other connections. Adds are acknowledged before returning when the owning
// connection is live: the caller can then rely on real-time delivery for the
// new interest (e.g. a presence join published right after Subscribe
// returns). Each queue is bounded; when it is full (its consumer is stuck on
// a dead connection), changes for that connection are dropped and counted
// instead of blocking the Subscribe / Unsubscribe caller — the reconnect
// rebuild recovers the desired set, so a dropped op never loses interest
// permanently.
func (b *redisBroker) enqueueLiveOps(ops []liveOp) {
	for _, op := range ops {
		c := b.owningConn(op.channel)
		b.pubsubMu.Lock()
		live := c.pubsub != nil
		b.pubsubMu.Unlock()
		if op.add && live {
			op.done = make(chan struct{})
		}
		select {
		case c.liveOps <- op:
		default:
			b.liveOpsDropped.Add(1)
			log.WarnContext(context.Background(), "live subscription change dropped: queue full",
				"channel", op.channel, "add", op.add, "conn", c.idx)
			continue
		}
		if op.done != nil {
			select {
			case <-op.done:
			case <-time.After(liveOpAckTimeout):
				log.WarnContext(context.Background(), "live subscription add not confirmed in time",
					"channel", op.channel, "conn", c.idx)
			}
		}
	}
}

// completeLiveOp closes the op's confirmation channel, if any. Safe to call
// from the consumer goroutine exactly once per op.
func completeLiveOp(op liveOp) {
	if op.done != nil {
		close(op.done)
	}
}

// applyLiveOp applies one queued change on the connection's pub/sub and
// confirms it. Called only from that connection's runPubSub goroutine. While
// disconnected (nil pubsub) the change is skipped: the reconnect rebuild
// subscribes the full desired set anyway. Adds already covered by the
// current connection (e.g. subscribed during the rebuild) are confirmed
// without a redundant write.
func (b *redisBroker) applyLiveOp(ctx context.Context, c *liveConn, op liveOp) {
	if c.pubsub == nil {
		completeLiveOp(op)
		return
	}
	if op.add && b.connLiveActive(c, op.channel) {
		completeLiveOp(op)
		return
	}

	opCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	var err error
	switch {
	case op.pattern && op.add:
		err = c.pubsub.PSubscribe(opCtx, op.channel)
	case op.pattern && !op.add:
		err = c.pubsub.PUnsubscribe(opCtx, op.channel)
	case !op.pattern && op.add:
		err = c.pubsub.Subscribe(opCtx, op.channel)
	default:
		err = c.pubsub.Unsubscribe(opCtx, op.channel)
	}
	cancel()
	if err != nil {
		log.WarnContext(ctx, "live subscription change failed",
			"channel", op.channel, "add", op.add, "conn", c.idx, "error", err)
		completeLiveOp(op)
		return
	}
	if op.add {
		// The Redis ack (subscribe/psubscribe) is the confirmation point: it
		// is emitted right after Redis processed the command, so every
		// publication after that is guaranteed to reach this connection.
		b.setConnLiveActive(c, op.channel)
		c.pendingLiveOps[op.channel] = append(c.pendingLiveOps[op.channel], op.done)
		return
	}
	b.clearConnLiveActive(c, op.channel)
	completeLiveOp(op)
}

// completePendingLiveOps confirms every add op still awaiting its Redis ack
// on this connection, then forgets them. Called from the connection's
// runPubSub goroutine when the connection goes away: the reconnect rebuild
// re-subscribes the desired set.
func (b *redisBroker) completePendingLiveOps(c *liveConn) {
	for name, dones := range c.pendingLiveOps {
		for _, done := range dones {
			if done != nil {
				close(done)
			}
		}
		delete(c.pendingLiveOps, name)
	}
}

// connLiveActive reports whether name is currently subscribed on connection
// c. Guarded by pubsubMu.
func (b *redisBroker) connLiveActive(c *liveConn, name string) bool {
	b.pubsubMu.Lock()
	defer b.pubsubMu.Unlock()
	_, ok := c.liveActive[name]
	return ok
}

// setConnLiveActive records name as subscribed on connection c. Guarded by
// pubsubMu.
func (b *redisBroker) setConnLiveActive(c *liveConn, name string) {
	b.pubsubMu.Lock()
	c.liveActive[name] = struct{}{}
	b.pubsubMu.Unlock()
}

// clearConnLiveActive forgets name on connection c. Guarded by pubsubMu.
func (b *redisBroker) clearConnLiveActive(c *liveConn, name string) {
	b.pubsubMu.Lock()
	delete(c.liveActive, name)
	b.pubsubMu.Unlock()
}

// liveDesiredLocked returns the full set of Redis channels/patterns (pubsub
// prefix included) this node currently needs, derived from the compiled
// interest of every subscribed key. Caller must hold subMu (read or write).
func (b *redisBroker) liveDesiredLocked() map[string]struct{} {
	desired := make(map[string]struct{})
	add := func(name string) { desired[name] = struct{}{} }
	for ch := range b.subscribed {
		ci, err := channel.CompileInterest(ch)
		if err != nil {
			continue
		}
		if ci.Exact != "" {
			add(b.opts.PubSubPrefix + ci.Exact)
		}
	}
	for key := range b.wcCounts {
		ci, err := channel.CompileInterest(key)
		if err != nil {
			continue
		}
		if ci.Pattern != "" {
			add(b.opts.PubSubPrefix + ci.Pattern)
		}
		if ci.AlsoExact != "" {
			add(b.opts.PubSubPrefix + ci.AlsoExact)
		}
	}
	return desired
}

// liveDiffLocked computes the desired live-sub set, diffs it against the last
// enqueued set, and returns the ops to apply (add for newly desired names,
// remove for names that lost all interest — multiple keys sharing one
// compiled name keep it desired until every key is gone). Caller must hold
// subMu (write).
func (b *redisBroker) liveDiffLocked() []liveOp {
	desired := b.liveDesiredLocked()
	var ops []liveOp
	for name := range desired {
		if _, ok := b.liveDesired[name]; !ok {
			ops = append(ops, liveOp{
				add:     true,
				pattern: strings.Contains(name, "*"),
				channel: name,
			})
		}
	}
	for name := range b.liveDesired {
		if _, ok := desired[name]; !ok {
			ops = append(ops, liveOp{
				add:     false,
				pattern: strings.Contains(name, "*"),
				channel: name,
			})
		}
	}
	b.liveDesired = desired
	return ops
}

// liveDesiredForConnLocked returns this connection's shard of the full
// desired live-sub set: exact channel names and glob patterns are each routed
// to a connection by their own fnv1a hash, so the per-connection views are
// disjoint and their union is exactly liveDesiredLocked's result. Caller must
// hold subMu (read or write).
func (b *redisBroker) liveDesiredForConnLocked(connIdx int) map[string]struct{} {
	desired := make(map[string]struct{})
	for name := range b.liveDesiredLocked() {
		if b.liveConnIndex(name) == connIdx {
			desired[name] = struct{}{}
		}
	}
	return desired
}

// rebuildLiveSubs subscribes the connection's shard of the current compiled
// interest on a fresh pub/sub connection: exact channels via Subscribe,
// patterns via PSubscribe, the trailing-** zero-segment channel via Subscribe
// (A3 §5.2). Exact names and patterns are each routed to a connection by
// their own fnv1a hash, so a reconnect rebuilds only the subset this
// connection carries — the other connections never notice. Only
// CompileInterest results are used; there is no default
// PSubscribe(prefix+"*") anymore. Each subscribed name is recorded as active
// so queued add ops for it are confirmed without a redundant write.
func (b *redisBroker) rebuildLiveSubs(ctx context.Context, c *liveConn) error {
	b.subMu.RLock()
	desired := b.liveDesiredForConnLocked(c.idx)
	b.subMu.RUnlock()

	for name := range desired {
		opCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		var err error
		if strings.Contains(name, "*") {
			err = c.pubsub.PSubscribe(opCtx, name)
		} else {
			err = c.pubsub.Subscribe(opCtx, name)
		}
		cancel()
		if err != nil {
			return fmt.Errorf("redis broker: rebuild live subscription %q: %w", name, err)
		}
		b.setConnLiveActive(c, name)
	}
	return nil
}

// delivery is one queued handler invocation: either a publication or an
// occupancy event (never both).
type delivery struct {
	channel string
	pub     *stream.Publication
	occ     *occupancy.OccupancyEvent
}

// startDeliveryWorkers launches the bounded handler pool; workers exit when
// ctx is done. Safe to call once (idempotent).
func (b *redisBroker) startDeliveryWorkers(ctx context.Context) {
	if !b.deliveryActive.CompareAndSwap(false, true) {
		return
	}
	for i := range b.deliverChans {
		queue := make(chan delivery, deliveryQueueSize)
		b.deliverChans[i] = queue
		go func(q chan delivery) {
			for {
				select {
				case <-ctx.Done():
					return
				case d := <-q:
					if d.occ != nil {
						b.deliverOccupancy(d.channel, *d.occ)
					} else {
						b.deliver(d.channel, d.pub)
					}
				}
			}
		}(queue)
	}
}

// deliveryWorkerIndex hashes a channel name onto the worker pool, preserving
// per-channel ordering (the same channel always maps to the same worker).
func deliveryWorkerIndex(channel string) int {
	return int(fnv1a32(channel) % deliveryWorkers)
}

// dispatch hands the publication to the worker owning its channel. The send
// blocks when the worker queue is full, applying backpressure to the consumer
// loop (D4: publications are never dropped here — with the blocking Receive
// consumer the loss point is the Redis client-output-buffer-limit, counted
// via the dense-seq jump detection in noteLiveSeqGap). Degraded-state
// maintenance lives with the callers (P0-2):
// the live path clears the mark only on a healthy delivery — the publication
// that itself evidenced a seq jump must not clear what it just set — and the
// catch-up path clears after a successful replay.
// Before Start (unit tests, no worker pool) the handler runs inline.
func (b *redisBroker) dispatch(channel string, pub *stream.Publication) {
	if b.deliveryActive.Load() {
		b.deliverChans[deliveryWorkerIndex(channel)] <- delivery{channel: channel, pub: pub}
		return
	}
	b.deliver(channel, pub)
}

// dispatchOccupancy hands an occupancy event to the worker owning its
// channel, preserving per-channel ordering with publications. Under delivery
// pressure occupancy is dropped first (D4, the buffer-full contract): when
// the worker queue is full the event is discarded instead of blocking the
// consumer loop — the next occupancy snapshot/event heals the state (B2) and
// occupancy gens are monotonic, so dropping an intermediate event cannot
// break convergence. Each drop is counted (live_drop_total), logged, and
// marks the channel degraded; a successful enqueue clears the mark. Before
// Start the occupancy handler runs inline (unchanged semantics: no queue, no
// drop, no degraded bookkeeping).
func (b *redisBroker) dispatchOccupancy(channel string, occ *occupancy.OccupancyEvent) {
	if b.deliveryActive.Load() {
		select {
		case b.deliverChans[deliveryWorkerIndex(channel)] <- delivery{channel: channel, occ: occ}:
			b.clearDegraded(channel)
		default:
			if metrics := b.getMetrics(); metrics != nil {
				metrics.LiveDropTotal.Add(1)
			}
			b.markDegraded(channel, "occupancy_dropped_queue_full")
			log.WarnContext(context.Background(), "live bus: dropped occupancy event: delivery queue full",
				"channel", channel)
		}
		return
	}
	b.deliverOccupancy(channel, *occ)
}

// markDegraded flags channel as degraded (D4). Only the false→true transition
// updates the gauge and logs. Never called for the control channel: it
// carries no occupancy/publication traffic.
func (b *redisBroker) markDegraded(channel string, reason string) {
	b.degradedMu.Lock()
	if _, ok := b.degraded[channel]; ok {
		b.degradedMu.Unlock()
		return
	}
	b.degraded[channel] = struct{}{}
	b.degradedCount.Store(int64(len(b.degraded)))
	if metrics := b.getMetrics(); metrics != nil {
		metrics.LiveDegradedChannels.Set(float64(len(b.degraded)))
	}
	b.degradedMu.Unlock()
	log.InfoContext(context.Background(), "live bus: channel marked degraded",
		"channel", channel, "reason", reason)
}

// clearDegraded removes channel's degraded mark on its next successful
// enqueue (D4). Only the true→false transition updates the gauge and logs.
func (b *redisBroker) clearDegraded(channel string) {
	// Fast path: a healthy bus has no degraded channel, so the common case
	// must not touch the global lock — this runs once per publication on the
	// delivery workers.
	if b.degradedCount.Load() == 0 {
		return
	}
	b.degradedMu.Lock()
	if _, ok := b.degraded[channel]; !ok {
		b.degradedMu.Unlock()
		return
	}
	delete(b.degraded, channel)
	b.degradedCount.Store(int64(len(b.degraded)))
	if metrics := b.getMetrics(); metrics != nil {
		metrics.LiveDegradedChannels.Set(float64(len(b.degraded)))
	}
	b.degradedMu.Unlock()
	log.InfoContext(context.Background(), "live bus: channel recovered from degraded state",
		"channel", channel)
}

// clearAllDegradedForConn resets the degraded marks of the channels owned by
// the given connection on its reconnect (D4, S1M-16): a fresh connection
// re-derives its delivery state, so pressure evidence from the previous
// connection must not linger — and the other connections' marks are not
// theirs to reset.
func (b *redisBroker) clearAllDegradedForConn(connIdx int) {
	b.degradedMu.Lock()
	n := 0
	for ch := range b.degraded {
		if b.liveConnIndex(b.opts.PubSubPrefix+ch) == connIdx {
			n++
		}
	}
	if n == 0 {
		b.degradedMu.Unlock()
		return
	}
	for ch := range b.degraded {
		if b.liveConnIndex(b.opts.PubSubPrefix+ch) == connIdx {
			delete(b.degraded, ch)
		}
	}
	b.degradedCount.Store(int64(len(b.degraded)))
	if metrics := b.getMetrics(); metrics != nil {
		metrics.LiveDegradedChannels.Set(float64(len(b.degraded)))
	}
	b.degradedMu.Unlock()
	log.InfoContext(context.Background(), "live bus: degraded channels reset on reconnect",
		"count", n, "conn", connIdx)
}

// runPubSubWithRetry wraps runPubSub with exponential backoff reconnection.
// Each live connection runs its own retry loop: one connection failing only
// rebuilds its own subscription subset and catch-up, while the other
// connections keep delivering (S1M-16).
func (b *redisBroker) runPubSubWithRetry(ctx context.Context, c *liveConn) error {
	backoff := 1 * time.Second
	const maxBackoff = 30 * time.Second

	for {
		err := b.runPubSub(ctx, c)
		if ctx.Err() != nil {
			return nil
		}
		log.WarnContext(ctx, "redis pubsub disconnected, retrying", "error", err, "backoff", backoff, "conn", c.idx)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// liveRecvResult is one item handed from a connection's receive goroutine to
// its consumer loop. A non-nil err ends the run (connection lost); a nil item
// with a nil err means the receive goroutine stopped for shutdown.
type liveRecvResult struct {
	item interface{}
	err  error
}

// runPubSub runs the live consumer for one pub/sub connection: it subscribes
// the control channel, rebuilds the connection's shard of the compiled
// interest, catches up the channels it carries, and dispatches inbound
// publications to the handler. Blocks until ctx is done or the connection
// fails. There is no default PSubscribe(PubSubPrefix+"*"): Redis
// subscriptions are exactly this connection's shard of the CompileInterest
// results of the current interest (A3 §5.2).
//
// Instead of a buffered Go channel, inbound messages are consumed with
// blocking pubsub.Receive calls (S1M-16): a dedicated goroutine reads one
// item at a time and hands it to the consumer loop over an unbuffered
// channel, so a stalled consumer (busy handler, full worker queue, catch-up
// replay) stops reading from the socket and backpressure falls to the Redis
// connection itself — client-output-buffer-limit pubsub disconnects the
// lagging subscriber instead of messages being silently dropped. The
// receive goroutine also surfaces *redis.Subscription acks, which is how
// dynamic live-subscription adds are confirmed (see applyLiveOp) — the same
// chain ChannelWithSubscriptions used to carry.
func (b *redisBroker) runPubSub(ctx context.Context, c *liveConn) error {
	pubsub := b.client.Subscribe(ctx, b.opts.PubSubPrefix+liveControlChannel)
	b.setConnPubSub(c, pubsub)

	// recvStop is closed when this run tears down: it releases the receive
	// goroutine if it is blocked handing an item to the (already gone)
	// consumer loop, and stops the health pinger.
	recvStop := make(chan struct{})
	defer close(recvStop)
	defer func() {
		b.completePendingLiveOps(c)
		b.clearConnPubSub(c, pubsub)
		_ = pubsub.Close()
	}()

	// Wait for the subscription confirmation: the control channel's subscribe
	// ack proves the connection is live (it is always the first subscription,
	// so its ack arrives first), and Ready() must only close once every
	// connection is actually live (which also guarantees the epoch is
	// initialized, see Start).
	if _, err := pubsub.Receive(ctx); err != nil {
		return err
	}
	b.readyAck(c)

	// Subscribe this connection's shard of the current compiled interest
	// before consuming messages so a publication arriving right after connect
	// is not missed in real time (exact channels are additionally covered by
	// the stream catch-up below).
	if err := b.rebuildLiveSubs(ctx, c); err != nil {
		return err
	}

	// Start the blocking receiver before the catch-up: publications arriving
	// while history is replayed are held at the Redis connection (socket
	// backpressure) instead of being silently dropped by a full Go buffer.
	recvCh := make(chan liveRecvResult)
	// activity carries a liveness signal per received item (buffered 1,
	// non-blocking: the health pinger only needs "something arrived").
	activity := make(chan struct{}, 1)
	go func() {
		defer close(recvCh)
		for {
			item, err := pubsub.Receive(ctx)
			if err != nil {
				// Connection lost, closed (health check / teardown), or ctx
				// canceled: the retry loop rebuilds.
				select {
				case recvCh <- liveRecvResult{err: err}:
				case <-recvStop:
				}
				return
			}
			// Any received item is as good as a ping for the health check.
			select {
			case activity <- struct{}{}:
			default:
			}
			select {
			case recvCh <- liveRecvResult{item: item}:
			case <-recvStop:
				return
			case <-ctx.Done():
				return
			}
		}
	}()
	b.runLiveHealthCheck(pubsub, activity, recvStop, ctx)

	// Messages published while this connection was down were not delivered in
	// real time: replay the channels it carries from the stream before
	// resuming live delivery. Catch-up only covers exact channels (wildcard
	// patterns have no stream mapping); the gap is a documented limitation.
	b.catchUpMissed(ctx, c.idx)

	for {
		select {
		case <-ctx.Done():
			return nil
		case op := <-c.liveOps:
			// Serialized live-subscription changes: applied on this
			// connection while it is alive; queued changes are recovered by
			// the rebuild on the next connection.
			b.applyLiveOp(ctx, c, op)
		case res := <-recvCh:
			if res.err != nil {
				return res.err
			}
			if res.item == nil {
				// The receive goroutine stopped for shutdown (recvStop or
				// ctx cancel): end this run without a phantom error.
				return nil
			}
			switch m := res.item.(type) {
			case *redis.Subscription:
				// Confirms every dynamic add awaiting this channel's ack
				// (kind subscribe/psubscribe); other kinds (unsubscribe
				// acks, reconnect resubscribes) match no pending op and are
				// ignored.
				if dones, ok := c.pendingLiveOps[m.Channel]; ok {
					for _, done := range dones {
						if done != nil {
							close(done)
						}
					}
					delete(c.pendingLiveOps, m.Channel)
				}
			case *redis.Message:
				if len(m.Channel) <= len(b.opts.PubSubPrefix) {
					continue
				}
				channelName := strings.TrimPrefix(m.Channel, b.opts.PubSubPrefix)
				if channelName == liveControlChannel {
					continue
				}

				// Exact interest or a segment-level pattern match (the Redis
				// glob over-match is discarded here, see interested).
				if !b.interested(channelName) {
					continue
				}

				redisMsg, err := deserializeMessage([]byte(m.Payload))
				if err != nil {
					continue
				}
				switch redisMsg.Type {
				case messageTypePublication:
					b.handleLivePublication(channelName, redisMsg, redisMsg.Offset)
				case messageTypeOccupancy:
					// Occupancy has no stream offset: it must never go
					// through deliverOnce or the publication handler. It is
					// fanned to the occupancy handler only (B2).
					occ, derr := deserializeOccupancy([]byte(m.Payload))
					if derr != nil {
						b.occupancyFailures.Add(1)
						log.WarnContext(context.Background(), "live bus: dropped malformed occupancy event",
							"channel", channelName, "error", derr)
						continue
					}
					b.dispatchOccupancy(channelName, occ)
				default:
					// Unknown live envelope type: never a publication, never
					// occupancy — drop.
				}
			default:
				// *redis.Pong (health pings) and anything else.
			}
		}
	}
}

// runLiveHealthCheck keeps the go-redis Channel wrapper's dead-connection
// detection (S1M-16): it pings the connection whenever no item has been
// received for liveHealthCheckInterval, and closes the pub/sub on ping
// failure so the blocked Receive unblocks and the retry loop rebuilds the
// connection. It returns when recvStop closes (teardown), ctx is done, or
// the connection failed.
func (b *redisBroker) runLiveHealthCheck(pubsub *redis.PubSub, activity <-chan struct{}, recvStop <-chan struct{}, ctx context.Context) {
	go func() {
		timer := time.NewTimer(liveHealthCheckInterval)
		defer timer.Stop()
		for {
			select {
			case <-recvStop:
				return
			case <-ctx.Done():
				return
			case <-activity:
				// Any received item resets the idle timer.
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(liveHealthCheckInterval)
			case <-timer.C:
				pingCtx, cancel := context.WithTimeout(context.Background(), liveHealthPingTimeout)
				err := pubsub.Ping(pingCtx)
				cancel()
				if err != nil {
					log.WarnContext(context.Background(), "live bus: pubsub health ping failed; closing connection for rebuild",
						"error", err)
					_ = pubsub.Close()
					return
				}
				timer.Reset(liveHealthCheckInterval)
			}
		}
	}()
}

// catchUpCallTimeout bounds one channel's XRangeN during catch-up (P1-10).
// The pre-fix call rode the caller ctx with no deadline: a Redis stall on
// one channel's replay stalled the whole catch-up pass, live consumption
// stayed down for everyone, and the go-redis subscriber buffer started
// dropping while the socket-level timeouts (3-12s per command) were the
// only bound. The value sits above go-redis's own ReadTimeout (3s) with
// retry headroom, so under load the socket timeout fires first and only a
// genuinely stuck pass hits this budget.
const catchUpCallTimeout = 10 * time.Second

// catchUpMissed replays publications that were missed while the given pub/sub
// connection was down: for every channel owned by that connection (same fnv1a
// shard as the live subscriptions) with a recorded delivery baseline it
// re-reads the stream from lastOffset+1 and feeds the handler — a single
// connection failing only replays its own subset, the other connections'
// channels are untouched (S1M-16). The baselines cover wildcard-hit channels
// too (deliverOnce records lastOffsets for every delivered channel), so
// wildcard subscribers now get catch-up as well — the old exact-channels-only
// iteration silently skipped them with no replay and no notice (P1-10). When
// the replayed range is truncated, the stream no longer holds the baseline,
// or the replay call fails, the missing entries cannot be replayed: the gap
// is surfaced (warning + counter, plus one GapHandler notification per
// channel per catch-up pass when a handler is registered, C6) instead of
// failing silently — the failure path previously just logged and skipped,
// resuming live delivery as if nothing had been missed.
func (b *redisBroker) catchUpMissed(ctx context.Context, connIdx int) {
	b.subMu.RLock()
	offsets := make(map[string]uint64, len(b.lastOffsets))
	seqs := make(map[string]uint64, len(b.lastSeqs))
	for ch, off := range b.lastOffsets {
		if b.liveConnIndex(b.opts.PubSubPrefix+ch) == connIdx {
			offsets[ch] = off
		}
	}
	for ch, s := range b.lastSeqs {
		if b.liveConnIndex(b.opts.PubSubPrefix+ch) == connIdx {
			seqs[ch] = s
		}
	}
	b.subMu.RUnlock()

	for ch, last := range offsets {
		if last == 0 {
			// No known delivery baseline: the gap cannot be bounded, skip.
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, catchUpCallTimeout)
		msgs, err := b.client.XRangeN(cctx, b.opts.StreamPrefix+ch, streamStartID(last+1), "+", int64(b.opts.StreamMaxLength)).Result()
		cancel()
		if err != nil {
			log.WarnContext(ctx, "catch-up failed; the missed range cannot be replayed", err, "channel", ch)
			// The missed range cannot be bounded or replayed: say so (P1-10)
			// instead of resuming live delivery as if nothing had happened.
			b.catchUpGaps.Add(1)
			b.notifyGap(stream.CatchUpGap{
				Channel:        ch,
				Reason:         stream.HistoryGapReplayTruncated,
				LastGoodOffset: last,
			})
			continue
		}
		for _, m := range msgs {
			data, ok := m.Values["data"].(string)
			if !ok {
				continue
			}
			redisMsg, err := deserializeMessage([]byte(data))
			if err != nil || redisMsg.Type != messageTypePublication {
				continue
			}
			pub := messageToPublication(ch, redisMsg, parseStreamOffset(m.ID))
			// The stream's data JSON carries no seq: the dense seq lives in
			// the entry's "s" field.
			pub.Seq = streamEntrySeq(m)
			b.deliverOnce(ch, pub)
		}
		// A successful catch-up replay heals the channel: pressure evidence
		// from the previous connection does not survive a full replay (D4,
		// P0-2 degraded-state placement).
		if len(msgs) > 0 {
			b.clearDegraded(ch)
		}
		notified := b.checkCatchUpSeqGap(ctx, ch, msgs, seqs[ch], last)
		b.checkCatchUpGap(ctx, ch, msgs, last, notified)
	}
}

// notifyGap invokes the registered catch-up gap handler (C6), if any. A nil
// handler is a no-op (detection counters and warnings are unaffected), and a
// handler panic is recovered and logged so it can never break catch-up.
func (b *redisBroker) notifyGap(gap stream.CatchUpGap) {
	b.gapHandlerMu.RLock()
	handler := b.gapHandler
	b.gapHandlerMu.RUnlock()
	if handler == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			log.ErrorContext(context.Background(), "panic in catch-up gap handler",
				fmt.Errorf("panic: %v, channel: %s", r, gap.Channel))
		}
	}()
	handler(gap)
}

// checkCatchUpSeqGap detects middle holes inside the replayed catch-up range
// using the dense per-channel seq (C4): the baseline is the last delivered
// seq, and every consecutive known pair must differ by exactly one. Detected
// holes are counted and logged, and the first hole per catch-up pass is
// reported to the gap handler (C6) with the last continuous entry before the
// hole as the last-known-good position. A legacy baseline or a legacy entry
// (seq 0) breaks the evidence chain and skips the corresponding check —
// rather miss than libel. baselineOffset is the delivery baseline's offset
// (the last-good offset when the hole opens right after the baseline).
// It reports whether a gap notification was emitted, so the caller can cap
// notifications at one per channel per catch-up pass.
func (b *redisBroker) checkCatchUpSeqGap(ctx context.Context, ch string, msgs []redis.XMessage, baseline uint64, baselineOffset uint64) bool {
	prev := baseline
	prevOffset := baselineOffset
	notified := false
	for _, m := range msgs {
		seq := streamEntrySeq(m)
		if seq == 0 {
			prev = 0
			prevOffset = 0
			continue
		}
		if prev > 0 && seq != prev+1 {
			b.catchUpGaps.Add(1)
			log.WarnContext(ctx, "catch-up middle gap detected: dense seq discontinuity in replayed range",
				"channel", ch, "prev_seq", prev, "entry_seq", seq)
			if !notified {
				notified = true
				b.notifyGap(stream.CatchUpGap{
					Channel:        ch,
					Reason:         stream.HistoryGapMiddle,
					LastGoodSeq:    prev,
					LastGoodOffset: prevOffset,
				})
			}
		}
		prev = seq
		prevOffset = parseStreamOffset(m.ID)
	}
	return notified
}

// checkCatchUpGap detects catch-up ranges that could not be replayed in
// full. Under approximate trimming the stream can hold slightly more than
// StreamMaxLength entries, so a full XRangeN batch is not proof that the
// newest entry was reached: when the newest stream offset is beyond the last
// replayed one, the truncated tail cannot be replayed and the gap is
// surfaced as a warning + counter, plus one GapHandler notification with
// HistoryGapReplayTruncated (C6) unless this channel already notified in the
// current catch-up pass (see the Broker contract in broker.go). Middle holes
// inside the replayed range are detected separately via the dense
// per-channel seq (checkCatchUpSeqGap, C4).
func (b *redisBroker) checkCatchUpGap(ctx context.Context, ch string, msgs []redis.XMessage, last uint64, alreadyNotified bool) {
	if len(msgs) < int(b.opts.StreamMaxLength) {
		// The range was not truncated: nothing newer was missed.
		return
	}
	deliveredTail := last
	if n := len(msgs); n > 0 {
		deliveredTail = parseStreamOffset(msgs[n-1].ID)
	}
	newest, err := b.newestStreamOffset(ctx, b.opts.StreamPrefix+ch)
	if err != nil {
		log.WarnContext(ctx, "catch-up gap check failed", err, "channel", ch)
		return
	}
	if newest > deliveredTail {
		b.catchUpGaps.Add(1)
		log.WarnContext(ctx, "catch-up gap detected: stream entries newer than the replayed tail were not delivered",
			"channel", ch, "last_replayed_offset", deliveredTail, "newest_stream_offset", newest)
		if !alreadyNotified {
			b.notifyGap(stream.CatchUpGap{
				Channel:        ch,
				Reason:         stream.HistoryGapReplayTruncated,
				LastGoodOffset: deliveredTail,
			})
		}
	}
}

// newestStreamOffset returns the offset of the newest entry in the stream
// (0 when the stream is empty or missing).
func (b *redisBroker) newestStreamOffset(ctx context.Context, stream string) (uint64, error) {
	msgs, err := b.client.XRevRangeN(ctx, stream, "+", "-", 1).Result()
	if err != nil {
		return 0, err
	}
	if len(msgs) == 0 {
		return 0, nil
	}
	return parseStreamOffset(msgs[0].ID), nil
}

// noteLiveSeqGap counts live publications lost between the delivery baseline
// and the incoming dense seq (D3): publications dropped before the blocking
// Receive() consumer could read them (e.g. a client-output-buffer-limit
// disconnect) surface as a seq jump, so it is counted here instead of
// vanishing. A detected jump is
// buffer-overflow evidence, so it also marks the channel degraded (D4). It
// runs on the live publication path only, right before deliverOnce advances
// the same lastSeqs baseline (C4), serialized by deliverMu — no new lock.
// Legacy payloads (Seq 0, the C4 break-chain semantics) and the first
// sequenced publication after a baseline reset (lastSeqs 0, e.g. right after
// a reconnect catch-up) never count. A nil metrics object disables counting.
// It reports whether a jump was detected, so the caller can keep the
// degraded mark on the very publication that evidenced the loss (P0-2:
// delivering one message must not declare the channel healthy again while
// the jump it carried just marked it degraded).
func (b *redisBroker) noteLiveSeqGap(channel string, seq uint64) bool {
	if seq == 0 {
		return false
	}
	metrics := b.getMetrics()
	if metrics == nil {
		return false
	}
	b.deliverMu.Lock()
	b.subMu.RLock()
	last := b.lastSeqs[channel]
	b.subMu.RUnlock()
	b.deliverMu.Unlock()
	if last > 0 && seq > last+1 {
		metrics.LiveDropTotal.Add(float64(seq - last - 1))
		b.markDegraded(channel, "publication_seq_gap")
		return true
	}
	return false
}

// handleLivePublication runs the live publication path for one pub/sub
// message: seq-gap detection, exactly-once delivery, then degraded-state
// maintenance. A publication that itself evidenced a seq jump must not
// clear the degraded mark it just set (P0-2) — the channel is missing
// messages even though this one was delivered. A healthy publication clears
// the mark on successful delivery (D4).
func (b *redisBroker) handleLivePublication(channel string, redisMsg *redisMessage, offset uint64) {
	jumped := b.noteLiveSeqGap(channel, redisMsg.Seq)
	b.deliverOnce(channel, messageToPublication(channel, redisMsg, offset))
	if !jumped {
		b.clearDegraded(channel)
	}
}

// deliverOnce hands a publication to the handler exactly once per channel
// offset. The duplicate check and the lastOffset advance run inside one
// critical section, so live delivery and reconnect catch-up can never
// double-deliver the same offset: the second deliverer always observes the
// offset as already recorded. The dense seq baseline (lastSeqs, C4) advances
// in the same critical section, but only for publications with Seq > 0 —
// legacy payloads leave it untouched. The handler invocation itself runs
// outside the critical section, on a per-channel worker (see dispatch), so a
// slow handler cannot serialize delivery across all channels or stall
// catch-up.
func (b *redisBroker) deliverOnce(channel string, pub *stream.Publication) {
	if pub.Offset == 0 {
		// Transient publications have no stream offset and cannot be
		// deduplicated; deliver unconditionally.
		b.dispatch(channel, pub)
		return
	}

	b.deliverMu.Lock()
	b.subMu.RLock()
	last, ok := b.lastOffsets[channel]
	b.subMu.RUnlock()
	if ok && last >= pub.Offset {
		b.deliverMu.Unlock()
		// A strictly lower offset than the delivery cursor is not the
		// legitimate same-offset race between live delivery and reconnect
		// catch-up (those compare equal): it is a publication whose PUBLISH
		// landed after a higher offset's — PUBLISH/offset reorder evidence
		// (P0-2). The atomic publish script makes that impossible for
		// same-version nodes; count and log it so any recurrence
		// (mixed-version rollout, external publisher) is visible instead of
		// silently lost.
		if last > pub.Offset {
			if metrics := b.getMetrics(); metrics != nil {
				metrics.LiveReorderTotal.Add(1)
			}
			log.WarnContext(context.Background(), "live bus: publication arrived out of order and was dropped (dedupe)",
				"channel", channel, "offset", pub.Offset, "delivered_offset", last)
		}
		return
	}
	b.subMu.Lock()
	b.lastOffsets[channel] = pub.Offset
	if pub.Seq > 0 {
		b.lastSeqs[channel] = pub.Seq
	}
	b.subMu.Unlock()
	b.deliverMu.Unlock()

	b.dispatch(channel, pub)
}

// deliver invokes the publication handler, converting a panic into a logged
// error so a misbehaving handler cannot take down the pub/sub consumer
// goroutine. Delivery errors are logged and counted, never propagated to
// Publish callers (see the Broker contract in broker.go).
func (b *redisBroker) deliver(channel string, pub *stream.Publication) {
	if b.handler == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			b.handlerFailures.Add(1)
			log.ErrorContext(context.Background(), "panic in publication handler",
				fmt.Errorf("panic: %v, channel: %s", r, channel))
		}
	}()
	if err := b.handler(channel, pub); err != nil {
		b.handlerFailures.Add(1)
		log.ErrorContext(context.Background(), "publication handler failed", err, "channel", channel)
	}
}

// deliverOccupancy invokes the occupancy handler, converting a panic into a
// logged error so a misbehaving handler cannot take down a worker. Occupancy
// handler errors are logged and counted, never propagated (KD-K14).
func (b *redisBroker) deliverOccupancy(channel string, evt occupancy.OccupancyEvent) {
	if b.occHandler == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			b.occupancyFailures.Add(1)
			log.ErrorContext(context.Background(), "panic in occupancy handler",
				fmt.Errorf("panic: %v, channel: %s", r, channel))
		}
	}()
	if err := b.occHandler(channel, evt); err != nil {
		b.occupancyFailures.Add(1)
		log.ErrorContext(context.Background(), "occupancy handler failed", err, "channel", channel)
	}
}

// messageToPublication converts a deserialized redisMessage into a
// Publication for the given channel. The offset is passed explicitly because
// live pub/sub payloads carry it inside the envelope while stream entries
// (catch-up) must derive it from the stream ID instead. The dense seq comes
// from the envelope (live) or is backfilled by the caller from the stream
// entry's "s" field (catch-up).
func messageToPublication(channelName string, redisMsg *redisMessage, offset uint64) *stream.Publication {
	pub := &stream.Publication{
		Channel:     channelName,
		Offset:      offset,
		Seq:         redisMsg.Seq,
		Epoch:       redisMsg.Epoch,
		Payload:     redisMsg.Payload,
		Kind:        redisMsg.Kind,
		ContentType: redisMsg.ContentType,
		Id:          redisMsg.Id,
		Metadata:    redisMsg.Metadata,
		Time:        redisMsg.Time,
		ClientInfo:  redisMsg.clientInfoToPublication(),
	}
	if pub.Time == 0 {
		pub.Time = time.Now().UnixMilli()
	}
	return pub
}

// setConnPubSub records connection c's live pub/sub subscription and resets
// its active-name mirror: every connection starts from an empty subscription
// set, rebuilt in runPubSub. The degraded marks of the channels this
// connection carries are reset as well (D4): pressure evidence belongs to
// the previous connection.
func (b *redisBroker) setConnPubSub(c *liveConn, pubsub *redis.PubSub) {
	b.pubsubMu.Lock()
	c.pubsub = pubsub
	c.liveActive = make(map[string]struct{})
	b.pubsubMu.Unlock()
	b.clearAllDegradedForConn(c.idx)
}

// clearConnPubSub clears connection c's recorded subscription when it is no
// longer active.
func (b *redisBroker) clearConnPubSub(c *liveConn, pubsub *redis.PubSub) {
	b.pubsubMu.Lock()
	if c.pubsub == pubsub {
		c.pubsub = nil
		c.liveActive = make(map[string]struct{})
	}
	b.pubsubMu.Unlock()
}

// readyAck counts connection c's first control-channel ack toward the
// broker-wide Ready: readyCh closes once every connection has confirmed its
// control subscription exactly once (reconnects of a single connection never
// recount). A connection stuck in its retry backoff holds Ready open — the
// sharded equivalent of the single-connection bus never going Ready while it
// cannot connect (S1M-16). Called only from c's runPubSub goroutine
// (readyCounted is consumer-goroutine-only).
func (b *redisBroker) readyAck(c *liveConn) {
	if c.readyCounted {
		return
	}
	c.readyCounted = true
	if b.readyAcks.Add(1) == int64(len(b.liveConns)) {
		b.readyOnce.Do(func() { close(b.readyCh) })
	}
}
