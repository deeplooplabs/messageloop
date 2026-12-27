package redisbroker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/deeplooplabs/messageloop/internal/cluster"
	"github.com/deeplooplabs/messageloop/internal/metrics"

	"github.com/deeplooplabs/messageloop/internal/channel"
	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/log"
	"github.com/deeplooplabs/messageloop/internal/occupancy"
	"github.com/deeplooplabs/messageloop/internal/stream"
	"github.com/deeplooplabs/messageloop/pkg/topics"
)

// redisBroker implements stream.Broker using Redis Streams (history)
// and Redis Pub/Sub (real-time fan-out).
type redisBroker struct {
	client  redis.UniversalClient
	opts    *Options
	handler stream.PublicationHandler
	// occHandler receives live occupancy events (B2). Set via
	// SetOccupancyHandler before Start; never the publication handler.
	occHandler stream.OccupancyHandler
	// gapHandler receives catch-up gap notifications (C6). Set via
	// SetGapHandler; nil disables client notification while detection
	// counters/logging keep running. Written before Start and read on the
	// catch-up path, so it is guarded by gapHandlerMu for tests that
	// register it on a running broker.
	gapHandlerMu sync.RWMutex
	gapHandler   stream.GapHandler
	// epoch is set by initEpoch during Start and read concurrently by
	// Publish/PublishTransient/Epoch, so it is guarded by atomic.Value.
	epoch atomic.Value

	// Subscription bookkeeping. Exact channels and wildcard patterns are
	// reference counted: the hub removes a broker subscription whenever any
	// wildcard subscriber leaves (hub.removeWildcardSub always reports
	// last=true), so the broker must keep the interest until the count
	// reaches zero.
	subMu      sync.RWMutex
	subscribed map[string]int                  // exact channel -> refcount
	wcCounts   map[string]int                  // wildcard pattern -> refcount
	wcHandles  map[string]*topics.Subscription // pattern -> matcher handle
	matcher    topics.Matcher                  // wildcard pattern matching

	// readyCh is closed once the pub/sub subscription has been confirmed
	// (Ready semantics, aligned with the memory broker).
	readyCh   chan struct{}
	readyOnce sync.Once

	// lastOffsets tracks the highest delivered stream offset per exact
	// channel; it seeds the reconnect catch-up and deduplicates live vs
	// replayed delivery. Guarded by subMu.
	lastOffsets map[string]uint64

	// lastSeqs tracks the highest delivered dense per-channel seq per exact
	// channel, in parallel with lastOffsets (C4). It is the baseline for the
	// reconnect catch-up middle-gap check; only publications with Seq > 0
	// advance it. Guarded by subMu.
	lastSeqs map[string]uint64

	// deliverMu serializes the check+record of each offset so live delivery
	// and catch-up can never double-deliver, no matter the interleaving
	// between the two paths. The handler runs on the worker pool outside
	// this lock (see deliverOnce/dispatch).
	deliverMu sync.Mutex

	// degraded tracks the channels with live delivery-pressure evidence
	// (D4): an occupancy event dropped because its worker queue was full, or
	// a publication dense-seq jump detected by noteLiveSeqGap. A channel is
	// flagged on the transition only, cleared on its next successful enqueue
	// (dispatch/dispatchOccupancy), and the whole set is reset on every
	// reconnect (setActivePubSub). The set has no consumers beyond the
	// live_degraded_channels gauge and logs: it never feeds back into
	// interest or publish decisions. Guarded by degradedMu, a leaf lock: it
	// is never held while acquiring deliverMu/subMu/pubsubMu (at most
	// metricsMu, which itself never reaches back), so the established
	// deliverMu → subMu order is untouched.
	degradedMu sync.Mutex
	degraded   map[string]struct{}
	// degradedCount mirrors len(degraded) for the lock-free fast path in
	// clearDegraded: every publication on the data plane calls it, and taking
	// a global mutex there serialises all delivery workers for nothing on a
	// healthy bus. Always written under degradedMu, right after the map
	// changes; a reader that sees a stale non-zero value just takes the lock
	// and finds nothing, and the one stale-zero window right after a mark
	// self-heals on the next publication.
	degradedCount atomic.Int64

	// deliveryActive is true once the handler worker pool is running (see
	// startDeliveryWorkers). Before Start, deliverOnce dispatches inline.
	deliveryActive atomic.Bool
	// deliverChans routes publications to the per-channel workers.
	deliverChans [deliveryWorkers]chan delivery

	// handlerFailures counts publication handler errors and panics (see
	// deliver). Guarded by atomic ops; wiring into Prometheus would require
	// a metrics hook on the broker.
	handlerFailures atomic.Uint64
	// occupancyFailures counts occupancy handler errors, panics and
	// malformed occupancy envelopes that were dropped.
	occupancyFailures atomic.Uint64
	// catchUpGaps counts reconnect catch-up ranges that could not be
	// replayed in full (see checkCatchUpGap).
	catchUpGaps atomic.Uint64

	// metrics is the shared Prometheus metrics object (D3), wired via
	// SetMetrics after construction. Nil disables counting (nil-tolerant,
	// same paradigm as the cluster command bus).
	metricsMu sync.RWMutex
	metrics   *metrics.Metrics

	// liveConns is the fixed table of live-bus pub/sub connections
	// (S1M-16): len(opts.LiveConnections) runner structs, each owning its
	// subscription shard, liveOp queue, and runPubSub consumer loop. The
	// length is fixed at construction — reconnects never re-route interest.
	// Each entry's pubsub/liveActive are guarded by pubsubMu (one mutex for
	// the whole table: guards only brief mirror updates, never the consumer
	// loops).
	pubsubMu  sync.Mutex
	liveConns []*liveConn
	// readyAcks counts the connections whose control-channel subscription
	// has been confirmed; readyCh closes when it reaches len(liveConns)
	// (see readyAck). Atomic increments from the K consumer goroutines.
	readyAcks atomic.Int64

	// liveDesired tracks the desired live-sub set at the last enqueue: the
	// diff between it and the recomputed set yields the ops to apply. Guarded
	// by subMu.
	liveDesired map[string]struct{}
	// liveOpsDropped counts live-subscription changes dropped because their
	// connection's queue was full (that consumer was stuck on a dead
	// connection); the reconnect rebuild recovers the desired set. One
	// global counter across the per-connection queues.
	liveOpsDropped atomic.Uint64
}

// New creates a new Redis-backed Broker.
// Call go broker.Start(ctx, handler) to start processing events.
func New(cfg config.RedisConfig) stream.Broker {
	opts := NewOptions(cfg)
	b := &redisBroker{
		client:      newRedisClient(opts),
		opts:        opts,
		subscribed:  make(map[string]int),
		wcCounts:    make(map[string]int),
		wcHandles:   make(map[string]*topics.Subscription),
		matcher:     topics.NewCSTrieMatcher(),
		readyCh:     make(chan struct{}),
		lastOffsets: make(map[string]uint64),
		lastSeqs:    make(map[string]uint64),
		degraded:    make(map[string]struct{}),
		liveDesired: make(map[string]struct{}),
	}
	b.initLiveConns()
	return b
}

// initLiveConns allocates the live-bus connection table from the
// construction-time opts.LiveConnections (S1M-16). Called once from the
// constructors; the length never changes afterwards.
func (b *redisBroker) initLiveConns() {
	k := b.opts.LiveConnections
	if k < 1 {
		k = 1
	}
	b.liveConns = make([]*liveConn, k)
	for i := range b.liveConns {
		b.liveConns[i] = &liveConn{
			idx:            i,
			liveActive:     make(map[string]struct{}),
			liveOps:        make(chan liveOp, liveOpsBufferSize),
			pendingLiveOps: make(map[string][]chan struct{}),
		}
	}
}

// Ready returns a channel that is closed once the pub/sub subscription is
// live. It closes exactly once; reconnections after the initial ready do not
// reset it.
func (b *redisBroker) Ready() <-chan struct{} {
	return b.readyCh
}

// Start verifies the Redis connection, initializes the cluster-wide epoch,
// runs the client-output-buffer-limit startup precheck, starts the bounded
// delivery worker pool, and then runs one Pub/Sub consumer loop per live-bus
// connection (S1M-16) until ctx is cancelled. Intended to be called as:
// go broker.Start(ctx, handler).
func (b *redisBroker) Start(ctx context.Context, handler stream.PublicationHandler) error {
	b.handler = handler

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := b.client.Ping(pingCtx).Err(); err != nil {
		return fmt.Errorf("redis broker: connect: %w", err)
	}
	if err := b.initEpoch(ctx); err != nil {
		return fmt.Errorf("redis broker: init epoch: %w", err)
	}
	b.checkClientOutputBufferLimit(ctx)

	b.startDeliveryWorkers(ctx)
	defer func() { _ = b.client.Close() }()

	// One retry loop per live connection: a failing connection only rebuilds
	// its own subscription subset, the others keep delivering.
	var wg sync.WaitGroup
	for _, c := range b.liveConns {
		wg.Add(1)
		go func(c *liveConn) {
			defer wg.Done()
			_ = b.runPubSubWithRetry(ctx, c)
		}(c)
	}
	wg.Wait()
	return nil
}

// clientOutputBufferCheckTimeout bounds the startup CONFIG GET precheck. The
// precheck is advisory: a slow or wrong-replying Redis must not delay
// startup, so any failure skips the check.
const clientOutputBufferCheckTimeout = 5 * time.Second

// checkClientOutputBufferLimit verifies the deployment prerequisite of the
// blocking Receive() live consumer (S1M-16, design §3.4): Redis must be
// configured with a non-zero client-output-buffer-limit pubsub, because a
// stalled consumer now backpressures into the Redis connection instead of
// dropping messages in a Go buffer. A zero limit is warned about with the
// recommended value ("256mb 64mb 60"); a disabled/forbidden CONFIG command
// (managed Redis, restricted user) skips the check without failing startup.
// It runs once at startup; the warning is the event log form of the metric
// (no dedicated gauge — the value is deployment-static per instance).
func (b *redisBroker) checkClientOutputBufferLimit(ctx context.Context) {
	cctx, cancel := context.WithTimeout(ctx, clientOutputBufferCheckTimeout)
	defer cancel()
	res, err := b.client.ConfigGet(cctx, "client-output-buffer-limit").Result()
	if err != nil {
		log.InfoContext(ctx, "live bus: client-output-buffer-limit precheck skipped: CONFIG GET unavailable",
			"error", err)
		return
	}
	raw, ok := res["client-output-buffer-limit"]
	if !ok {
		log.InfoContext(ctx, "live bus: client-output-buffer-limit precheck skipped: unexpected CONFIG GET reply shape")
		return
	}
	hard, soft, seconds, ok := parsePubsubOutputBufferLimit(raw)
	if !ok {
		log.InfoContext(ctx, "live bus: client-output-buffer-limit precheck skipped: no pubsub class in reply",
			"reply", raw)
		return
	}
	if hard == 0 {
		log.WarnContext(ctx, "live bus: client-output-buffer-limit pubsub is 0 (unbounded): the live consumer relies on it for backpressure — set it, recommended \"256mb 64mb 60\"",
			"hard", hard, "soft", soft, "seconds", seconds)
		return
	}
	log.InfoContext(ctx, "live bus: client-output-buffer-limit pubsub precheck ok",
		"hard", hard, "soft", soft, "seconds", seconds)
}

// parsePubsubOutputBufferLimit parses a client-output-buffer-limit CONFIG
// value ("normal 0 0 0 replica 268435456 67108864 60 pubsub 33554432 8388608 60")
// into the pubsub class's hard limit (bytes), soft limit (bytes), and soft
// window (seconds). ok is false when the pubsub class is absent or its three
// integers cannot be read — the caller skips the precheck rather than guess.
func parsePubsubOutputBufferLimit(raw string) (hard, soft int64, seconds int, ok bool) {
	fields := strings.Fields(raw)
	for i := 0; i < len(fields); i++ {
		if fields[i] != "pubsub" {
			continue
		}
		if i+3 >= len(fields) {
			return 0, 0, 0, false
		}
		h, errH := strconv.ParseInt(fields[i+1], 10, 64)
		s, errS := strconv.ParseInt(fields[i+2], 10, 64)
		t, errT := strconv.Atoi(fields[i+3])
		if errH != nil || errS != nil || errT != nil {
			return 0, 0, 0, false
		}
		return h, s, t, true
	}
	return 0, 0, 0, false
}

// initEpoch derives the cluster-wide epoch from a fixed Redis key: the first
// node to start creates it (SET NX) and every node (including restarts of the
// same deployment) reuses the stored value, so a node restart does not
// invalidate client offsets and force a full recovery.
func (b *redisBroker) initEpoch(ctx context.Context) error {
	c, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	// Set with NX replaces the deprecated SetNX; a Nil reply means the key
	// already existed (another node won the race), which is not a failure.
	if _, err := b.client.SetArgs(c, b.opts.EpochKey, uuid.NewString(), redis.SetArgs{Mode: "NX"}).Result(); err != nil && !errors.Is(err, redis.Nil) {
		return err
	}
	epoch, err := b.client.Get(c, b.opts.EpochKey).Result()
	if err != nil {
		return err
	}
	b.epoch.Store(epoch)
	return nil
}

// Subscribe registers interest in ch on this node. Wildcard patterns are
// matched against incoming pub/sub channels via the topic matcher; both
// exact channels and patterns are reference counted so the underlying
// interest is kept until every subscriber has left. Keys that
// CompileInterest rejects (unroutable patterns like "*.room", bare "*"/"**",
// malformed topics) are refused with ErrPatternNotRoutable / ErrBadTopic
// before any state changes (A3). First subscriptions enqueue the compiled
// Redis live-subscription change; the pub/sub consumer applies it without
// holding subMu.
func (b *redisBroker) Subscribe(ch string) error {
	if _, err := channel.CompileInterest(ch); err != nil {
		return err
	}
	var ops []liveOp
	b.subMu.Lock()
	first := false
	if topics.IsWildcard(ch) {
		b.wcCounts[ch]++
		if b.wcCounts[ch] == 1 {
			sub, err := b.matcher.Subscribe(ch, ch)
			if err != nil {
				delete(b.wcCounts, ch)
				b.subMu.Unlock()
				return err
			}
			b.wcHandles[ch] = sub
			first = true
		}
	} else {
		b.subscribed[ch]++
		first = b.subscribed[ch] == 1
	}
	if first {
		ops = b.liveDiffLocked()
	}
	b.subMu.Unlock()
	b.enqueueLiveOps(ops)
	return nil
}

// Unsubscribe removes interest in ch on this node, keeping the interest
// while the reference count is still above zero. Last unsubscriptions enqueue
// the compiled Redis live-subscription removal (only when no other key shares
// the same compiled channel/pattern, see liveDiffLocked).
func (b *redisBroker) Unsubscribe(ch string) error {
	var ops []liveOp
	b.subMu.Lock()
	last := false
	if topics.IsWildcard(ch) {
		if b.wcCounts[ch] > 0 {
			b.wcCounts[ch]--
			if b.wcCounts[ch] == 0 {
				delete(b.wcCounts, ch)
				if sub, ok := b.wcHandles[ch]; ok {
					b.matcher.Unsubscribe(sub)
					delete(b.wcHandles, ch)
				}
				last = true
			}
		}
	} else {
		if b.subscribed[ch] > 0 {
			b.subscribed[ch]--
			if b.subscribed[ch] == 0 {
				delete(b.subscribed, ch)
				// The delivery baseline is meaningless without subscribers:
				// drop it so the map cannot grow without bound, and a fresh
				// subscription starts from its own baseline instead of
				// replaying history the previous subscriber already consumed.
				delete(b.lastOffsets, ch)
				delete(b.lastSeqs, ch)
				last = true
			}
		}
	}
	if last {
		ops = b.liveDiffLocked()
	}
	b.subMu.Unlock()
	b.enqueueLiveOps(ops)
	return nil
}

// interested reports whether this node wants messages for the given concrete
// channel: exact subscriptions or any wildcard pattern that matches it.
// Patterns are additionally verified with MatchAfterCompile so the Redis
// glob over-match (Redis "*" crosses dots: "im.room.*" also covers
// "im.room.a.b") is discarded before delivery (A3 §4).
func (b *redisBroker) interested(ch string) bool {
	b.subMu.RLock()
	defer b.subMu.RUnlock()
	if b.subscribed[ch] > 0 {
		return true
	}
	for _, pattern := range b.matcher.Lookup(ch) {
		key, ok := pattern.(string)
		if ok && channel.MatchAfterCompile(key, ch) {
			return true
		}
	}
	return false
}

// publishScript atomically assigns the per-channel dense seq, appends the
// history stream entry, and PUBLISHes the live envelope (C4 + P0-2).
//
// Redis Lua scripts execute atomically, but a runtime error does NOT roll
// back commands that already succeeded. The script therefore validates key
// types BEFORE INCR and uses redis.pcall around XADD; if XADD still fails, it
// restores the previous sequence counter (or deletes it when it did not
// exist) before returning the error. Once XADD succeeds the history commit is
// authoritative and TTL/PUBLISH/idempotency-claim failures are best-effort,
// matching the broker contract that a successful Publish means the log
// accepted the publication.
//
// PRR-13 idempotency (P0-2/D2-B): when ARGV[6] names an idempotency window
// key, the script first checks it — an entry whose stored epoch matches the
// current one (ARGV[7]) means this (channel, key) was published inside the
// window, so the script returns the stored value ({1, 0, value}) with no
// side effect and the caller reports a duplicate carrying the first
// publication's stream id. Otherwise the commit below claims the key
// atomically with the stream append (value `epoch:streamID`, PX ARGV[8]),
// which is what makes the 2-minute window exact: no concurrent same-key
// publish can slip between claim and commit. The key stores the sha256 of
// the client key, never the key itself.
//
// KEYS: 1 = seq counter key, 2 = stream key, 3 = idempotency key (the key is
// always passed so multi-key scripts keep one slot in cluster mode; the
// check is disabled by ARGV[6] = ”).
// ARGV: 1 = maxLen, 2 = stream data, 3 = "1" for approximate MAXLEN trimming,
// 4 = TTL milliseconds (PEXPIRE), 5 = pub/sub channel, 6 = idempotency key
// (” = disabled), 7 = current broker epoch, 8 = idempotency window ms.
// Returns {0, seq, streamID} on a fresh publish, {1, 0, storedValue} on a
// windowed duplicate.
var publishScript = redis.NewScript(`
if ARGV[6] ~= '' then
  local v = redis.call('GET', KEYS[3])
  if v then
    local e = string.match(v, '^(.-):')
    if e == ARGV[7] then
      return {1, 0, v}
    end
  end
end
local seq_type = redis.call('TYPE', KEYS[1]).ok
if seq_type ~= 'none' and seq_type ~= 'string' then
  return redis.error_reply('WRONGTYPE sequence key must be a string')
end
local stream_type = redis.call('TYPE', KEYS[2]).ok
if stream_type ~= 'none' and stream_type ~= 'stream' then
  return redis.error_reply('WRONGTYPE stream key must be a stream')
end
local seq_existed = seq_type == 'string' and redis.call('EXISTS', KEYS[1]) == 1
local previous_seq
if seq_existed then
  previous_seq = tonumber(redis.call('GET', KEYS[1]))
end
local seq = redis.call('INCR', KEYS[1])
local add
if ARGV[3] == '1' then
  add = redis.pcall('XADD', KEYS[2], 'MAXLEN', '~', ARGV[1], '*', 's', seq, 'data', ARGV[2])
else
  add = redis.pcall('XADD', KEYS[2], 'MAXLEN', ARGV[1], '*', 's', seq, 'data', ARGV[2])
end
if type(add) == 'table' and add.err then
  if seq_existed and previous_seq then
    redis.call('SET', KEYS[1], previous_seq, 'KEEPTTL')
  else
    redis.call('DEL', KEYS[1])
  end
  return redis.error_reply(add.err)
end
redis.pcall('PEXPIRE', KEYS[1], ARGV[4])
redis.pcall('PEXPIRE', KEYS[2], ARGV[4])
if ARGV[6] ~= '' then
  redis.pcall('SET', KEYS[3], ARGV[7] .. ':' .. add, 'PX', ARGV[8])
end
local live = string.sub(ARGV[2], 1, string.len(ARGV[2]) - 1) .. ',"seq":' .. seq .. ',"sid":"' .. add .. '"}'
redis.pcall('PUBLISH', ARGV[5], live)
return {0, seq, add}
`)

// fencedPublishScript validates the caller's Session ownership epoch and
// commits the stream write in one Redis atomic execution. The first three
// arguments are the lease identity; any mismatch, missing/expired lease, or
// malformed lease returns before any seq/stream side effect. The idempotency
// window check (ARGV[10]/KEYS[4]) runs after the fence check, so a fenced-out
// session can neither publish nor claim a window key.
//
// KEYS: 1 = session lease key, 2 = seq counter key, 3 = stream key,
// 4 = idempotency key (disabled when ARGV[10] = ”).
// ARGV: 1 = session_id, 2 = node_id, 3 = incarnation_id, 4 = lease_version,
// 5 = maxLen, 6 = stream data, 7 = "1" for approximate trimming, 8 = TTL ms,
// 9 = pub/sub channel, 10 = idempotency key (” = disabled), 11 = current
// broker epoch, 12 = idempotency window ms.
// Returns {0, seq, streamID} on a fresh publish, {1, 0, storedValue} on a
// windowed duplicate.
//
// Key layout: standalone keeps the existing un-tagged prefixes. Cluster mode
// places the lease, sequence, stream, and idempotency keys under the shared
// {messageloop} hash tag, so all four still execute in one slot and this
// check-and-commit remains atomic. Do not split the lease check out of the
// script for Cluster compatibility.
var fencedPublishScript = redis.NewScript(`
local lease = redis.call('GET', KEYS[1])
if not lease then return redis.error_reply('ML_SESSION_FENCED') end
local owner = cjson.decode(lease)
if owner['session_id'] ~= ARGV[1]
   or owner['node_id'] ~= ARGV[2]
   or owner['incarnation_id'] ~= ARGV[3]
   or tonumber(owner['lease_version']) ~= tonumber(ARGV[4]) then
  return redis.error_reply('ML_SESSION_FENCED')
end

if ARGV[10] ~= '' then
  local v = redis.call('GET', KEYS[4])
  if v then
    local e = string.match(v, '^(.-):')
    if e == ARGV[11] then
      return {1, 0, v}
    end
  end
end
local seq_type = redis.call('TYPE', KEYS[2]).ok
if seq_type ~= 'none' and seq_type ~= 'string' then
  return redis.error_reply('WRONGTYPE sequence key must be a string')
end
local stream_type = redis.call('TYPE', KEYS[3]).ok
if stream_type ~= 'none' and stream_type ~= 'stream' then
  return redis.error_reply('WRONGTYPE stream key must be a stream')
end
local seq_existed = seq_type == 'string' and redis.call('EXISTS', KEYS[2]) == 1
local previous_seq
if seq_existed then
  previous_seq = tonumber(redis.call('GET', KEYS[2]))
end
local seq = redis.call('INCR', KEYS[2])
local add
if ARGV[7] == '1' then
  add = redis.pcall('XADD', KEYS[3], 'MAXLEN', '~', ARGV[5], '*', 's', seq, 'data', ARGV[6])
else
  add = redis.pcall('XADD', KEYS[3], 'MAXLEN', ARGV[5], '*', 's', seq, 'data', ARGV[6])
end
if type(add) == 'table' and add.err then
  if seq_existed and previous_seq then
    redis.call('SET', KEYS[2], previous_seq, 'KEEPTTL')
  else
    redis.call('DEL', KEYS[2])
  end
  return redis.error_reply(add.err)
end
redis.pcall('PEXPIRE', KEYS[2], ARGV[8])
redis.pcall('PEXPIRE', KEYS[3], ARGV[8])
if ARGV[10] ~= '' then
  redis.pcall('SET', KEYS[4], ARGV[11] .. ':' .. add, 'PX', ARGV[12])
end
local live = string.sub(ARGV[6], 1, string.len(ARGV[6]) - 1) .. ',"seq":' .. seq .. ',"sid":"' .. add .. '"}'
redis.pcall('PUBLISH', ARGV[9], live)
return {0, seq, add}
`)

// fencedTransientPublishScript is the transient counterpart: it validates the
// current session lease, claims the optional idempotency window key, and
// issues PUBLISH inside the same atomic script. The claim stores `epoch:`
// (transient publications carry no stream id); a matching-epoch entry returns
// duplicate without publishing.
//
// KEYS: 1 = session lease key, 2 = idempotency key (disabled when ARGV[9] =
// ”).
// ARGV: 1..4 = session_id/node_id/incarnation_id/lease_version,
// 5 = pub/sub channel, 6 = encoded message, 7 = idempotency key (” =
// disabled), 8 = current broker epoch, 9 = idempotency window ms.
// Returns 1 on a windowed duplicate, 0 after a published transient.
var fencedTransientPublishScript = redis.NewScript(`
local lease = redis.call('GET', KEYS[1])
if not lease then return redis.error_reply('ML_SESSION_FENCED') end
local owner = cjson.decode(lease)
if owner['session_id'] ~= ARGV[1]
   or owner['node_id'] ~= ARGV[2]
   or owner['incarnation_id'] ~= ARGV[3]
   or tonumber(owner['lease_version']) ~= tonumber(ARGV[4]) then
  return redis.error_reply('ML_SESSION_FENCED')
end
if ARGV[7] ~= '' then
  local v = redis.call('GET', KEYS[2])
  if v then
    local e = string.match(v, '^(.-):')
    if e == ARGV[8] then
      return 1
    end
  end
  redis.call('SET', KEYS[2], ARGV[8] .. ':', 'PX', ARGV[9])
end
return redis.call('PUBLISH', ARGV[5], ARGV[6])
`)

// transientIdempotencyScript is the unfenced transient claim+publish
// (PRR-13): it claims the idempotency window key and PUBLISHes in one atomic
// execution, so a concurrent same-key publish can never slip between claim
// and commit. Only keyed transient publishes reach it; the unkeyed system
// path stays the plain client.Publish call.
//
// KEYS: 1 = idempotency key.
// ARGV: 1 = pub/sub channel, 2 = encoded message, 3 = current broker epoch,
// 4 = idempotency window ms.
// Returns 1 on a windowed duplicate, 0 after a published transient.
var transientIdempotencyScript = redis.NewScript(`
local v = redis.call('GET', KEYS[1])
if v then
  local e = string.match(v, '^(.-):')
  if e == ARGV[3] then
    return 1
  end
end
redis.call('SET', KEYS[1], ARGV[3] .. ':', 'PX', ARGV[4])
return redis.call('PUBLISH', ARGV[1], ARGV[2])
`)

// Publish writes payload to the Redis Stream (for history) and broadcasts via
// Pub/Sub (for real-time delivery). Returns the stream offset assigned.
func (b *redisBroker) Publish(ch string, pub *stream.Publication) (uint64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	offset, _, err := b.publish(ctx, ch, pub, nil, "")
	return offset, err
}

// PublishFenced implements stream.FencedBroker. The ownership check and the
// stream/seq/live commit run in one Redis script, so an old owner cannot
// pause after a read and still commit after a takeover.
func (b *redisBroker) PublishFenced(ctx context.Context, ch string, pub *stream.Publication, fence stream.PublishFence) (uint64, error) {
	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	offset, _, err := b.publish(runCtx, ch, pub, &fence, "")
	return offset, err
}

// idempotencyKeyTTL is the Redis TTL of the PRR-13 idempotency window
// (PRR-13 §3.2: 2 minutes, D2 option B). A var so in-package tests can
// shorten the window instead of waiting out the real one.
var idempotencyKeyTTL = stream.IdempotentPublishWindow

// PublishIdempotent implements stream.IdempotentBroker: the dedup check,
// stream append, and live publish are one atomic script execution (see
// publishScript), so the 2-minute (channel, key) window is exact. A windowed
// duplicate returns the first publication's offset with no side effect. The
// key travels hashed (sha256) inside the Redis key name; the raw key is never
// stored.
func (b *redisBroker) PublishIdempotent(ctx context.Context, ch string, pub *stream.Publication, key string, fence *stream.PublishFence) (uint64, bool, error) {
	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return b.publish(runCtx, ch, pub, fence, key)
}

// PublishTransientIdempotent implements stream.IdempotentBroker for the
// transient path. The claim stores `epoch:` — transient publications carry no
// stream id — and the claim+PUBLISH run atomically in one script (fenced when
// a fence is supplied), so a duplicate never produces a live side effect.
func (b *redisBroker) PublishTransientIdempotent(ctx context.Context, ch string, pub *stream.Publication, key string, fence *stream.PublishFence) (bool, error) {
	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return b.publishTransient(runCtx, ch, pub, fence, key)
}

// idempotencyRedisKey builds the Redis key of one (channel, key) dedup
// window: <prefix><p|t>:<channel>:<sha256(key)>. The client key is only ever
// stored hashed (PRR-13 §3.2); the channel is namespaced already, so no
// tenant component is added. The p/t kind segment keeps transient and
// persistent publications of one key in separate windows.
func (b *redisBroker) idempotencyRedisKey(ch, key string, transient bool) string {
	kind := "p"
	if transient {
		kind = "t"
	}
	sum := sha256.Sum256([]byte(key))
	return b.opts.IdempotencyKeyPrefix + kind + ":" + ch + ":" + hex.EncodeToString(sum[:])
}

// parseIdempotencyStoredValue splits a window entry value `epoch:streamID`
// into its epoch and packed offset. An empty stream id (transient claim) or a
// malformed value parses to offset 0 — the caller's epoch comparison already
// decided reuse before this runs.
func parseIdempotencyStoredValue(v string) (epoch string, offset uint64) {
	e, id, _ := strings.Cut(v, ":")
	return e, parseStreamOffset(id)
}

func (b *redisBroker) publish(ctx context.Context, ch string, pub *stream.Publication, fence *stream.PublishFence, idempotencyKey string) (uint64, bool, error) {
	// Channels with explicit empty segments ("a.", ".a", "a..b") and the
	// empty channel are rejected up front so malformed channels never reach
	// Redis (B1).
	if err := topics.ValidateTopic(ch); err != nil {
		return 0, false, err
	}

	msg := &redisMessage{
		Type:        messageTypePublication,
		Channel:     ch,
		Payload:     pub.Payload,
		Kind:        pub.Kind,
		ContentType: pub.ContentType,
		Id:          pub.Id,
		Metadata:    pub.Metadata,
		Time:        time.Now().UnixMilli(),
		Epoch:       b.epochString(),
		ClientInfo:  clientInfoFromPublication(pub.ClientInfo),
		ExcludeSelf: pub.ExcludeSelf,
	}

	// First, write to stream to get the offset and the dense seq.
	streamData, err := serializeMessage(msg)
	if err != nil {
		return 0, false, err
	}
	// Per-publication history cap and TTL overrides (from channel policy):
	// a non-zero value wins over the broker global.
	maxLen := b.opts.StreamMaxLength
	if pub.HistorySize > 0 {
		maxLen = int64(pub.HistorySize)
	}
	ttl := b.opts.HistoryTTL
	if pub.HistoryTTL > 0 {
		ttl = pub.HistoryTTL
	}
	stream := b.opts.StreamPrefix + ch
	seqKey := b.opts.StreamPrefix + "seq:" + ch
	approx := "0"
	if b.opts.StreamApproximate {
		approx = "1"
	}
	// The idempotency key slot is always passed with a real (hashed) key name
	// so cluster mode keeps every script key in the {messageloop} slot; the
	// ARGV[6] flag (empty when the publish carries no idempotency key)
	// disables the check.
	idemKey := b.idempotencyRedisKey(ch, idempotencyKey, false)
	var res interface{}
	if fence != nil {
		if fence.SessionID == "" || fence.NodeID == "" || fence.IncarnationID == "" || fence.LeaseVersion == 0 {
			return 0, false, fmt.Errorf("%w: incomplete publish fence", cluster.ErrSessionFenced)
		}
		res, err = fencedPublishScript.Run(ctx, b.client,
			[]string{b.opts.ClusterSessionLeasePrefix + fence.SessionID, seqKey, stream, idemKey},
			fence.SessionID, fence.NodeID, fence.IncarnationID, fence.LeaseVersion,
			maxLen, streamData, approx, ttl.Milliseconds(), b.opts.PubSubPrefix+ch,
			idempotencyKey, b.epochString(), idempotencyKeyTTL.Milliseconds()).Result()
	} else {
		res, err = publishScript.Run(ctx, b.client, []string{seqKey, stream, idemKey},
			maxLen, streamData, approx, ttl.Milliseconds(), b.opts.PubSubPrefix+ch,
			idempotencyKey, b.epochString(), idempotencyKeyTTL.Milliseconds()).Result()
	}
	if err != nil {
		if isFencedScriptError(err) {
			return 0, false, fmt.Errorf("%w: session %s epoch %d", cluster.ErrSessionFenced, fence.SessionID, fence.LeaseVersion)
		}
		return 0, false, err
	}
	values, ok := res.([]interface{})
	if !ok || len(values) != 3 {
		return 0, false, fmt.Errorf("redis broker: unexpected publish script result %T %v", res, res)
	}
	dupFlag, ok := values[0].(int64)
	if !ok {
		return 0, false, fmt.Errorf("redis broker: unexpected dup flag type %T", values[0])
	}
	if dupFlag == 1 {
		// Windowed duplicate: nothing was published; the stored value carries
		// the first publication's stream id (its epoch was verified to match
		// the current one inside the script).
		stored, ok := values[2].(string)
		if !ok {
			return 0, false, fmt.Errorf("redis broker: unexpected idempotency value type %T", values[2])
		}
		_, firstOffset := parseIdempotencyStoredValue(stored)
		return firstOffset, true, nil
	}
	seq, ok := values[1].(int64)
	if !ok {
		return 0, false, fmt.Errorf("redis broker: unexpected seq type %T", values[1])
	}
	id, ok := values[2].(string)
	if !ok {
		return 0, false, fmt.Errorf("redis broker: unexpected stream id type %T", values[2])
	}

	offset := parseStreamOffset(id)
	msg.Offset = offset
	msg.Seq = uint64(seq)
	pub.Offset = offset
	pub.Seq = uint64(seq)
	pub.Time = msg.Time

	// The live envelope already went out from inside the script (P0-2): no
	// second round trip means no window for a concurrent publish to slip a
	// higher offset onto the wire first. The whole publish path is exactly
	// one round trip (S1M-02): first_retained tracking was removed and
	// History derives FirstRetained from the first entry of each batch.
	return offset, false, nil
}

// PublishTransient broadcasts via Pub/Sub only, without writing to the Redis
// Stream, so the publication never appears in History. The offset is always
// 0: no stream entry means there is no history offset to report.
func (b *redisBroker) PublishTransient(ch string, pub *stream.Publication) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := b.publishTransient(ctx, ch, pub, nil, "")
	return err
}

// PublishTransientFenced implements stream.FencedBroker. The lease check and
// PUBLISH are one atomic script; an expired or mismatched epoch never
// produces a live side effect.
func (b *redisBroker) PublishTransientFenced(ctx context.Context, ch string, pub *stream.Publication, fence stream.PublishFence) error {
	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := b.publishTransient(runCtx, ch, pub, &fence, "")
	return err
}

func (b *redisBroker) publishTransient(ctx context.Context, ch string, pub *stream.Publication, fence *stream.PublishFence, idempotencyKey string) (bool, error) {
	if err := topics.ValidateTopic(ch); err != nil {
		return false, err
	}

	msg := &redisMessage{
		Type:        messageTypePublication,
		Channel:     ch,
		Payload:     pub.Payload,
		Kind:        pub.Kind,
		ContentType: pub.ContentType,
		Id:          pub.Id,
		Metadata:    pub.Metadata,
		Time:        time.Now().UnixMilli(),
		Epoch:       b.epochString(),
		ClientInfo:  clientInfoFromPublication(pub.ClientInfo),
		ExcludeSelf: pub.ExcludeSelf,
	}
	pubSubData, err := serializeMessage(msg)
	if err != nil {
		return false, err
	}
	if fence != nil {
		if fence.SessionID == "" || fence.NodeID == "" || fence.IncarnationID == "" || fence.LeaseVersion == 0 {
			return false, fmt.Errorf("%w: incomplete transient publish fence", cluster.ErrSessionFenced)
		}
		// The idempotency key slot is always passed with a real (hashed) key
		// name (cluster slot safety); ARGV[7] = '' disables the check for the
		// unkeyed system path.
		idemKey := b.idempotencyRedisKey(ch, idempotencyKey, true)
		res, err := fencedTransientPublishScript.Run(ctx, b.client,
			[]string{b.opts.ClusterSessionLeasePrefix + fence.SessionID, idemKey},
			fence.SessionID, fence.NodeID, fence.IncarnationID, fence.LeaseVersion,
			b.opts.PubSubPrefix+ch, pubSubData,
			idempotencyKey, b.epochString(), idempotencyKeyTTL.Milliseconds()).Int()
		if isFencedScriptError(err) {
			return false, fmt.Errorf("%w: session %s epoch %d", cluster.ErrSessionFenced, fence.SessionID, fence.LeaseVersion)
		}
		if err != nil {
			return false, err
		}
		return res == 1, nil
	}
	if idempotencyKey != "" {
		res, err := transientIdempotencyScript.Run(ctx, b.client,
			[]string{b.idempotencyRedisKey(ch, idempotencyKey, true)},
			b.opts.PubSubPrefix+ch, pubSubData,
			b.epochString(), idempotencyKeyTTL.Milliseconds()).Int()
		if err != nil {
			return false, err
		}
		return res == 1, nil
	}
	return false, b.client.Publish(ctx, b.opts.PubSubPrefix+ch, pubSubData).Err()
}

func isFencedScriptError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "ML_SESSION_FENCED")
}

// SetOccupancyHandler registers the live occupancy handler; it must be called
// before Start. Occupancy events never reach the publication handler (B2).
func (b *redisBroker) SetOccupancyHandler(handler stream.OccupancyHandler) error {
	b.occHandler = handler
	return nil
}

// SetGapHandler registers the catch-up gap handler (C6); nil disables client
// notification while detection counters and warnings keep running.
func (b *redisBroker) SetGapHandler(handler stream.GapHandler) {
	b.gapHandlerMu.Lock()
	b.gapHandler = handler
	b.gapHandlerMu.Unlock()
}

// SetMetrics wires the shared Prometheus metrics object (D3). Nil is
// tolerated and disables counting, so an unwired broker never panics.
func (b *redisBroker) SetMetrics(metrics *metrics.Metrics) {
	b.metricsMu.Lock()
	defer b.metricsMu.Unlock()
	b.metrics = metrics
}

// getMetrics returns the wired metrics object, or nil when none was set.
func (b *redisBroker) getMetrics() *metrics.Metrics {
	b.metricsMu.RLock()
	defer b.metricsMu.RUnlock()
	return b.metrics
}

// PublishOccupancy broadcasts an occupancy event on the exact channel's
// pub/sub name. It never writes a Stream entry, so the event is never
// replayed by catch-up and never appears in History. The live envelope type
// is not "pub": the consumer routes it to the occupancy handler instead of
// the publication handler (B2 §5.2).
func (b *redisBroker) PublishOccupancy(ch string, evt occupancy.OccupancyEvent) error {
	if err := topics.ValidateTopic(ch); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	payload, err := serializeOccupancy(evt)
	if err != nil {
		return err
	}
	return b.client.Publish(ctx, b.opts.PubSubPrefix+ch, payload).Err()
}

// History returns a page of publications stored for ch with offset >=
// sinceOffset, plus gap metadata.
func (b *redisBroker) History(ch string, sinceOffset uint64, limit int) (*stream.HistoryPage, error) {
	return b.getHistory(ch, sinceOffset, limit)
}

var _ stream.Broker = (*redisBroker)(nil)

// Epoch returns the broker's epoch identifier. It is empty until Start has
// initialized it; consumers treat an empty epoch conservatively (full
// recovery).
func (b *redisBroker) Epoch() string {
	if v := b.epoch.Load(); v != nil {
		return v.(string)
	}
	return ""
}

// epochString returns the current epoch (empty before Start initializes it).
func (b *redisBroker) epochString() string {
	if v := b.epoch.Load(); v != nil {
		return v.(string)
	}
	return ""
}

// Ping verifies connectivity to the backing Redis instance. It is exposed
// for the node's health endpoint, which probes Redis in cluster mode.
func (b *redisBroker) Ping(ctx context.Context) error {
	return b.client.Ping(ctx).Err()
}
