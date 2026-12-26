package redisbroker

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/redistest"
	"github.com/deeplooplabs/messageloop/internal/stream"
)

// liveBusShardingTestDB is this suite's logical DB (S1M-16). DB numbering
// convention: each Redis-backed suite flushes a dedicated DB — 5/6 (S1M-13
// offsets/resume), 8-15 (09-11 suites + benchmarks) are taken; this suite
// claims the free 0-7 segment at 4. Pub/sub delivery itself is
// instance-global (DB-independent), so every channel below carries the
// suite-unique "l16." prefix to stay isolated from parallel suites.
const liveBusShardingTestDB = 4

// requireLiveBusRedis returns a Redis config pinned to this suite's DB,
// skipping (or failing under MESSAGELOOP_TEST_REDIS_REQUIRED) when Redis is
// unreachable, with a per-test FlushDB.
func requireLiveBusRedis(t *testing.T) config.RedisConfig {
	t.Helper()

	redisCfg := config.RedisConfig{
		Addr:     firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_ADDR"), "127.0.0.1:6379"),
		Password: firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_PASSWORD"), os.Getenv("REDIS_PASSWORD")),
		DB:       liveBusShardingTestDB,
	}

	client := redis.NewClient(&redis.Options{
		Addr:        redisCfg.Addr,
		Password:    redisCfg.Password,
		DB:          redisCfg.DB,
		DialTimeout: 200 * time.Millisecond,
		MaxRetries:  -1,
	})
	t.Cleanup(func() {
		_ = client.Close()
	})

	pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		redistest.SkipOrFatal(t, "live bus sharding integration tests", err)
	}
	require.NoError(t, client.FlushDB(context.Background()).Err())
	t.Cleanup(func() {
		_ = client.FlushDB(context.Background()).Err()
	})

	return redisCfg
}

// newTestRedisBrokerWithConns returns a no-Redis test broker with k live
// connections (newTestRedisBroker is the K=1 legacy-equivalent path).
func newTestRedisBrokerWithConns(k int) *redisBroker {
	b := newTestRedisBroker()
	b.opts.LiveConnections = k
	b.initLiveConns()
	return b
}

// newShardedBroker builds a Redis-backed broker with k live connections:
// New derives the table from the config default, so the test re-assigns the
// construction-time K and rebuilds the (not yet started) connection table.
func newShardedBroker(cfg config.RedisConfig, k int) *redisBroker {
	b := New(cfg).(*redisBroker)
	b.opts.LiveConnections = k
	b.initLiveConns()
	return b
}

// fullName returns the full Redis pub/sub name (prefix included) for ch —
// the name the sharding hash routes on.
func fullName(b *redisBroker, ch string) string {
	return b.opts.PubSubPrefix + ch
}

// channelsForConns returns one channel routed to conn 0 and one routed to
// conn 1 (the fnv1a hash is fixed, so the picks are deterministic).
func channelsForConns(b *redisBroker, base string) (ch0, ch1 string) {
	for i := 0; ; i++ {
		ch := fmt.Sprintf("%s.%d", base, i)
		switch b.liveConnIndex(fullName(b, ch)) {
		case 0:
			if ch0 == "" {
				ch0 = ch
			}
		case 1:
			if ch1 == "" {
				ch1 = ch
			}
		}
		if ch0 != "" && ch1 != "" {
			return ch0, ch1
		}
	}
}

// crossConnExactPatternPair returns an exact channel and a pattern matching
// it that live on DIFFERENT connections — the cross-connection duplicate
// delivery shape (exact + pattern each delivered once by Redis, deduped by
// deliverOnce).
func crossConnExactPatternPair(b *redisBroker, base string) (exact, pattern string) {
	pattern = base + ".*"
	for i := 0; ; i++ {
		exact = fmt.Sprintf("%s.%d", base, i)
		if b.liveConnIndex(fullName(b, exact)) != b.liveConnIndex(fullName(b, pattern)) {
			return exact, pattern
		}
	}
}

// --- unit: channel → connection sharding ---

// TestLiveConnIndex_StableSharding pins the S1M-16 routing contract: the
// fnv1a % K mapping is a pure function of the name, so a channel (or
// pattern) always lands on the same connection across reconnects; the
// spread covers every connection; and K=1 degenerates to the pre-S1M-16
// single-connection behavior (everything on conn 0).
func TestLiveConnIndex_StableSharding(t *testing.T) {
	b := newTestRedisBrokerWithConns(4)
	require.Len(t, b.liveConns, 4)

	name := fullName(b, "im.room.1")
	first := b.liveConnIndex(name)
	require.GreaterOrEqual(t, first, 0)
	require.Less(t, first, 4)
	for i := 0; i < 50; i++ {
		require.Equal(t, first, b.liveConnIndex(name), "the mapping must be stable across calls/reconnects")
	}

	seen := make(map[int]struct{})
	for i := 0; i < 64; i++ {
		seen[b.liveConnIndex(fullName(b, fmt.Sprintf("l16.spread.%d", i)))] = struct{}{}
	}
	require.Len(t, seen, 4, "64 names over K=4 must touch every connection")

	// Exact channels and patterns are routed by their own hashes: both are
	// valid connection indexes, independent of each other.
	pat := fullName(b, "im.room.*")
	require.GreaterOrEqual(t, b.liveConnIndex(pat), 0)
	require.Less(t, b.liveConnIndex(pat), 4)

	// K=1 degenerates to the old single-connection model.
	b1 := newTestRedisBroker()
	require.Len(t, b1.liveConns, 1)
	require.Equal(t, 0, b1.liveConnIndex(fullName(b1, "anything")))
	require.Equal(t, 0, b1.liveConnIndex(fullName(b1, "x.*")))
}

// TestLiveDesiredSharding_SplitsInterestByConn pins the interest sharding:
// each compiled name (exact, pattern, and the AlsoExact of a trailing-**
// key) is routed to exactly one connection by its own hash; the per-conn
// views are disjoint and their union is the full desired set.
func TestLiveDesiredSharding_SplitsInterestByConn(t *testing.T) {
	b := newTestRedisBrokerWithConns(4)
	require.NoError(t, b.Subscribe("a.b"))
	require.NoError(t, b.Subscribe("x.y"))
	require.NoError(t, b.Subscribe("p.q.*"))
	require.NoError(t, b.Subscribe("im.**")) // → exact "im" + pattern "im.*"

	b.subMu.RLock()
	full := b.liveDesiredLocked()
	b.subMu.RUnlock()
	require.Len(t, full, 5, "3 exact + 2 pattern names (im.** splits into im + im.*)")

	covered := make(map[string]struct{})
	for _, c := range b.liveConns {
		b.subMu.RLock()
		view := b.liveDesiredForConnLocked(c.idx)
		b.subMu.RUnlock()
		for name := range view {
			require.Equal(t, c.idx, b.liveConnIndex(name),
				"name %q must sit on its owning connection", name)
			require.NotContains(t, covered, name,
				"per-connection views must be disjoint (a name lives on exactly one connection)")
			covered[name] = struct{}{}
		}
	}
	require.Len(t, covered, len(full), "the union of the views must be the full desired set")
}

// TestEnqueueLiveOps_RoutedToOwningConnOnly pins the liveOps sharding: a
// subscription change only ever reaches the queue of the connection owning
// its name; the other connections' queues stay empty. A full owning queue
// drops that connection's changes (counted once, globally) without touching
// the other queues.
func TestEnqueueLiveOps_RoutedToOwningConnOnly(t *testing.T) {
	b := newTestRedisBrokerWithConns(4)

	ops := []liveOp{
		{add: true, channel: fullName(b, "l16.a")},
		{add: true, pattern: true, channel: fullName(b, "l16.b.*")},
		{add: false, channel: fullName(b, "l16.c")},
	}
	b.enqueueLiveOps(ops)

	queued := 0
	for _, c := range b.liveConns {
		ownsAny := false
		for _, op := range ops {
			if b.liveConnIndex(op.channel) == c.idx {
				ownsAny = true
			}
		}
		drained := make([]liveOp, 0, 4)
	drain:
		for {
			select {
			case op := <-c.liveOps:
				drained = append(drained, op)
			default:
				break drain
			}
		}
		if !ownsAny {
			require.Empty(t, drained, "a connection not owning any change must see none of them")
		}
		for _, op := range drained {
			require.Equal(t, c.idx, b.liveConnIndex(op.channel),
				"every queued change must sit on its owning connection")
			queued++
		}
	}
	require.Equal(t, len(ops), queued, "every change must be queued exactly once, on its owner")

	// Fill the owner's queue: further changes for that connection drop and
	// count, other connections stay unaffected.
	var owner *liveConn
	for _, c := range b.liveConns {
		if b.liveConnIndex(fullName(b, "l16.full")) == c.idx {
			owner = c
		}
	}
	require.NotNil(t, owner)
	for i := 0; i < liveOpsBufferSize; i++ {
		b.enqueueLiveOps([]liveOp{{add: true, channel: fullName(b, "l16.full")}})
	}
	require.EqualValues(t, 0, b.liveOpsDropped.Load())
	b.enqueueLiveOps([]liveOp{{add: true, channel: fullName(b, "l16.full")}})
	require.EqualValues(t, 1, b.liveOpsDropped.Load(), "the overflowing owning queue must drop and count")

	// A different connection's queue still accepts its own changes.
	other := b.liveConns[(owner.idx+1)%len(b.liveConns)]
	var otherCh string
	for i := 0; ; i++ {
		cand := fmt.Sprintf("l16.other.%d", i)
		if b.liveConnIndex(fullName(b, cand)) == other.idx {
			otherCh = cand
			break
		}
	}
	b.enqueueLiveOps([]liveOp{{add: true, channel: fullName(b, otherCh)}})
	require.EqualValues(t, 1, b.liveOpsDropped.Load(), "another connection's queue must be unaffected")
	require.Len(t, other.liveOps, 1)
}

// TestReady_ClosesAfterAllConnAcks pins the broker-wide Ready semantics
// (S1M-16): readyCh stays closed-pending until EVERY connection has
// confirmed its control-channel subscription exactly once; a repeated ack
// from one connection never recounts.
func TestReady_ClosesAfterAllConnAcks(t *testing.T) {
	b := newTestRedisBrokerWithConns(2)

	select {
	case <-b.Ready():
		t.Fatal("Ready must not close before any ack")
	default:
	}

	b.readyAck(b.liveConns[0])
	select {
	case <-b.Ready():
		t.Fatal("Ready must stay open while a connection has not acked")
	default:
	}

	b.readyAck(b.liveConns[0]) // reconnect re-ack: counted once only
	select {
	case <-b.Ready():
		t.Fatal("a repeated ack from one connection must not close Ready")
	default:
	}

	b.readyAck(b.liveConns[1])
	select {
	case <-b.Ready():
	case <-time.After(time.Second):
		t.Fatal("Ready must close once every connection acked")
	}
}

// --- unit: client-output-buffer-limit precheck parsing ---

// TestParsePubsubOutputBufferLimit covers the CONFIG GET reply shapes of the
// startup precheck: the classic slave naming, the Redis 7 replica naming, a
// zero pubsub class (the warn case), and the malformed/absent shapes (skip).
func TestParsePubsubOutputBufferLimit(t *testing.T) {
	cases := []struct {
		raw     string
		hard    int64
		soft    int64
		seconds int
		ok      bool
	}{
		{raw: "normal 0 0 0 slave 268435456 67108864 60 pubsub 33554432 8388608 60", hard: 33554432, soft: 8388608, seconds: 60, ok: true},
		{raw: "normal 0 0 0 replica 268435456 67108864 60 pubsub 268435456 67108864 60", hard: 268435456, soft: 67108864, seconds: 60, ok: true},
		{raw: "pubsub 0 0 0", hard: 0, soft: 0, seconds: 0, ok: true},
		{raw: "normal 0 0 0", ok: false},
		{raw: "", ok: false},
		{raw: "pubsub 1 2", ok: false},
		{raw: "pubsub x y z", ok: false},
	}
	for _, tc := range cases {
		hard, soft, seconds, ok := parsePubsubOutputBufferLimit(tc.raw)
		require.Equal(t, tc.ok, ok, "raw %q", tc.raw)
		if tc.ok {
			require.Equal(t, tc.hard, hard, "raw %q", tc.raw)
			require.Equal(t, tc.soft, soft, "raw %q", tc.raw)
			require.Equal(t, tc.seconds, seconds, "raw %q", tc.raw)
		}
	}
}

// fakeConfigLimitHook intercepts CONFIG GET replies so the precheck paths
// (healthy / zero limit / CONFIG disabled) run against a real broker client
// without touching the shared instance's actual settings.
type fakeConfigLimitHook struct {
	raw string
	err error
}

func (h fakeConfigLimitHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h fakeConfigLimitHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "config" {
			if h.err != nil {
				return h.err
			}
			if c, ok := cmd.(*redis.MapStringStringCmd); ok {
				c.SetVal(map[string]string{"client-output-buffer-limit": h.raw})
				return nil
			}
		}
		return next(ctx, cmd)
	}
}

func (h fakeConfigLimitHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// TestCheckClientOutputBufferLimit_Paths pins the precheck decisions: a
// configured pubsub limit logs without warnings, a zero limit warns with the
// recommended value, and a disabled CONFIG command (managed Redis) skips the
// check without failing.
func TestCheckClientOutputBufferLimit_Paths(t *testing.T) {
	newPrecheckBroker := func(t *testing.T) *redisBroker {
		t.Helper()
		redisCfg := requireLiveBusRedis(t)
		b := New(redisCfg).(*redisBroker)
		t.Cleanup(func() { _ = b.client.Close() })
		return b
	}

	t.Run("configured_limit_no_warning", func(t *testing.T) {
		logs := captureSlog(t)
		b := newPrecheckBroker(t)
		b.client.AddHook(fakeConfigLimitHook{raw: "normal 0 0 0 replica 268435456 67108864 60 pubsub 33554432 8388608 60"})
		b.checkClientOutputBufferLimit(context.Background())
		require.Equal(t, 0, logs.count(slog.LevelWarn, "client-output-buffer-limit pubsub is 0"))
	})

	t.Run("zero_limit_warns_recommended_value", func(t *testing.T) {
		logs := captureSlog(t)
		b := newPrecheckBroker(t)
		b.client.AddHook(fakeConfigLimitHook{raw: "normal 0 0 0 replica 268435456 67108864 60 pubsub 0 0 0"})
		b.checkClientOutputBufferLimit(context.Background())
		require.Equal(t, 1, logs.count(slog.LevelWarn, "client-output-buffer-limit pubsub is 0"),
			"a zero pubsub limit must warn (the blocking consumer relies on it for backpressure)")
	})

	t.Run("config_disabled_skips", func(t *testing.T) {
		logs := captureSlog(t)
		b := newPrecheckBroker(t)
		b.client.AddHook(fakeConfigLimitHook{err: fmt.Errorf("ERR unknown command 'CONFIG'")})
		b.checkClientOutputBufferLimit(context.Background())
		require.Equal(t, 0, logs.count(slog.LevelWarn, "client-output-buffer-limit"),
			"a disabled CONFIG command must skip the precheck without warning")
	})
}

// --- integration: K-connection end to end ---

// TestLiveBusSharding_KConnectionsEndToEnd verifies the K=4 live bus against
// real Redis: channels on different connections each receive their
// publications exactly once, in per-channel offset order, and the union of
// the per-connection subscription mirrors is exactly the compiled interest.
func TestLiveBusSharding_KConnectionsEndToEnd(t *testing.T) {
	redisCfg := requireLiveBusRedis(t)
	brokerA := newShardedBroker(redisCfg, 4)
	brokerB := New(redisCfg).(*redisBroker)
	t.Cleanup(func() { _ = brokerB.client.Close() })

	type frame struct {
		ch     string
		offset uint64
	}
	var mu sync.Mutex
	var got []frame

	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan error, 1)
	go func() {
		started <- brokerA.Start(ctx, func(ch string, pub *stream.Publication) error {
			mu.Lock()
			got = append(got, frame{ch: ch, offset: pub.Offset})
			mu.Unlock()
			return nil
		})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-started:
		case <-time.After(3 * time.Second):
		}
	})

	// Four channels spread over at least two different connections.
	var chans []string
	for i := 0; i < 256 && (len(chans) < 4 || distinctConns(brokerA, chans) < 2); i++ {
		chans = append(chans, fmt.Sprintf("l16.e2e.%d", i))
	}
	require.Len(t, chans, 4)
	require.GreaterOrEqual(t, distinctConns(brokerA, chans), 2, "the four channels must span multiple connections")

	for _, ch := range chans {
		require.NoError(t, brokerA.Subscribe(ch))
	}
	want := make([]string, 0, len(chans))
	for _, ch := range chans {
		want = append(want, fullName(brokerA, ch))
	}
	sort.Strings(want)
	waitLiveActive(t, brokerA, want)

	const perCh = 5
	for round := 0; round < perCh; round++ {
		for _, ch := range chans {
			_, err := brokerB.Publish(ch, &stream.Publication{Payload: []byte("m"), Kind: stream.PayloadKindBinary})
			require.NoError(t, err)
		}
	}

	total := perCh * len(chans)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == total
	}, 10*time.Second, 25*time.Millisecond, "every publication must arrive exactly once")

	mu.Lock()
	defer mu.Unlock()
	perChOffsets := make(map[string][]uint64)
	for _, f := range got {
		perChOffsets[f.ch] = append(perChOffsets[f.ch], f.offset)
	}
	for _, ch := range chans {
		offs := perChOffsets[ch]
		require.Len(t, offs, perCh, "channel %s must receive exactly %d publications", ch, perCh)
		for i := 1; i < len(offs); i++ {
			require.Less(t, offs[i-1], offs[i],
				"same-channel delivery must follow offset order (one channel, one connection, one worker)")
		}
	}
}

func distinctConns(b *redisBroker, chans []string) int {
	seen := make(map[int]struct{})
	for _, ch := range chans {
		seen[b.liveConnIndex(fullName(b, ch))] = struct{}{}
	}
	return len(seen)
}

// TestLiveBusSharding_CrossConnDuplicateDeduped pins the cross-connection
// duplicate contract (S1M-16 §2): an exact subscription and a matching
// pattern on two different connections each receive the publication from
// Redis, and deliverOnce's broker-global dedupe collapses them so the client
// handler sees exactly one delivery per publication.
func TestLiveBusSharding_CrossConnDuplicateDeduped(t *testing.T) {
	redisCfg := requireLiveBusRedis(t)
	brokerA := newShardedBroker(redisCfg, 4)
	brokerB := New(redisCfg).(*redisBroker)
	t.Cleanup(func() { _ = brokerB.client.Close() })

	var mu sync.Mutex
	delivered := 0
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan error, 1)
	go func() {
		started <- brokerA.Start(ctx, func(string, *stream.Publication) error {
			mu.Lock()
			delivered++
			mu.Unlock()
			return nil
		})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-started:
		case <-time.After(3 * time.Second):
		}
	})

	exact, pattern := crossConnExactPatternPair(brokerA, "l16.dup")
	require.NotEqual(t, brokerA.liveConnIndex(fullName(brokerA, exact)),
		brokerA.liveConnIndex(fullName(brokerA, pattern)),
		"the pair must sit on different connections")
	require.NoError(t, brokerA.Subscribe(exact))
	require.NoError(t, brokerA.Subscribe(pattern))
	wantNames := []string{fullName(brokerA, exact), fullName(brokerA, pattern)}
	sort.Strings(wantNames)
	waitLiveActive(t, brokerA, wantNames)

	const pubs = 3
	for i := 0; i < pubs; i++ {
		_, err := brokerB.Publish(exact, &stream.Publication{Payload: []byte("d"), Kind: stream.PayloadKindBinary})
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return delivered == pubs
	}, 5*time.Second, 25*time.Millisecond, "each publication must be delivered exactly once despite two matching connections")

	// Settle, then pin that no duplicate slipped in after the wait window.
	time.Sleep(500 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, pubs, delivered, "the pattern connection's copy must be deduped by deliverOnce")
}

// TestLiveBusSharding_SingleConnRebuildOnlyItsSubset pins the per-connection
// reconnect semantics (S1M-16 §3): killing ONE connection rebuilds only its
// own subscription subset while the other connections' channels keep
// delivering with zero interruption, and the rebuilt connection resumes
// exactly-once delivery on its own channels (catch-up deduped by
// deliverOnce).
func TestLiveBusSharding_SingleConnRebuildOnlyItsSubset(t *testing.T) {
	redisCfg := requireLiveBusRedis(t)
	brokerA := newShardedBroker(redisCfg, 2)
	brokerB := New(redisCfg).(*redisBroker)
	t.Cleanup(func() { _ = brokerB.client.Close() })

	var mu sync.Mutex
	got := make(map[string]int)
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan error, 1)
	go func() {
		started <- brokerA.Start(ctx, func(ch string, _ *stream.Publication) error {
			mu.Lock()
			got[ch]++
			mu.Unlock()
			return nil
		})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-started:
		case <-time.After(3 * time.Second):
		}
	})

	ch0, ch1 := channelsForConns(brokerA, "l16.islands")
	require.NoError(t, brokerA.Subscribe(ch0))
	require.NoError(t, brokerA.Subscribe(ch1))
	islandWant := []string{fullName(brokerA, ch0), fullName(brokerA, ch1)}
	sort.Strings(islandWant)
	waitLiveActive(t, brokerA, islandWant)
	require.Equal(t, 0, brokerA.liveConnIndex(fullName(brokerA, ch0)))
	require.Equal(t, 1, brokerA.liveConnIndex(fullName(brokerA, ch1)))

	// Kill ONLY conn 0 and wait for its teardown; conn 1 must not notice.
	dead := brokerA.liveConns[0]
	brokerA.pubsubMu.Lock()
	require.NotNil(t, dead.pubsub)
	_ = dead.pubsub.Close()
	brokerA.pubsubMu.Unlock()

	require.Eventually(t, func() bool {
		brokerA.pubsubMu.Lock()
		defer brokerA.pubsubMu.Unlock()
		return dead.pubsub == nil
	}, 5*time.Second, 25*time.Millisecond, "conn 0 must tear down")

	// While conn 0 is rebuilding, conn 1's channel must deliver without
	// interruption.
	_, err := brokerB.Publish(ch1, &stream.Publication{Payload: []byte("during"), Kind: stream.PayloadKindBinary})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return got[ch1] == 1
	}, 5*time.Second, 25*time.Millisecond, "conn 1 must keep delivering while conn 0 is down")

	// Conn 0 rebuilds: its subscription mirror is restored...
	require.Eventually(t, func() bool {
		for _, name := range liveActiveNames(brokerA) {
			if name == fullName(brokerA, ch0) {
				return true
			}
		}
		return false
	}, 10*time.Second, 50*time.Millisecond, "the rebuilt connection must re-subscribe its own shard")

	// ...and its channel resumes exactly-once delivery (no catch-up duplicate).
	_, err = brokerB.Publish(ch0, &stream.Publication{Payload: []byte("after"), Kind: stream.PayloadKindBinary})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return got[ch0] == 1
	}, 5*time.Second, 25*time.Millisecond, "the rebuilt connection must deliver its channel again")

	// No duplicates anywhere: ch0 exactly once, ch1 exactly once.
	time.Sleep(500 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, 1, got[ch0])
	require.Equal(t, 1, got[ch1])
}

// --- configuration surface ---

// TestOptions_LiveBusDefaults pins the configuration injection (S1M-16 §4):
// pool_size defaults to 32, live_connections defaults to 4, both are
// overridable, the 1-64 bound is honored, and an out-of-range value falls
// back to the default instead of building a broken connection table.
func TestOptions_LiveBusDefaults(t *testing.T) {
	opts := NewOptions(config.RedisConfig{})
	require.Equal(t, 32, opts.PoolSize, "pool_size default must be 32 (design §3.4)")
	require.Equal(t, 4, opts.LiveConnections, "live_connections default must be 4")

	opts = NewOptions(config.RedisConfig{PoolSize: 48, LiveConnections: 9})
	require.Equal(t, 48, opts.PoolSize)
	require.Equal(t, 9, opts.LiveConnections)

	opts = NewOptions(config.RedisConfig{LiveConnections: 64})
	require.Equal(t, 64, opts.LiveConnections, "the upper bound must be accepted")

	opts = NewOptions(config.RedisConfig{LiveConnections: 100})
	require.Equal(t, 4, opts.LiveConnections, "out-of-range values must not build a broken table")
}
