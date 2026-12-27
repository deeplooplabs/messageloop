package redisbroker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/cluster"
	"github.com/deeplooplabs/messageloop/internal/stream"
)

// TestRedisBroker_Idempotency_DedupAndFirstOffset pins the PRR-13 window
// semantics of the Redis publish script: the same (channel, key) publishes
// once (one history entry, one live broadcast), the duplicate reports the
// FIRST publication's offset, different keys publish independently, and the
// raw client key never appears in a Redis key name (sha256 only).
func TestRedisBroker_Idempotency_DedupAndFirstOffset(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)

	ctx, cancel := context.WithCancel(context.Background())
	broker := New(redisCfg).(*redisBroker)
	started := make(chan error, 1)
	go func() { started <- broker.Start(ctx, func(string, *stream.Publication) error { return nil }) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-started:
		case <-time.After(3 * time.Second):
		}
		_ = broker.client.Close()
	})
	waitForEpoch(t, broker)

	ch := "dev:idem-" + uuid.NewString()

	offset1, dup, err := broker.PublishIdempotent(ctx, ch, &stream.Publication{Payload: []byte("first"), Kind: stream.PayloadKindText}, "retry-key-1", nil)
	require.NoError(t, err)
	require.False(t, dup)
	require.NotZero(t, offset1)

	// Same key inside the window: no new history entry, first offset back.
	offset2, dup, err := broker.PublishIdempotent(ctx, ch, &stream.Publication{Payload: []byte("retry"), Kind: stream.PayloadKindText}, "retry-key-1", nil)
	require.NoError(t, err)
	require.True(t, dup, "the second publish with the same key must be reported as a duplicate")
	require.Equal(t, offset1, offset2, "the duplicate must carry the first publication's offset")

	page, err := broker.History(ch, 0, 0)
	require.NoError(t, err)
	require.Len(t, page.Pubs(), 1, "the duplicate must not enter history")

	// A different key publishes independently.
	offset3, dup, err := broker.PublishIdempotent(ctx, ch, &stream.Publication{Payload: []byte("other"), Kind: stream.PayloadKindText}, "retry-key-2", nil)
	require.NoError(t, err)
	require.False(t, dup)
	require.NotEqual(t, offset1, offset3)
	page, err = broker.History(ch, 0, 0)
	require.NoError(t, err)
	require.Len(t, page.Pubs(), 2)

	// The window key stores sha256(key), never the raw key, under the
	// ml:idem: namespace with the p (persistent) kind segment.
	sum := sha256.Sum256([]byte("retry-key-1"))
	wantKey := broker.opts.IdempotencyKeyPrefix + "p:" + ch + ":" + hex.EncodeToString(sum[:])
	stored, err := broker.client.Get(ctx, wantKey).Result()
	require.NoError(t, err, "the window entry key must be ml:idem:p:<channel>:<sha256(key)>")

	admin := redis.NewClient(&redis.Options{Addr: redisCfg.Addr, Password: redisCfg.Password, DB: redisCfg.DB})
	t.Cleanup(func() { _ = admin.Close() })
	keys, err := scanKeys(ctx, admin, broker.opts.IdempotencyKeyPrefix+"*")
	require.NoError(t, err)
	require.NotEmpty(t, keys)
	for _, k := range keys {
		require.NotContains(t, k, "retry-key-1", "the raw idempotency key must never be stored")
		require.Regexp(t, `:p:`+ch+`:[0-9a-f]{64}$`, k, "window keys carry the kind, channel, and sha256 hex")
	}
	// The stored value is `<epoch>:<streamID>`; the offset it parses to must
	// be the first publication's.
	epoch, id := splitStoredValue(stored)
	require.Equal(t, broker.Epoch(), epoch)
	require.Equal(t, offset1, parseStreamOffset(id))

	// Regression guard (the script's disable flag must bind to the RAW key,
	// never to the derived key name): publishes WITHOUT an idempotency key
	// must never claim a window slot — repeated unkeyed publishes all go
	// through.
	chPlain := ch + "-plain"
	for i := 0; i < 3; i++ {
		_, err := broker.Publish(chPlain, &stream.Publication{Payload: []byte("plain"), Kind: stream.PayloadKindText})
		require.NoError(t, err)
	}
	pagePlain, err := broker.History(chPlain, 0, 0)
	require.NoError(t, err)
	require.Len(t, pagePlain.Pubs(), 3, "unkeyed publishes must never be deduplicated against each other")
}

// splitStoredValue splits a window entry value `epoch:streamID` at the first
// colon (the broker epoch is a UUID and never contains one).
func splitStoredValue(v string) (string, string) {
	for i := 0; i < len(v); i++ {
		if v[i] == ':' {
			return v[:i], v[i+1:]
		}
	}
	return v, ""
}

// TestRedisBroker_Idempotency_WindowExpiryShortenedTTL expresses "窗口过期后
// 重新可发布" with a shortened window: inside the window the key dedups,
// after the (shortened) TTL the same key publishes fresh.
func TestRedisBroker_Idempotency_WindowExpiryShortenedTTL(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)

	ctx, cancel := context.WithCancel(context.Background())
	broker := New(redisCfg).(*redisBroker)
	started := make(chan error, 1)
	go func() { started <- broker.Start(ctx, func(string, *stream.Publication) error { return nil }) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-started:
		case <-time.After(3 * time.Second):
		}
		_ = broker.client.Close()
	})
	waitForEpoch(t, broker)

	origTTL := idempotencyKeyTTL
	idempotencyKeyTTL = 400 * time.Millisecond
	t.Cleanup(func() { idempotencyKeyTTL = origTTL })

	ch := "dev:idem-expiry-" + uuid.NewString()
	key := "expiry-key"

	offset1, dup, err := broker.PublishIdempotent(ctx, ch, &stream.Publication{Payload: []byte("a"), Kind: stream.PayloadKindText}, key, nil)
	require.NoError(t, err)
	require.False(t, dup)

	_, dup, err = broker.PublishIdempotent(ctx, ch, &stream.Publication{Payload: []byte("b"), Kind: stream.PayloadKindText}, key, nil)
	require.NoError(t, err)
	require.True(t, dup, "inside the window the key must still dedup")

	time.Sleep(500 * time.Millisecond)
	offset3, dup, err := broker.PublishIdempotent(ctx, ch, &stream.Publication{Payload: []byte("c"), Kind: stream.PayloadKindText}, key, nil)
	require.NoError(t, err)
	require.False(t, dup, "after the window expired the key must publish again")
	require.NotEqual(t, offset1, offset3)
}

// TestRedisBroker_Idempotency_SurvivesBrokerRestartWithinWindow verifies the
// "Redis 重启后窗口内仍去重（TTL 未过）" clause: a fresh broker instance (new
// process) against the same Redis shares the persisted epoch, so the window
// entry from the previous instance still dedups. A wiped Redis (fresh epoch)
// makes the same key publish fresh instead — the epoch gate of §3.2.
func TestRedisBroker_Idempotency_SurvivesBrokerRestartWithinWindow(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)

	ch := "dev:idem-restart-" + uuid.NewString()
	key := "restart-key"

	ctxA, cancelA := context.WithCancel(context.Background())
	brokerA := New(redisCfg).(*redisBroker)
	startedA := make(chan error, 1)
	go func() { startedA <- brokerA.Start(ctxA, func(string, *stream.Publication) error { return nil }) }()
	waitForEpoch(t, brokerA)

	offsetA, dup, err := brokerA.PublishIdempotent(context.Background(), ch, &stream.Publication{Payload: []byte("a"), Kind: stream.PayloadKindText}, key, nil)
	require.NoError(t, err)
	require.False(t, dup)

	// "Restart": stop A, start a fresh broker B against the same Redis data.
	cancelA()
	select {
	case <-startedA:
	case <-time.After(3 * time.Second):
		t.Fatal("broker A did not stop")
	}
	_ = brokerA.client.Close()

	ctxB, cancelB := context.WithCancel(context.Background())
	defer cancelB()
	brokerB := New(redisCfg).(*redisBroker)
	startedB := make(chan error, 1)
	go func() { startedB <- brokerB.Start(ctxB, func(string, *stream.Publication) error { return nil }) }()
	t.Cleanup(func() {
		cancelB()
		select {
		case <-startedB:
		case <-time.After(3 * time.Second):
		}
		_ = brokerB.client.Close()
	})
	waitForEpoch(t, brokerB)
	require.Equal(t, brokerA.Epoch(), brokerB.Epoch(), "the epoch persists across the restart")

	offsetB, dup, err := brokerB.PublishIdempotent(context.Background(), ch, &stream.Publication{Payload: []byte("b"), Kind: stream.PayloadKindText}, key, nil)
	require.NoError(t, err)
	require.True(t, dup, "the window entry must survive the broker restart (TTL not expired)")
	require.Equal(t, offsetA, offsetB)

	// Wiping Redis resets the epoch: a broker started after the wipe derives
	// a fresh epoch and the same key publishes fresh (a stale generation's
	// window entry must never be reused — §3.2's epoch gate).
	require.NoError(t, brokerB.client.FlushDB(context.Background()).Err())
	ctxC, cancelC := context.WithCancel(context.Background())
	defer cancelC()
	brokerC := New(redisCfg).(*redisBroker)
	startedC := make(chan error, 1)
	go func() { startedC <- brokerC.Start(ctxC, func(string, *stream.Publication) error { return nil }) }()
	t.Cleanup(func() {
		cancelC()
		select {
		case <-startedC:
		case <-time.After(3 * time.Second):
		}
		_ = brokerC.client.Close()
	})
	waitForEpoch(t, brokerC)
	require.NotEqual(t, brokerA.Epoch(), brokerC.Epoch(), "a wiped Redis derives a fresh epoch")
	offsetC, dup, err := brokerC.PublishIdempotent(context.Background(), ch, &stream.Publication{Payload: []byte("c"), Kind: stream.PayloadKindText}, key, nil)
	require.NoError(t, err)
	require.False(t, dup, "an entry from a different epoch must not be reused")
	require.NotEqual(t, offsetA, offsetC)
}

// TestRedisBroker_TransientIdempotency pins the transient side of PRR-13: the
// same (channel, key) transient publishes once, the duplicate is suppressed,
// transient entries never enter history, and a persistent publication with
// the same key keeps its own window (kind separation).
func TestRedisBroker_TransientIdempotency(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)

	ctx, cancel := context.WithCancel(context.Background())
	broker := New(redisCfg).(*redisBroker)
	started := make(chan error, 1)
	go func() { started <- broker.Start(ctx, func(string, *stream.Publication) error { return nil }) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-started:
		case <-time.After(3 * time.Second):
		}
		_ = broker.client.Close()
	})
	waitForEpoch(t, broker)

	ch := "dev:idem-transient-" + uuid.NewString()

	dup, err := broker.PublishTransientIdempotent(ctx, ch, &stream.Publication{Payload: []byte("evt-1"), Kind: stream.PayloadKindText}, "evt-key", nil)
	require.NoError(t, err)
	require.False(t, dup)

	dup, err = broker.PublishTransientIdempotent(ctx, ch, &stream.Publication{Payload: []byte("evt-1-again"), Kind: stream.PayloadKindText}, "evt-key", nil)
	require.NoError(t, err)
	require.True(t, dup, "the duplicate transient must be suppressed")

	page, err := broker.History(ch, 0, 0)
	require.NoError(t, err)
	require.Empty(t, page.Pubs(), "transient publications never enter history")

	// The same key on the persistent side has its own window.
	offset, dup, err := broker.PublishIdempotent(ctx, ch, &stream.Publication{Payload: []byte("persisted"), Kind: stream.PayloadKindText}, "evt-key", nil)
	require.NoError(t, err)
	require.False(t, dup, "the transient window entry must not suppress a persistent publish")
	require.NotZero(t, offset)
}

// TestRedisBroker_Idempotency_FencedPublish pins the fenced counterpart: the
// idempotency check runs inside the fenced script after the lease check, so
// a valid lease dedups within the window and a fenced-out session is rejected
// before any window claim.
func TestRedisBroker_Idempotency_FencedPublish(t *testing.T) {
	cfg := requireCommandBusRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	directory := NewSessionDirectory(cfg)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })

	sessionID := "sess-idem-fenced-" + uuid.NewString()
	lease := &cluster.ClusterSessionLease{
		SessionID:     sessionID,
		NodeID:        "node-a",
		IncarnationID: "inc-a",
		LeaseVersion:  11,
	}
	ok, err := directory.CompareAndSwapSessionLease(ctx, nil, lease, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)

	fence := stream.PublishFence{
		SessionID:     sessionID,
		NodeID:        "node-a",
		IncarnationID: "inc-a",
		LeaseVersion:  lease.LeaseVersion,
	}
	broker := New(cfg).(*redisBroker)
	t.Cleanup(func() { _ = broker.client.Close() })

	ch := "dev:fenced-idem-" + uuid.NewString()
	offset1, dup, err := broker.PublishIdempotent(ctx, ch, &stream.Publication{Payload: []byte("first"), Kind: stream.PayloadKindText}, "fenced-key", &fence)
	require.NoError(t, err)
	require.False(t, dup)
	require.NotZero(t, offset1)

	offset2, dup, err := broker.PublishIdempotent(ctx, ch, &stream.Publication{Payload: []byte("second"), Kind: stream.PayloadKindText}, "fenced-key", &fence)
	require.NoError(t, err)
	require.True(t, dup)
	require.Equal(t, offset1, offset2)

	stale := fence
	stale.LeaseVersion--
	_, dup, err = broker.PublishIdempotent(ctx, ch, &stream.Publication{Payload: []byte("stale"), Kind: stream.PayloadKindText}, "fenced-key-2", &stale)
	require.ErrorIs(t, err, cluster.ErrSessionFenced)
	require.False(t, dup)
}
