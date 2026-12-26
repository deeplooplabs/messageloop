package redisbroker

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/redistest"
	"github.com/deeplooplabs/messageloop/internal/stream"
)

// redisPublishBenchDB isolates the publish benchmark from the other
// Redis-backed suites (command bus 12, directory batch 13, cluster
// atomic-write / phase-A 14, cluster integration 15). The smoke environment
// is a default Redis with 16 logical databases, so the bench stays inside
// that range.
const redisPublishBenchDB = 11

// requirePublishBenchRedis mirrors requireCommandBusRedis for benchmarks:
// fast absence detection, redistest.SkipOrFatal semantics (skip without
// Redis, fail when MESSAGELOOP_TEST_REDIS_REQUIRED is set) and a flushed DB
// before and after the run.
func requirePublishBenchRedis(b *testing.B) config.RedisConfig {
	b.Helper()

	redisCfg := config.RedisConfig{
		Addr:     firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_ADDR"), "127.0.0.1:6379"),
		Password: firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_PASSWORD"), os.Getenv("REDIS_PASSWORD")),
		DB:       redisPublishBenchDB,
	}

	client := redis.NewClient(&redis.Options{
		Addr:     redisCfg.Addr,
		Password: redisCfg.Password,
		DB:       redisCfg.DB,
		// Absence detection must be fast: a local connection-refused with the
		// default retry policy costs ~1.7s of backoff (same rationale as
		// requireCommandBusRedis).
		DialTimeout: 200 * time.Millisecond,
		MaxRetries:  -1,
	})
	b.Cleanup(func() {
		_ = client.Close()
	})

	pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		redistest.SkipOrFatal(b, "redis publish benchmark", err)
	}
	require.NoError(b, client.FlushDB(context.Background()).Err())
	b.Cleanup(func() {
		_ = client.FlushDB(context.Background()).Err()
	})

	return redisCfg
}

// redisPublishBenchPayloadSize is the 256B binary payload the M0 publish
// baseline measures (design 2026-12-26 §5.3).
const redisPublishBenchPayloadSize = 256

// BenchmarkRedisBrokerPublish measures one broker.Publish round trip on a
// single goroutine — after S1M-02 exactly one Redis round trip per publish
// (the seq-assign + XADD Lua script). ns/op therefore includes one local
// 127.0.0.1 Redis RTT and is the publish-path baseline S1M-08 records.
//
// The channel is per-process unique so a rerun never inherits a trimmed
// history stream, and the DB is flushed before and after by the fixture.
func BenchmarkRedisBrokerPublish(b *testing.B) {
	redisCfg := requirePublishBenchRedis(b)
	broker := New(redisCfg).(*redisBroker)
	b.Cleanup(func() { _ = broker.client.Close() })
	broker.opts.StreamApproximate = false

	ch := "redis-publish-bench"
	payload := make([]byte, redisPublishBenchPayloadSize)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	pub := &stream.Publication{
		Channel: ch,
		Payload: payload,
		Kind:    stream.PayloadKindBinary,
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := broker.Publish(ch, pub); err != nil {
			b.Fatalf("Publish: %v", err)
		}
	}
}
