package redisbroker

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/cluster"
	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/redistest"
)

// takeoverTimeoutTestDB is this file's isolated Redis DB (S1M-14; the
// package's other fixtures live on 3-5 and 10-14).
const takeoverTimeoutTestDB = 0

// slowHandler builds a handler that delays every command past delay.
func slowHandler(delay time.Duration) cluster.ClusterCommandHandler {
	return func(ctx context.Context, cmd *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
		return &cluster.ClusterCommandResult{
			CommandID: cmd.CommandID,
			SessionID: cmd.SessionID,
			Status:    cluster.ClusterCommandStatusSucceeded,
		}, nil
	}
}

// TestClusterCommandBus_TakeoverTimeoutDefaultAndOverride pins the S1M-14
// budget injection (design §3.3 resume, cluster.takeover_timeout default
// 2s): the takeover family carries the 2s default from construction, the
// injected value overrides it, non-takeover command types keep
// defaultCommandTimeout, and a caller deadline is never re-budgeted.
func TestClusterCommandBus_TakeoverTimeoutDefaultAndOverride(t *testing.T) {
	bus, ok := NewClusterCommandBus(config.RedisConfig{}, "node-a", "inc-a", testClusterCommandBusKey).(*redisClusterCommandBus)
	require.True(t, ok)

	// Defaults from construction: the takeover family at 2s, others at the
	// generic 5s budget.
	assert.Equal(t, DefaultTakeoverCommandTimeout, bus.commandTimeout(cluster.ClusterCommandTakeover))
	assert.Equal(t, DefaultTakeoverCommandTimeout, bus.commandTimeout(cluster.ClusterCommandReactivateLease))
	assert.Equal(t, defaultCommandTimeout, bus.commandTimeout(cluster.ClusterCommandDisconnect))
	assert.Equal(t, defaultCommandTimeout, bus.commandTimeout(cluster.ClusterCommandPublish))

	// The injection overrides the whole family and nothing else.
	bus.SetTakeoverCommandTimeout(1500 * time.Millisecond)
	assert.Equal(t, 1500*time.Millisecond, bus.commandTimeout(cluster.ClusterCommandTakeover))
	assert.Equal(t, 1500*time.Millisecond, bus.commandTimeout(cluster.ClusterCommandReactivateLease))
	assert.Equal(t, defaultCommandTimeout, bus.commandTimeout(cluster.ClusterCommandDisconnect))

	// A parse failure upstream (non-positive) cannot strip the budget.
	bus.SetTakeoverCommandTimeout(0)
	assert.Equal(t, 1500*time.Millisecond, bus.commandTimeout(cluster.ClusterCommandTakeover))
}

// requireTakeoverTimeoutRedis mirrors requireCommandBusRedis on this file's
// own DB (0 — the S1M-14 test DB allocation; the package's other fixtures
// live on 3-5 and 10-14).
func requireTakeoverTimeoutRedis(t *testing.T) config.RedisConfig {
	t.Helper()

	redisCfg := config.RedisConfig{
		Addr:     firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_ADDR"), "127.0.0.1:6379"),
		Password: firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_PASSWORD"), os.Getenv("REDIS_PASSWORD")),
		DB:       takeoverTimeoutTestDB,
	}

	client := redis.NewClient(&redis.Options{
		Addr:        redisCfg.Addr,
		Password:    redisCfg.Password,
		DB:          redisCfg.DB,
		DialTimeout: 200 * time.Millisecond,
		MaxRetries:  -1,
	})
	t.Cleanup(func() { _ = client.Close() })

	pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		redistest.SkipOrFatal(t, "takeover timeout integration tests", err)
	}
	require.NoError(t, client.FlushDB(pingCtx).Err())
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_ = client.FlushDB(cleanupCtx).Err()
	})
	return redisCfg
}

// TestClusterCommandBus_TakeoverTimeoutFailsFastBeforeGenericBudget is the
// integration leg (Redis REQUIRED, DB 0): a target handler slower than the
// injected takeover budget resolves UnknownFinalState at the injected
// budget — well before the generic 5s command timeout a takeover used to
// hang on (design §3.3 resume: dead owners must not pin resuming sessions
// for the full budget) — while a non-takeover command of the same shape
// still runs to completion inside the generic budget.
func TestClusterCommandBus_TakeoverTimeoutFailsFastBeforeGenericBudget(t *testing.T) {
	redisCfg := requireTakeoverTimeoutRedis(t)

	target := newTestClusterCommandBus(t, redisCfg, "node-slow", "inc-slow")
	target.SetHandler(slowHandler(1500 * time.Millisecond))
	target.start(t, context.Background())

	sender := newTestClusterCommandBus(t, redisCfg, "node-fast", "inc-fast")
	// Inject a takeover budget far below both the handler delay and the
	// generic 5s budget.
	sender.SetTakeoverCommandTimeout(200 * time.Millisecond)
	sender.start(t, context.Background())

	takeover := testClusterCommand("takeover-timeout", "node-slow", "inc-slow")
	takeover.Type = cluster.ClusterCommandTakeover
	start := time.Now()
	result, err := sender.SendCommand(context.Background(), takeover)
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, cluster.ClusterCommandStatusUnknownFinalState, result.Status)
	assert.Less(t, elapsed, 1200*time.Millisecond, "the takeover must resolve at the injected budget, not the handler delay")
	assert.GreaterOrEqual(t, elapsed, 150*time.Millisecond)

	// A non-takeover command keeps the generic budget: the same slow target
	// answers within it, proving only the takeover family is governed.
	disconnect := testClusterCommand("disconnect-fine", "node-slow", "inc-slow")
	result, err = sender.SendCommand(context.Background(), disconnect)
	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, cluster.ClusterCommandStatusSucceeded, result.Status)
}

// TestClusterCommandBus_ExistingDeadlineNotRebudgeted pins the pre-S1M-14
// contract the injection must keep: a caller context with its own deadline
// (the cluster survey's own budget) is never replaced.
func TestClusterCommandBus_ExistingDeadlineNotRebudgeted(t *testing.T) {
	redisCfg := requireTakeoverTimeoutRedis(t)
	target := newTestClusterCommandBus(t, redisCfg, "node-slow2", "inc-slow2")
	target.SetHandler(slowHandler(400 * time.Millisecond))
	target.start(t, context.Background())

	sender := newTestClusterCommandBus(t, redisCfg, "node-fast2", "inc-fast2")
	sender.SetTakeoverCommandTimeout(100 * time.Millisecond)
	sender.start(t, context.Background())

	takeover := testClusterCommand("deadline-kept", "node-slow2", "inc-slow2")
	takeover.Type = cluster.ClusterCommandTakeover
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	result, err := sender.SendCommand(ctx, takeover)
	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, cluster.ClusterCommandStatusSucceeded, result.Status,
		"the caller's 2s deadline governs; the injected takeover budget must not shrink it")
}
