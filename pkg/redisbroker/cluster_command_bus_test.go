package redisbroker

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/cluster"
	clusterhmac "github.com/deeplooplabs/messageloop/internal/cluster/hmac"
	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/metrics"
	"github.com/deeplooplabs/messageloop/internal/redistest"
)

// DB 12 keeps these FlushDB calls off the runtime atomic-write tests (DB 14)
// and the cluster redis integration suite (DB 15). sdks/go e2e uses DB 13.
// DB 12 (not 16) because a default-configured Redis — including the CI
// redis:7 service — exposes only databases 0-15: a DB 16 probe fails SELECT
// and silently skips the whole suite.
const clusterCommandBusTestDB = 12

// testClusterCommandBusKey is the 32-byte HMAC key shared by every bus in
// these tests (spec allows a 32-byte literal in tests).
var testClusterCommandBusKey = []byte("0123456789abcdef0123456789abcdef")

func TestClusterCommandBus_DedupesCompletedCommands(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")

	var handledCount atomic.Int32
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		handledCount.Add(1)
		return &cluster.ClusterCommandResult{
			Status: cluster.ClusterCommandStatusSucceeded,
			Metadata: map[string]string{
				"result": "ok",
			},
		}, nil
	})
	receiver.start(t, ctx)

	firstResult, err := sender.SendCommand(ctx, testClusterCommand("dedupe-complete", "node-a", "inc-a"))
	require.NoError(t, err)
	require.NotNil(t, firstResult)
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, firstResult.Status)
	require.Equal(t, map[string]string{"result": "ok"}, firstResult.Metadata)

	secondResult, err := sender.SendCommand(ctx, testClusterCommand("dedupe-complete", "node-a", "inc-a"))
	require.NoError(t, err)
	require.NotNil(t, secondResult)
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, secondResult.Status)
	require.Equal(t, map[string]string{"result": "ok"}, secondResult.Metadata)
	require.EqualValues(t, 1, handledCount.Load())
}

func TestClusterCommandBus_ReturnsInProgressForDuplicatePendingCommand(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")

	var handledCount atomic.Int32
	handlerStarted := make(chan struct{}, 1)
	releaseHandler := make(chan struct{})
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		handledCount.Add(1)
		select {
		case handlerStarted <- struct{}{}:
		default:
		}
		<-releaseHandler
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	firstResultCh := make(chan *cluster.ClusterCommandResult, 1)
	firstErrCh := make(chan error, 1)
	go func() {
		result, err := sender.SendCommand(ctx, testClusterCommand("dedupe-pending", "node-a", "inc-a"))
		firstResultCh <- result
		firstErrCh <- err
	}()

	select {
	case <-handlerStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first command to reach handler")
	}

	duplicateResult, err := sender.SendCommand(ctx, testClusterCommand("dedupe-pending", "node-a", "inc-a"))
	require.NoError(t, err)
	require.NotNil(t, duplicateResult)
	require.Equal(t, cluster.ClusterCommandStatusInProgress, duplicateResult.Status)
	require.Equal(t, "COMMAND_IN_PROGRESS", duplicateResult.ErrorCode)
	require.EqualValues(t, 1, handledCount.Load())

	close(releaseHandler)
	require.NoError(t, <-firstErrCh)
	firstResult := <-firstResultCh
	require.NotNil(t, firstResult)
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, firstResult.Status)
}

func TestClusterCommandBus_ReturnsUnknownFinalStateAfterTimeout(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")

	releaseHandler := make(chan struct{})
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		<-releaseHandler
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	timeoutCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	result, err := sender.SendCommand(timeoutCtx, testClusterCommand("dedupe-timeout", "node-a", "inc-a"))
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, cluster.ClusterCommandStatusUnknownFinalState, result.Status)
	require.Equal(t, "UNKNOWN_FINAL_STATE", result.ErrorCode)

	close(releaseHandler)
}

// TestClusterCommandBus_SendCommandFillsIssuedBy verifies P1-9: the command
// bus stamps each command with the sender's NodeID for audit purposes before
// delivering it to the target node's handler.
func TestClusterCommandBus_SendCommandFillsIssuedBy(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")

	var issuedBy atomic.Value
	receiver.SetHandler(func(_ context.Context, cmd *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		issuedBy.Store(cmd.IssuedBy)
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	result, err := sender.SendCommand(ctx, testClusterCommand("issued-by", "node-a", "inc-a"))
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, result.Status)
	require.Equal(t, "node-b", issuedBy.Load(),
		"the target handler must observe the sender's NodeID in IssuedBy")
}

type testClusterCommandBus struct {
	*redisClusterCommandBus
}

func newTestClusterCommandBus(t *testing.T, redisCfg config.RedisConfig, nodeID, incarnationID string) *testClusterCommandBus {
	t.Helper()
	bus, ok := NewClusterCommandBus(redisCfg, nodeID, incarnationID, testClusterCommandBusKey).(*redisClusterCommandBus)
	require.True(t, ok)
	t.Cleanup(func() {
		require.NoError(t, bus.Shutdown(context.Background()))
	})
	// Register a live node lease so SendCommand's target-alive pre-check
	// passes: in production the node lease manager writes it on startup.
	registerTestNodeLease(t, bus, nodeID, incarnationID)
	return &testClusterCommandBus{redisClusterCommandBus: bus}
}

// registerTestNodeLease writes a node lease for the given incarnation using
// the same key layout as redisSessionDirectory.nodeLeaseKey.
func registerTestNodeLease(t *testing.T, bus *redisClusterCommandBus, nodeID, incarnationID string) {
	t.Helper()
	lease := &cluster.ClusterNodeLease{
		NodeID:        nodeID,
		IncarnationID: incarnationID,
		StartedAt:     time.Now(),
		ExpiresAt:     time.Now().Add(time.Hour),
	}
	data, err := json.Marshal(lease)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, bus.client.Set(ctx, bus.opts.ClusterNodePrefix+nodeID+":"+incarnationID, data, time.Hour).Err())
}

func (b *testClusterCommandBus) start(t *testing.T, ctx context.Context) {
	t.Helper()
	require.NoError(t, b.Start(ctx))
}

func testClusterCommand(commandID, targetNodeID, targetIncarnationID string) *cluster.ClusterCommand {
	return &cluster.ClusterCommand{
		CommandID:           commandID,
		Type:                cluster.ClusterCommandDisconnect,
		SessionID:           "sess-" + commandID,
		TargetNodeID:        targetNodeID,
		TargetIncarnationID: targetIncarnationID,
	}
}

func requireCommandBusRedis(t *testing.T) config.RedisConfig {
	t.Helper()

	redisCfg := config.RedisConfig{
		Addr:     firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_ADDR"), "127.0.0.1:6379"),
		Password: firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_PASSWORD"), os.Getenv("REDIS_PASSWORD")),
		DB:       clusterCommandBusTestDB,
	}

	client := redis.NewClient(&redis.Options{
		Addr:     redisCfg.Addr,
		Password: redisCfg.Password,
		DB:       redisCfg.DB,
		// Absence detection must be fast: a local connection-refused with the
		// default retry policy costs ~1.7s of backoff, and every integration
		// test in the package pays it before skipping.
		DialTimeout: 200 * time.Millisecond,
		MaxRetries:  -1,
	})
	t.Cleanup(func() {
		_ = client.Close()
	})

	pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		redistest.SkipOrFatal(t, "command bus integration tests", err)
	}
	require.NoError(t, client.FlushDB(context.Background()).Err())
	t.Cleanup(func() {
		_ = client.FlushDB(context.Background()).Err()
	})

	return redisCfg
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

// TestClusterCommandBus_CloneCommandMetadataIsIndependent verifies that the
// metadata map copied for each BroadcastCommand goroutine is not shared with
// the caller's map.
func TestClusterCommandBus_CloneCommandMetadataIsIndependent(t *testing.T) {
	source := map[string]string{"exclude_self": "true", "k": "v"}
	clone := cloneCommandMetadata(source)

	clone["reply_channel"] = clusterCommandReplyPrefix + "test"
	require.Len(t, source, 2)
	require.NotContains(t, source, "reply_channel")
	require.Equal(t, clusterCommandReplyPrefix+"test", clone["reply_channel"])
	require.Nil(t, cloneCommandMetadata(nil))
}

// newDispatcherTestBus builds an in-memory bus for dispatcher/waiter unit
// tests (no Redis client needed unless the test resolves through the stored
// state).
func newDispatcherTestBus() *redisClusterCommandBus {
	return &redisClusterCommandBus{
		hmacKey: testClusterCommandBusKey,
		now:     time.Now,
		pending: make(map[string]*commandReplyWaiter),
	}
}

// TestClusterCommandBus_DispatcherRoutesByCommandID verifies the S1M-15
// dispatcher contract that replaced the per-command reply subscription: a
// verified reply is routed to the waiter registered under its command_id and
// to nothing else. The old wait loop skipped mismatched replies as defense in
// depth; the dispatcher never delivers them at all, so the waiter observes
// only its own command's result (the equivalent transfer of the pre-S1M-15
// TestClusterCommandBus_WaitsForMatchingReply).
func TestClusterCommandBus_DispatcherRoutesByCommandID(t *testing.T) {
	bus := newDispatcherTestBus()
	cmd := &cluster.ClusterCommand{CommandID: "expected-command"}
	waiter := bus.registerPending("expected-command")
	defer bus.unregisterPending("expected-command")

	mismatchedResult := &cluster.ClusterCommandResult{
		CommandID: "other-command",
		IssuedAt:  time.Now(),
	}
	require.NoError(t, clusterhmac.SignResult(testClusterCommandBusKey, mismatchedResult))
	mismatched, err := json.Marshal(mismatchedResult)
	require.NoError(t, err)
	matchingResult := &cluster.ClusterCommandResult{
		CommandID: "expected-command",
		Status:    cluster.ClusterCommandStatusSucceeded,
		IssuedAt:  time.Now(),
	}
	require.NoError(t, clusterhmac.SignResult(testClusterCommandBusKey, matchingResult))
	matching, err := json.Marshal(matchingResult)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	bus.dispatchReply(ctx, string(mismatched))
	select {
	case d := <-waiter.deliveries:
		t.Fatalf("a reply for another command must not reach this waiter: %+v", d)
	default:
	}

	bus.dispatchReply(ctx, string(matching))
	result, err := bus.waitForReply(ctx, cmd, waiter)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, "expected-command", result.CommandID)
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, result.Status)

	// The dispatcher never delivers a non-terminal reply: the waiter's
	// channel stays empty (P1-9 — a waiting sender keeps waiting without it).
	bus.unregisterPending("expected-command")
	inProgress := &cluster.ClusterCommandResult{
		CommandID: "expected-command",
		Status:    cluster.ClusterCommandStatusInProgress,
		IssuedAt:  time.Now(),
	}
	require.NoError(t, clusterhmac.SignResult(testClusterCommandBusKey, inProgress))
	bus.registerPending("expected-command")
	bus.dispatchReply(ctx, mustJSON(t, inProgress))
	select {
	case d := <-waiter.deliveries:
		t.Fatalf("a non-terminal reply must not be delivered: %+v", d)
	default:
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	data, err := json.Marshal(v)
	require.NoError(t, err)
	return string(data)
}

// TestClusterCommandBus_ReplyWaitTimesOutOnOnlyMismatchedReplies verifies the
// reply wait ends at the command deadline when no matching reply is ever
// routed (the S1M-15 equivalent of the pre-dispatcher mismatch-only wait):
// the mismatched reply is dropped by the dispatcher, the sender keeps
// waiting, and the deadline resolves through the timeout path into
// unknown_final_state with the timeout counter recorded.
func TestClusterCommandBus_ReplyWaitTimesOutOnOnlyMismatchedReplies(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	bus := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	busMetrics := metrics.NewMetrics(prometheus.NewRegistry())
	bus.SetMetrics(busMetrics)

	cmd := &cluster.ClusterCommand{CommandID: "expected-command"}
	waiter := bus.registerPending("expected-command")
	defer bus.unregisterPending("expected-command")

	mismatchedResult := &cluster.ClusterCommandResult{CommandID: "other-command", IssuedAt: time.Now()}
	require.NoError(t, clusterhmac.SignResult(testClusterCommandBusKey, mismatchedResult))

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	bus.dispatchReply(ctx, mustJSON(t, mismatchedResult))
	result, err := bus.waitForReply(ctx, cmd, waiter)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, cluster.ClusterCommandStatusUnknownFinalState, result.Status,
		"with no matching reply routed, the deadline must resolve as unknown final state")
	require.Equal(t, float64(1), testutil.ToFloat64(busMetrics.ClusterCommandTimeouts))
}

func TestClusterCommandBus_ResolveTimedOutCommandPrefersTerminalResult(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	bus := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	storedResult := &cluster.ClusterCommandResult{
		CommandID:     "resolve-terminal",
		SessionID:     "sess-resolve-terminal",
		NodeID:        "node-a",
		IncarnationID: "inc-a",
		Status:        cluster.ClusterCommandStatusSucceeded,
	}
	require.NoError(t, bus.storeCommandResult(ctx, storedResult))

	result, err := bus.resolveTimedOutCommand(context.Background(), testClusterCommand("resolve-terminal", "node-a", "inc-a"))
	require.NoError(t, err)
	// Field-level comparison (P1-8): the stored blob now carries IssuedAt and
	// the HMAC signature, so a whole-struct DeepEqual against the in-memory
	// object would trip on the time.Time location round-trip through JSON.
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, result.Status)
	require.Equal(t, "resolve-terminal", result.CommandID)
	require.Equal(t, "sess-resolve-terminal", result.SessionID)
	require.NotEmpty(t, result.Signature, "a stored terminal result must carry the handler's HMAC")
}

func TestClusterCommandBus_RecordsMetricsForDedupeHits(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")
	registry := prometheus.NewRegistry()
	metrics := metrics.NewMetrics(registry)
	sender.SetMetrics(metrics)

	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	_, err := sender.SendCommand(ctx, testClusterCommand("metrics-dedupe", "node-a", "inc-a"))
	require.NoError(t, err)
	_, err = sender.SendCommand(ctx, testClusterCommand("metrics-dedupe", "node-a", "inc-a"))
	require.NoError(t, err)
	require.Equal(t, float64(1), testutil.ToFloat64(metrics.ClusterCommandDedupeHits))
}

func TestClusterCommandBus_RecordsMetricsForTimeoutAndUnknownFinalState(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")
	registry := prometheus.NewRegistry()
	metrics := metrics.NewMetrics(registry)
	sender.SetMetrics(metrics)

	releaseHandler := make(chan struct{})
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		<-releaseHandler
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	timeoutCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	result, err := sender.SendCommand(timeoutCtx, testClusterCommand("metrics-timeout", "node-a", "inc-a"))
	close(releaseHandler)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, cluster.ClusterCommandStatusUnknownFinalState, result.Status)
	require.Equal(t, float64(1), testutil.ToFloat64(metrics.ClusterCommandTimeouts))
	require.Equal(t, float64(1), testutil.ToFloat64(metrics.ClusterCommandUnknownFinalState))
}

// TestClusterCommandBus_ReclaimsAfterClaimLeaseExpiry verifies P2-2 fix 2:
// a command whose owner died mid-handling (simulated by a hung handler with
// lease renewal disabled) is re-claimable once the claim lease expires,
// instead of being locked in pending for the full terminal-state TTL.
func TestClusterCommandBus_ReclaimsAfterClaimLeaseExpiry(t *testing.T) {
	originalLeaseTTL := clusterCommandClaimLeaseTTL
	originalRenewInterval := clusterCommandClaimRenewInterval
	clusterCommandClaimLeaseTTL = 300 * time.Millisecond
	clusterCommandClaimRenewInterval = time.Hour // disabled: simulate a crashed owner
	t.Cleanup(func() {
		clusterCommandClaimLeaseTTL = originalLeaseTTL
		clusterCommandClaimRenewInterval = originalRenewInterval
	})

	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")

	var handledCount atomic.Int32
	releaseHandler := make(chan struct{})
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		handledCount.Add(1)
		<-releaseHandler
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	firstCtx, firstCancel := context.WithTimeout(ctx, 1*time.Second)
	defer firstCancel()
	firstResult, err := sender.SendCommand(firstCtx, testClusterCommand("lease-reclaim", "node-a", "inc-a"))
	require.NoError(t, err)
	require.NotNil(t, firstResult)
	require.Equal(t, cluster.ClusterCommandStatusUnknownFinalState, firstResult.Status,
		"sender must observe the pending command timing out")

	// The first claim must be held (handler blocked) before we wait it out.
	require.Eventually(t, func() bool { return handledCount.Load() == 1 },
		2*time.Second, 20*time.Millisecond, "the first delivery must reach the handler")

	// Wait for the claim lease to actually expire (no renewal, so the pending
	// state vanishes instead of persisting for the 10-minute terminal TTL).
	// Poll the state key instead of sleeping a fixed duration: sub-second
	// lease TTLs go through Redis expiry paths whose granularity the test
	// must not assume.
	require.Eventually(t, func() bool {
		n, err := receiver.client.Exists(ctx, receiver.commandStateKey("lease-reclaim")).Result()
		return err == nil && n == 0
	}, 5*time.Second, 50*time.Millisecond, "the claim lease must expire before re-sending")

	secondResultCh := make(chan *cluster.ClusterCommandResult, 1)
	secondErrCh := make(chan error, 1)
	go func() {
		result, err := sender.SendCommand(ctx, testClusterCommand("lease-reclaim", "node-a", "inc-a"))
		secondResultCh <- result
		secondErrCh <- err
	}()

	// The re-sent command must be re-claimed and reach the handler again.
	deadline := time.Now().Add(2 * time.Second)
	for handledCount.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	require.EqualValues(t, 2, handledCount.Load(),
		"the command must be re-claimed and handled again after the lease expires")

	close(releaseHandler)
	require.NoError(t, <-secondErrCh)
	secondResult := <-secondResultCh
	require.NotNil(t, secondResult)
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, secondResult.Status)
}

// TestClusterCommandBus_BoundedHandlerConcurrency verifies P2-2 fix 1: at
// most clusterCommandHandlerConcurrency commands are handled concurrently,
// and a saturated bus queues commands instead of dropping them.
func TestClusterCommandBus_BoundedHandlerConcurrency(t *testing.T) {
	originalConcurrency := clusterCommandHandlerConcurrency
	clusterCommandHandlerConcurrency = 1
	t.Cleanup(func() { clusterCommandHandlerConcurrency = originalConcurrency })

	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")

	var handledCount atomic.Int32
	firstStarted := make(chan struct{}, 1)
	releaseFirst := make(chan struct{})
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		handledCount.Add(1)
		if handledCount.Load() == 1 {
			select {
			case firstStarted <- struct{}{}:
			default:
			}
			<-releaseFirst
		}
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	firstResultCh := make(chan *cluster.ClusterCommandResult, 1)
	firstErrCh := make(chan error, 1)
	go func() {
		result, err := sender.SendCommand(ctx, testClusterCommand("sem-1", "node-a", "inc-a"))
		firstResultCh <- result
		firstErrCh <- err
	}()

	select {
	case <-firstStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first command to reach handler")
	}

	secondResultCh := make(chan *cluster.ClusterCommandResult, 1)
	secondErrCh := make(chan error, 1)
	go func() {
		result, err := sender.SendCommand(ctx, testClusterCommand("sem-2", "node-a", "inc-a"))
		secondResultCh <- result
		secondErrCh <- err
	}()

	// With concurrency 1, the second command must not be dispatched while
	// the first handler is still running.
	time.Sleep(300 * time.Millisecond)
	require.EqualValues(t, 1, handledCount.Load(),
		"second command must wait for the semaphore slot")

	close(releaseFirst)
	require.NoError(t, <-firstErrCh)
	firstResult := <-firstResultCh
	require.NotNil(t, firstResult)
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, firstResult.Status)

	require.NoError(t, <-secondErrCh)
	secondResult := <-secondResultCh
	require.NotNil(t, secondResult)
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, secondResult.Status)
	require.EqualValues(t, 2, handledCount.Load())
}

// TestClusterCommandBus_HandlerTimeoutWritesTerminalError verifies P2-3
// fix 2: a handler that exceeds its execution deadline produces a terminal
// CLUSTER_COMMAND_TIMEOUT result instead of pinning the command pending.
func TestClusterCommandBus_HandlerTimeoutWritesTerminalError(t *testing.T) {
	originalTimeout := clusterCommandHandlerTimeout
	clusterCommandHandlerTimeout = 200 * time.Millisecond
	t.Cleanup(func() { clusterCommandHandlerTimeout = originalTimeout })

	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")

	releaseHandler := make(chan struct{})
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		<-releaseHandler
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	sendCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	result, err := sender.SendCommand(sendCtx, testClusterCommand("handler-timeout", "node-a", "inc-a"))
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, cluster.ClusterCommandStatusFailed, result.Status)
	require.Equal(t, "CLUSTER_COMMAND_TIMEOUT", result.ErrorCode)

	close(releaseHandler)
}

// TestClusterCommandBus_RecoversAfterConsumerGroupLoss verifies that when
// the inbox consumer group is lost (XREADGROUP starts failing with NOGROUP),
// the reader re-creates the group with backoff and the node keeps processing
// cluster commands instead of silently stopping until restart.
func TestClusterCommandBus_RecoversAfterConsumerGroupLoss(t *testing.T) {
	originalBackoff := clusterCommandReconnectBaseBackoff
	clusterCommandReconnectBaseBackoff = 100 * time.Millisecond
	t.Cleanup(func() { clusterCommandReconnectBaseBackoff = originalBackoff })

	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")

	var handled atomic.Int32
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		handled.Add(1)
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	sendOnce := func(commandID string) {
		t.Helper()
		result, err := sender.SendCommand(ctx, testClusterCommand(commandID, "node-a", "inc-a"))
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, cluster.ClusterCommandStatusSucceeded, result.Status)
	}

	// First round-trip works.
	sendOnce("regroup-1")
	require.EqualValues(t, 1, handled.Load())

	// Simulate the loss of the inbox consumer group.
	client := newRedisClient(NewOptions(redisCfg))
	defer func() { _ = client.Close() }()
	streamKey := receiver.streamKey("node-a", "inc-a")
	require.NoError(t, client.XGroupDestroy(ctx, streamKey, clusterCommandGroupName).Err())

	// The reader failure must be counted and the retry loop must re-create
	// the group.
	require.Eventually(t, func() bool { return receiver.disconnects.Load() >= 1 },
		10*time.Second, 25*time.Millisecond, "the stream reader failure must be counted")

	// A command sent after the group loss must be handled again.
	sendOnce("regroup-2")
	require.EqualValues(t, 2, handled.Load())

	// A graceful Shutdown must not reconnect.
	require.NoError(t, receiver.Shutdown(context.Background()))
	require.NoError(t, sender.Shutdown(context.Background()))
}

// TestClusterCommandBus_DeadlineAndLostDeliveryYieldsUnknownFinalState
// verifies P1-C5 (S1M-15 transfer): when the command deadline fires at the
// exact moment the link-lost signal arrives on a closing delivery channel
// (both select arms ready), the timeout resolution must win and the caller
// observes UnknownFinalState — never a hard error.
func TestClusterCommandBus_DeadlineAndLostDeliveryYieldsUnknownFinalState(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)

	bus := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	cmd := testClusterCommand("deadline-race", "node-a", "inc-a")

	waiter := bus.registerPending(cmd.CommandID)
	defer bus.unregisterPending(cmd.CommandID)
	close(waiter.deliveries)

	expired, cancel := context.WithTimeout(context.Background(), -time.Millisecond)
	defer cancel()

	result, err := bus.waitForReply(expired, cmd, waiter)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, cluster.ClusterCommandStatusUnknownFinalState, result.Status,
		"an expired deadline with a simultaneously lost reply link must resolve as unknown final state")
	require.Equal(t, "UNKNOWN_FINAL_STATE", result.ErrorCode)
}

// TestClusterCommandBus_LinkLostWithoutDeadlineYieldsUnknownFinalState
// verifies the non-deadline counterpart of the P1-C5 race under the S1M-15
// reply link: a link-lost signal while the command context is still live
// resolves through the stored terminal state (none here) into
// unknown_final_state — the transport-failure semantics of the per-command
// reply channel close this link replaced, without hanging the sender.
func TestClusterCommandBus_LinkLostWithoutDeadlineYieldsUnknownFinalState(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	bus := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")

	cmd := testClusterCommand("link-lost-live-ctx", "node-a", "inc-a")
	waiter := bus.registerPending(cmd.CommandID)
	defer bus.unregisterPending(cmd.CommandID)
	bus.resolvePendingLinkLost()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	result, err := bus.waitForReply(ctx, cmd, waiter)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, cluster.ClusterCommandStatusUnknownFinalState, result.Status,
		"a lost reply link with a live context must still resolve as unknown final state")
	require.Equal(t, "UNKNOWN_FINAL_STATE", result.ErrorCode)
}

// TestClusterCommandBus_SendCommandFailsFastWhenTargetNotAlive verifies
// P2-12: SendCommand fails immediately with TARGET_NODE_NOT_ALIVE when the
// target incarnation holds no live node lease, instead of burning the full
// command deadline.
func TestClusterCommandBus_SendCommandFailsFastWhenTargetNotAlive(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	// Sender only: no lease is registered for "node-dead"/"inc-dead".
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")

	start := time.Now()
	result, err := sender.SendCommand(ctx, testClusterCommand("dead-target", "node-dead", "inc-dead"))
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, cluster.ClusterCommandStatusFailed, result.Status)
	require.Equal(t, "TARGET_NODE_NOT_ALIVE", result.ErrorCode)
	require.Less(t, time.Since(start), 2*time.Second,
		"the dead-target failure must be immediate, not after the command deadline")
}

// --- HMAC hard gate (PR-KA-B4) ---

// addRawCommand injects a command envelope directly onto the receiver's
// inbox stream, bypassing the sending bus (and its signing). It returns the
// assigned stream entry ID.
func addRawCommand(t *testing.T, redisCfg config.RedisConfig, receiver *testClusterCommandBus, cmd *cluster.ClusterCommand) string {
	t.Helper()
	payload, err := json.Marshal(cmd)
	require.NoError(t, err)
	client := newRedisClient(NewOptions(redisCfg))
	defer func() { _ = client.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	entryID, err := client.XAdd(ctx, &redis.XAddArgs{
		Stream: receiver.streamKey(receiver.nodeID, receiver.incarnationID),
		Values: map[string]any{clusterCommandStreamPayloadField: string(payload)},
	}).Result()
	require.NoError(t, err)
	return entryID
}

func TestClusterCommandBus_StartRejectsShortHMACKey(t *testing.T) {
	for name, key := range map[string][]byte{
		"missing": nil,
		"short":   []byte("sixteen-bytes!!!"),
	} {
		t.Run(name, func(t *testing.T) {
			bus := NewClusterCommandBus(config.RedisConfig{Addr: "127.0.0.1:1"}, "node-a", "inc-a", key)
			err := bus.Start(context.Background())
			require.Error(t, err)
			require.Contains(t, err.Error(), "at least 32 bytes")
			_ = bus.Shutdown(context.Background())
		})
	}
}

// An unsigned command injected straight onto the request channel must be
// dropped before claiming: no handler run, no dedupe state key, no reply.
func TestClusterCommandBus_RejectsUnsignedCommand(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")
	metrics := metrics.NewMetrics(prometheus.NewRegistry())
	receiver.SetMetrics(metrics)

	var handledCount atomic.Int32
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		handledCount.Add(1)
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	rogue := testClusterCommand("unsigned-1", "node-a", "inc-a") // no Signature
	addRawCommand(t, redisCfg, receiver, rogue)

	// Positive control: the signed command appended after the rogue one is
	// handled, proving the reader already saw and dropped the rogue entry
	// (the stream delivers entries in XADD order).
	result, err := sender.SendCommand(ctx, testClusterCommand("signed-control-1", "node-a", "inc-a"))
	require.NoError(t, err)
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, result.Status)
	require.EqualValues(t, 1, handledCount.Load(), "only the signed command may run the handler")

	exists, err := receiver.client.Exists(ctx, receiver.commandStateKey("unsigned-1")).Result()
	require.NoError(t, err)
	require.Zero(t, exists, "a rejected command must not create a dedupe state key")
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(metrics.ClusterCommandHMACRejects.WithLabelValues("missing")) == 1
	}, 2*time.Second, 10*time.Millisecond)
}

// A well-formed envelope whose signature's last hex char is flipped must be
// rejected as "bad"; a MAC made with the wrong key is equally "bad".
func TestClusterCommandBus_RejectsBadSignature(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")
	metrics := metrics.NewMetrics(prometheus.NewRegistry())
	receiver.SetMetrics(metrics)

	var handledCount atomic.Int32
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		handledCount.Add(1)
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	flipped := testClusterCommand("bad-sig-flip", "node-a", "inc-a")
	flipped.IssuedAt = time.Now()
	require.NoError(t, clusterhmac.SignCommand(testClusterCommandBusKey, flipped))
	last := flipped.Signature[len(flipped.Signature)-1]
	replacement := byte('0')
	if last == '0' {
		replacement = '1'
	}
	flipped.Signature = flipped.Signature[:len(flipped.Signature)-1] + string(replacement)
	addRawCommand(t, redisCfg, receiver, flipped)

	wrongKey := testClusterCommand("bad-sig-key", "node-a", "inc-a")
	wrongKey.IssuedAt = time.Now()
	require.NoError(t, clusterhmac.SignCommand([]byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"), wrongKey))
	addRawCommand(t, redisCfg, receiver, wrongKey)

	result, err := sender.SendCommand(ctx, testClusterCommand("signed-control-2", "node-a", "inc-a"))
	require.NoError(t, err)
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, result.Status)
	require.EqualValues(t, 1, handledCount.Load(), "badly signed commands must never run the handler")
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(metrics.ClusterCommandHMACRejects.WithLabelValues("bad")) == 2
	}, 2*time.Second, 10*time.Millisecond)
}

// Commands signed with an IssuedAt more than 30s off the receiver's clock are
// rejected as "skew"; ±29s still passes. Uses real timestamps relative to
// now — no sleeping.
func TestClusterCommandBus_ClockSkewGate(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	metrics := metrics.NewMetrics(prometheus.NewRegistry())
	receiver.SetMetrics(metrics)

	var handledCount atomic.Int32
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		handledCount.Add(1)
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	for _, tc := range []struct {
		commandID string
		issuedAt  time.Time
	}{
		{"skew-future-31", time.Now().Add(31 * time.Second)},
		{"skew-past-31", time.Now().Add(-31 * time.Second)},
	} {
		rogue := testClusterCommand(tc.commandID, "node-a", "inc-a")
		rogue.IssuedAt = tc.issuedAt
		require.NoError(t, clusterhmac.SignCommand(testClusterCommandBusKey, rogue))
		addRawCommand(t, redisCfg, receiver, rogue)
	}

	within := testClusterCommand("skew-ok-29", "node-a", "inc-a")
	within.IssuedAt = time.Now().Add(29 * time.Second)
	require.NoError(t, clusterhmac.SignCommand(testClusterCommandBusKey, within))
	addRawCommand(t, redisCfg, receiver, within)

	require.Eventually(t, func() bool { return handledCount.Load() == 1 },
		2*time.Second, 10*time.Millisecond, "the in-window command must be handled")
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(metrics.ClusterCommandHMACRejects.WithLabelValues("skew")) == 2
	}, 2*time.Second, 10*time.Millisecond)
}

// An envelope with an empty CommandID is rejected even though its MAC was
// computed correctly over the empty id.
func TestClusterCommandBus_RejectsEmptyCommandID(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")
	metrics := metrics.NewMetrics(prometheus.NewRegistry())
	receiver.SetMetrics(metrics)

	var handledCount atomic.Int32
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		handledCount.Add(1)
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	rogue := testClusterCommand("", "node-a", "inc-a")
	rogue.CommandID = ""
	require.NoError(t, clusterhmac.SignCommand(testClusterCommandBusKey, rogue))
	addRawCommand(t, redisCfg, receiver, rogue)

	result, err := sender.SendCommand(ctx, testClusterCommand("signed-control-3", "node-a", "inc-a"))
	require.NoError(t, err)
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, result.Status)
	require.EqualValues(t, 1, handledCount.Load(), "an id-less command must never run the handler")
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(metrics.ClusterCommandHMACRejects.WithLabelValues("id")) == 1
	}, 2*time.Second, 10*time.Millisecond)
}

// A signed round trip: the receiver's reply carries a signature the sender
// verifies, and IssuedAt is stamped.
func TestClusterCommandBus_RoundTripResultIsSigned(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	result, err := sender.SendCommand(ctx, testClusterCommand("signed-roundtrip", "node-a", "inc-a"))
	require.NoError(t, err)
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, result.Status)
	require.NotEmpty(t, result.Signature, "replies must be signed")
	require.False(t, result.IssuedAt.IsZero(), "replies must carry IssuedAt")
	require.NoError(t, clusterhmac.VerifyResult(testClusterCommandBusKey, result, time.Now()))
}

// TestClusterCommandBus_ForgedRepliesAreSkipped pins the dispatcher-side HMAC
// gate (S1M-15 transfer of the per-command wait loop's gate): forged replies
// (unsigned or badly signed) are recorded and dropped, and the properly
// signed one that arrives after them is the only delivery.
func TestClusterCommandBus_ForgedRepliesAreSkipped(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	bus := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	busMetrics := metrics.NewMetrics(prometheus.NewRegistry())
	bus.SetMetrics(busMetrics)
	cmd := &cluster.ClusterCommand{CommandID: "victim"}

	waiter := bus.registerPending("victim")
	defer bus.unregisterPending("victim")

	unsigned, err := json.Marshal(&cluster.ClusterCommandResult{
		CommandID: "victim",
		Status:    cluster.ClusterCommandStatusSucceeded,
	})
	require.NoError(t, err)
	forgedSigned := &cluster.ClusterCommandResult{
		CommandID: "victim",
		Status:    cluster.ClusterCommandStatusSucceeded,
		IssuedAt:  time.Now(),
	}
	require.NoError(t, clusterhmac.SignResult([]byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"), forgedSigned))
	badMAC, err := json.Marshal(forgedSigned)
	require.NoError(t, err)
	genuine := &cluster.ClusterCommandResult{
		CommandID: "victim",
		Status:    cluster.ClusterCommandStatusSucceeded,
		IssuedAt:  time.Now(),
	}
	require.NoError(t, clusterhmac.SignResult(testClusterCommandBusKey, genuine))
	genuinePayload, err := json.Marshal(genuine)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	bus.dispatchReply(ctx, string(unsigned))
	bus.dispatchReply(ctx, string(badMAC))
	select {
	case d := <-waiter.deliveries:
		t.Fatalf("a forged reply must never be delivered: %+v", d)
	default:
	}
	bus.dispatchReply(ctx, string(genuinePayload))
	result, err := bus.waitForReply(ctx, cmd, waiter)
	require.NoError(t, err)
	require.Equal(t, genuine.Signature, result.Signature, "the signed reply must win over the forged ones")
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, result.Status)
	require.EqualValues(t, 2, testutil.ToFloat64(busMetrics.ClusterCommandHMACRejects.WithLabelValues("missing"))+
		testutil.ToFloat64(busMetrics.ClusterCommandHMACRejects.WithLabelValues("bad")))
}

// When every reply is forged, nothing is ever delivered and the wait ends at
// the deadline with unknown_final_state — a forged succeeded is never
// returned.
func TestClusterCommandBus_ForgedReplyTimeoutYieldsUnknownFinalState(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	bus := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")

	waiter := bus.registerPending("victim-timeout")
	defer bus.unregisterPending("victim-timeout")

	forged, err := json.Marshal(&cluster.ClusterCommandResult{
		CommandID: "victim-timeout",
		Status:    cluster.ClusterCommandStatusSucceeded,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	bus.dispatchReply(ctx, string(forged))
	select {
	case d := <-waiter.deliveries:
		t.Fatalf("a forged reply must never be delivered: %+v", d)
	default:
	}
	result, err := bus.waitForReply(ctx, &cluster.ClusterCommand{CommandID: "victim-timeout"}, waiter)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, cluster.ClusterCommandStatusUnknownFinalState, result.Status,
		"a forged reply must not count as success; the command resolves via the timeout path")
}

// The HMAC key must never appear in any Redis value or published payload.
func TestClusterCommandBus_KeyNeverWrittenToRedis(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	spy := newRedisClient(NewOptions(redisCfg))
	defer func() { _ = spy.Close() }()
	pubsub := spy.PSubscribe(ctx, clusterCommandReplyPrefix+"*")
	defer func() { _ = pubsub.Close() }()
	_, err := pubsub.Receive(ctx)
	require.NoError(t, err)

	result, err := sender.SendCommand(ctx, testClusterCommand("key-hygiene", "node-a", "inc-a"))
	require.NoError(t, err)
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, result.Status)

	// Drain every pub/sub payload the round trip produced (requests travel on
	// the stream since PR-KA-C3, so only the reply is published).
	drainCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	seen := 0
	for {
		msg, err := pubsub.ReceiveMessage(drainCtx)
		if err != nil {
			break
		}
		seen++
		require.NotContains(t, msg.Channel, "cmd:req:", "requests must not be published")
		require.NotContains(t, msg.Payload, string(testClusterCommandBusKey),
			"no published payload may contain the HMAC key")
	}
	require.GreaterOrEqual(t, seen, 1, "expected at least the reply payload")

	// Every value stored under this test DB must be key-free too — string
	// values as well as stream entry payloads.
	keys, err := scanKeys(ctx, spy, "*")
	require.NoError(t, err)
	require.NotEmpty(t, keys)
	for _, key := range keys {
		keyType, err := spy.Type(ctx, key).Result()
		require.NoError(t, err)
		switch keyType {
		case "string":
			value, err := spy.Get(ctx, key).Result()
			require.NoError(t, err)
			require.False(t, strings.Contains(value, string(testClusterCommandBusKey)),
				"redis value %s must not contain the HMAC key", key)
		case "stream":
			entries, err := spy.XRange(ctx, key, "-", "+").Result()
			require.NoError(t, err)
			for _, entry := range entries {
				for _, value := range entry.Values {
					text, ok := value.(string)
					require.True(t, ok)
					require.NotContains(t, text, string(testClusterCommandBusKey),
						"stream entry %s/%s must not contain the HMAC key", key, entry.ID)
				}
			}
		}
	}
}

// --- Stream transport (PR-KA-C3) ---

// TestClusterCommandBus_SendCommandUsesStreamNotPublish verifies that a
// successful SendCommand appends the signed command to the target's inbox
// stream via XADD and never publishes to a cmd:req: channel; only the signed
// reply still travels over Pub/Sub.
func TestClusterCommandBus_SendCommandUsesStreamNotPublish(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	spy := newRedisClient(NewOptions(redisCfg))
	defer func() { _ = spy.Close() }()
	pubsub := spy.PSubscribe(ctx, clusterCommandReplyPrefix+"*")
	defer func() { _ = pubsub.Close() }()
	_, err := pubsub.Receive(ctx)
	require.NoError(t, err)

	result, err := sender.SendCommand(ctx, testClusterCommand("stream-transport", "node-a", "inc-a"))
	require.NoError(t, err)
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, result.Status)

	// The signed command must have been appended to the target inbox stream.
	streamKey := receiver.streamKey("node-a", "inc-a")
	entries, err := receiver.client.XRange(ctx, streamKey, "-", "+").Result()
	require.NoError(t, err)
	found := false
	for _, entry := range entries {
		payload, ok := entry.Values[clusterCommandStreamPayloadField].(string)
		require.True(t, ok, "stream entries must carry the %q field", clusterCommandStreamPayloadField)
		if strings.Contains(payload, `"CommandID":"stream-transport"`) {
			found = true
			require.Contains(t, payload, `"Signature":"`, "the command must be signed before XADD")
		}
	}
	require.True(t, found, "the signed command must be XADDed to the target inbox stream")

	// No pub/sub message may travel on a request channel; the reply is the
	// only published payload of the round trip.
	drainCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	seenReply := false
	for {
		msg, err := pubsub.ReceiveMessage(drainCtx)
		if err != nil {
			break
		}
		require.NotContains(t, msg.Channel, "cmd:req:", "requests must not be published")
		if strings.HasPrefix(msg.Channel, clusterCommandReplyPrefix) {
			seenReply = true
		}
	}
	require.True(t, seenReply, "the reply must still be delivered over Pub/Sub")
}

// TestClusterCommandBus_AcksProcessedCommands verifies that once a command
// has been handled, its stream entry is XACKed: the inbox group's pending
// list no longer holds it.
func TestClusterCommandBus_AcksProcessedCommands(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	result, err := sender.SendCommand(ctx, testClusterCommand("ack-me", "node-a", "inc-a"))
	require.NoError(t, err)
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, result.Status)

	streamKey := receiver.streamKey("node-a", "inc-a")
	require.Eventually(t, func() bool {
		pending, err := receiver.client.XPending(ctx, streamKey, clusterCommandGroupName).Result()
		return err == nil && pending.Count == 0
	}, 2*time.Second, 10*time.Millisecond, "a processed command must be XACKed")
}

// TestClusterCommandBus_HMACRejectStillAcks verifies that an HMAC-rejected
// entry is XACKed too: no handler run, no dedupe state key, and the poison
// entry never leaves the pending list again (XAUTOCLAIM does not redeliver
// it).
func TestClusterCommandBus_HMACRejectStillAcks(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	metrics := metrics.NewMetrics(prometheus.NewRegistry())
	receiver.SetMetrics(metrics)

	var handledCount atomic.Int32
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		handledCount.Add(1)
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	rogue := testClusterCommand("reject-ack", "node-a", "inc-a") // no Signature
	addRawCommand(t, redisCfg, receiver, rogue)

	streamKey := receiver.streamKey("node-a", "inc-a")
	require.Eventually(t, func() bool {
		pending, err := receiver.client.XPending(ctx, streamKey, clusterCommandGroupName).Result()
		return err == nil && pending.Count == 0
	}, 5*time.Second, 10*time.Millisecond, "an HMAC-rejected entry must still be XACKed")

	require.EqualValues(t, 0, handledCount.Load(), "a rejected command must never run the handler")
	exists, err := receiver.client.Exists(ctx, receiver.commandStateKey("reject-ack")).Result()
	require.NoError(t, err)
	require.Zero(t, exists, "a rejected command must not create a dedupe state key")
	require.Equal(t, float64(1), testutil.ToFloat64(metrics.ClusterCommandHMACRejects.WithLabelValues("missing")))

	// The ACKed poison entry is gone from the pending list, so even a forced
	// XAUTOCLAIM pass must not redeliver it to any handler.
	claimed, _, err := receiver.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   streamKey,
		Group:    clusterCommandGroupName,
		Consumer: "probe",
		MinIdle:  0,
		Start:    "0-0",
	}).Result()
	require.NoError(t, err)
	require.Empty(t, claimed)
	require.EqualValues(t, 0, handledCount.Load(), "an ACKed poison entry must not be redelivered")
}

// TestClusterCommandBus_RedeliversPendingAfterCrash verifies at-least-once
// delivery: an entry delivered to a consumer that crashes before XACK is
// pulled back by XAUTOCLAIM (min idle = claim lease TTL) and handled once;
// a duplicate redelivery of the same command id hits dedupe instead of
// re-running the handler.
func TestClusterCommandBus_RedeliversPendingAfterCrash(t *testing.T) {
	originalLeaseTTL := clusterCommandClaimLeaseTTL
	originalBlock := clusterCommandReadBlockTimeout
	clusterCommandClaimLeaseTTL = 200 * time.Millisecond
	clusterCommandReadBlockTimeout = 50 * time.Millisecond
	t.Cleanup(func() {
		clusterCommandClaimLeaseTTL = originalLeaseTTL
		clusterCommandReadBlockTimeout = originalBlock
	})

	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	metrics := metrics.NewMetrics(prometheus.NewRegistry())
	receiver.SetMetrics(metrics)

	var handledCount atomic.Int32
	receiver.SetHandler(func(context.Context, *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		handledCount.Add(1)
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})

	client := newRedisClient(NewOptions(redisCfg))
	defer func() { _ = client.Close() }()
	streamKey := receiver.streamKey("node-a", "inc-a")
	require.NoError(t, client.XGroupCreateMkStream(ctx, streamKey, clusterCommandGroupName, "0").Err())

	// A properly signed command is delivered to a consumer that crashes
	// before XACK (never ACKed, stays pending).
	cmd := testClusterCommand("crash-redeliver", "node-a", "inc-a")
	cmd.IssuedAt = time.Now()
	require.NoError(t, clusterhmac.SignCommand(testClusterCommandBusKey, cmd))
	payload, err := json.Marshal(cmd)
	require.NoError(t, err)
	_, err = client.XAdd(ctx, &redis.XAddArgs{
		Stream: streamKey,
		Values: map[string]any{clusterCommandStreamPayloadField: string(payload)},
	}).Result()
	require.NoError(t, err)
	readCtx, readCancel := context.WithTimeout(ctx, 2*time.Second)
	streams, err := client.XReadGroup(readCtx, &redis.XReadGroupArgs{
		Group:    clusterCommandGroupName,
		Consumer: "crashed-consumer",
		Streams:  []string{streamKey, ">"},
		Count:    1,
		Block:    time.Second,
	}).Result()
	readCancel()
	require.NoError(t, err)
	require.Len(t, streams, 1)
	require.Len(t, streams[0].Messages, 1)
	// No XACK: the consumer is "dead" now.

	// The bus takes over: XAUTOCLAIM transfers the pending entry to this
	// incarnation's consumer and handles it exactly once.
	receiver.start(t, ctx)
	require.Eventually(t, func() bool { return handledCount.Load() == 1 },
		10*time.Second, 20*time.Millisecond, "the pending entry must be redelivered via XAUTOCLAIM")

	// A duplicate delivery of the same command id hits the terminal dedupe
	// state instead of re-running the handler.
	_, err = client.XAdd(ctx, &redis.XAddArgs{
		Stream: streamKey,
		Values: map[string]any{clusterCommandStreamPayloadField: string(payload)},
	}).Result()
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(metrics.ClusterCommandDedupeHits) >= 1
	}, 10*time.Second, 20*time.Millisecond, "the duplicate delivery must hit dedupe")
	require.EqualValues(t, 1, handledCount.Load(), "handler business logic must run at most once")
}

// TestClusterCommandBus_HoldsOnlyItsStableReplySubscription verifies the
// S1M-15 reply model (transfer of the pre-S1M-15
// TestClusterCommandBus_NoRequestPubSubSubscription, whose per-command
// short-lived reply subscriptions this change replaced): a started bus holds
// exactly ONE Pub/Sub subscription — its own stable reply channel
// (reply:{incarnation}); requests still use the inbox stream, never Pub/Sub.
func TestClusterCommandBus_HoldsOnlyItsStableReplySubscription(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	receiver.start(t, ctx)

	require.Eventually(t, func() bool {
		channels, err := receiver.client.PubSubChannels(ctx, clusterCommandReplyPrefix+"*").Result()
		return err == nil && len(channels) == 1 && channels[0] == receiver.replyChannel()
	}, 2*time.Second, 10*time.Millisecond,
		"a started bus must hold exactly its own stable reply subscription")
}

// TestClusterCommandBus_ReplyChannelMetadataIsStablePerSender pins the
// S1M-15 wire contract: SendCommand stamps cmd.Metadata[reply_channel] with
// the sender's stable channel (prefix + its incarnation) — the same value on
// every command, so the replying side's PUBLISH target is per-node, not
// per-command UUID.
func TestClusterCommandBus_ReplyChannelMetadataIsStablePerSender(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")

	var replyChannels struct {
		mu       sync.Mutex
		observed []string
	}
	receiver.SetHandler(func(_ context.Context, cmd *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		replyChannels.mu.Lock()
		replyChannels.observed = append(replyChannels.observed, cmd.Metadata[clusterCommandReplyKey])
		replyChannels.mu.Unlock()
		return &cluster.ClusterCommandResult{Status: cluster.ClusterCommandStatusSucceeded}, nil
	})
	receiver.start(t, ctx)

	for _, id := range []string{"stable-reply-1", "stable-reply-2"} {
		result, err := sender.SendCommand(ctx, testClusterCommand(id, "node-a", "inc-a"))
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, cluster.ClusterCommandStatusSucceeded, result.Status)
	}

	replyChannels.mu.Lock()
	defer replyChannels.mu.Unlock()
	require.Len(t, replyChannels.observed, 2)
	require.Equal(t, sender.replyChannel(), replyChannels.observed[0],
		"the reply channel must be the sender's stable channel")
	require.Equal(t, sender.replyChannel(), replyChannels.observed[1],
		"every command from one sender must carry the SAME stable reply channel")
	require.Equal(t, clusterCommandReplyPrefix+"inc-b", replyChannels.observed[0],
		"the stable channel is the reply prefix + the sender's incarnation")
}

// TestClusterCommandBus_ConcurrentCommandsRouteTheirOwnResults verifies the
// dispatcher under parallelism: N concurrent SendCommand callers each get
// the terminal result of their OWN command (command_id routing through the
// pending table, design §3.3:290-292).
func TestClusterCommandBus_ConcurrentCommandsRouteTheirOwnResults(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	receiver := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")
	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")

	receiver.SetHandler(func(_ context.Context, cmd *cluster.ClusterCommand) (*cluster.ClusterCommandResult, error) {
		return &cluster.ClusterCommandResult{
			Status:   cluster.ClusterCommandStatusSucceeded,
			Metadata: map[string]string{"echo": cmd.SessionID},
		}, nil
	})
	receiver.start(t, ctx)

	const n = 8
	results := make([]*cluster.ClusterCommandResult, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], errs[i] = sender.SendCommand(ctx, testClusterCommand(fmt.Sprintf("concurrent-%d", i), "node-a", "inc-a"))
		}(i)
	}
	wg.Wait()

	for i := 0; i < n; i++ {
		require.NoError(t, errs[i], "command %d must succeed", i)
		require.NotNil(t, results[i])
		require.Equal(t, cluster.ClusterCommandStatusSucceeded, results[i].Status)
		require.Equal(t, "sess-concurrent-"+strconv.Itoa(i), results[i].Metadata["echo"],
			"command %d must receive its own result, not another command's", i)
	}
}

// TestClusterCommandBus_LinkLostResolvesPendingCommands verifies the S1M-15
// disconnect semantics (design §3.3:290-292): when the stable reply link
// breaks, every in-flight command resolves immediately through the stored
// terminal state — unknown_final_state when none was persisted — instead of
// hanging until the command deadline.
func TestClusterCommandBus_LinkLostResolvesPendingCommands(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")
	senderMetrics := metrics.NewMetrics(prometheus.NewRegistry())
	sender.SetMetrics(senderMetrics)
	// A live target lease so the send passes the alive pre-check, but no
	// receiver: nothing will ever publish a reply for this command.
	registerTestNodeLease(t, sender.redisClusterCommandBus, "node-a", "inc-a")

	resultCh := make(chan *cluster.ClusterCommandResult, 1)
	errCh := make(chan error, 1)
	go func() {
		result, err := sender.SendCommand(ctx, testClusterCommand("link-lost-inflight", "node-a", "inc-a"))
		resultCh <- result
		errCh <- err
	}()

	// Wait until the command is registered in the pending table, then break
	// the reply link (the client stays open, so the resolution can read the
	// stored state).
	require.Eventually(t, func() bool {
		sender.pendingMu.Lock()
		defer sender.pendingMu.Unlock()
		return len(sender.pending) == 1
	}, 2*time.Second, 10*time.Millisecond, "the command must be pending before the link breaks")

	sender.stopReplyLink()

	select {
	case err := <-errCh:
		require.NoError(t, err)
		result := <-resultCh
		require.NotNil(t, result)
		require.Equal(t, cluster.ClusterCommandStatusUnknownFinalState, result.Status,
			"a link break with no stored terminal state must resolve as unknown_final_state")
		require.Equal(t, "UNKNOWN_FINAL_STATE", result.ErrorCode)
	case <-time.After(2 * time.Second):
		t.Fatal("the in-flight command must resolve when the reply link breaks, not hang")
	}
	require.Equal(t, float64(1), testutil.ToFloat64(senderMetrics.ClusterCommandUnknownFinalState))
}

// TestClusterCommandBus_ShutdownTerminatesPendingCommands verifies the
// lifecycle contract (design §3.3:290-292): a bus Shutdown resolves in-flight
// commands instead of leaving their senders blocked — the exact final state
// may race the client close (unknown_final_state or a transport error), but
// the sender must never hang.
func TestClusterCommandBus_ShutdownTerminatesPendingCommands(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	sender := newTestClusterCommandBus(t, redisCfg, "node-b", "inc-b")
	registerTestNodeLease(t, sender.redisClusterCommandBus, "node-a", "inc-a")

	resultCh := make(chan *cluster.ClusterCommandResult, 1)
	errCh := make(chan error, 1)
	go func() {
		result, err := sender.SendCommand(ctx, testClusterCommand("shutdown-inflight", "node-a", "inc-a"))
		resultCh <- result
		errCh <- err
	}()

	require.Eventually(t, func() bool {
		sender.pendingMu.Lock()
		defer sender.pendingMu.Unlock()
		return len(sender.pending) == 1
	}, 2*time.Second, 10*time.Millisecond, "the command must be pending before shutdown")

	require.NoError(t, sender.Shutdown(context.Background()))

	select {
	case <-resultCh:
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown must resolve in-flight commands, not leave senders blocked")
	}
}

// TestClusterCommandBus_StateKeyResultsAreVerified pins the P1-8 fix: the
// command state key is writable by anyone with Redis access, so a stored
// terminal result must carry the handler's HMAC and every read path must
// verify it. Before the fix the blob was stored unsigned and the dedupe-hit
// and timeout-fallback reads returned it verbatim — a forged "succeeded"
// verdict reached waiting senders despite the wire replies being verified.
func TestClusterCommandBus_StateKeyResultsAreVerified(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	bus := newTestClusterCommandBus(t, redisCfg, "node-a", "inc-a")

	stored := &cluster.ClusterCommandResult{
		CommandID:     "state-verify",
		SessionID:     "sess-state-verify",
		NodeID:        "node-a",
		IncarnationID: "inc-a",
		Status:        cluster.ClusterCommandStatusSucceeded,
	}
	require.NoError(t, bus.storeCommandResult(ctx, stored))

	// The honest read: the signed terminal result comes back intact.
	got, err := bus.loadCommandResult(ctx, "state-verify")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, cluster.ClusterCommandStatusSucceeded, got.Status)

	// Tamper: overwrite the state key with a forged verdict (no signature —
	// exactly what a Redis-writing attacker can produce).
	forged := &cluster.ClusterCommandResult{
		CommandID: "state-verify",
		NodeID:    "node-a",
		Status:    cluster.ClusterCommandStatusSucceeded,
	}
	encoded, err := json.Marshal(forged)
	require.NoError(t, err)
	require.NoError(t, bus.client.Set(ctx, bus.commandStateKey("state-verify"), encoded, time.Minute).Err())

	got, err = bus.loadCommandResult(ctx, "state-verify")
	require.NoError(t, err)
	require.Nil(t, got, "a forged terminal state must be treated as absent")

	// The timeout fallback resolves to the honest unknown_final_state —
	// never to the forged verdict.
	result, err := bus.resolveTimedOutCommand(context.Background(), testClusterCommand("state-verify", "node-a", "inc-a"))
	require.NoError(t, err)
	require.Equal(t, cluster.ClusterCommandStatusUnknownFinalState, result.Status)
}
