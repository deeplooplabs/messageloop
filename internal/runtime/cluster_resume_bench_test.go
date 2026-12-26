package runtime_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	clusterpkg "github.com/deeplooplabs/messageloop/internal/cluster"
	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/redistest"
	"github.com/deeplooplabs/messageloop/internal/runtime"
	"github.com/deeplooplabs/messageloop/internal/session"
	wire "github.com/deeplooplabs/messageloop/internal/wire"
	"github.com/deeplooplabs/messageloop/pkg/redisbroker"
	shared "github.com/deeplooplabs/messageloop/protocol"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// requireResumeBenchRedis mirrors requireClusterRedis for benchmarks: fast
// absence detection, redistest.SkipOrFatal semantics (skip without Redis,
// fail when MESSAGELOOP_TEST_REDIS_REQUIRED is set) and a flushed DB before
// and after the run.
func requireResumeBenchRedis(b *testing.B, db int) config.RedisConfig {
	b.Helper()

	redisAddr := os.Getenv("MESSAGELOOP_TEST_REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "127.0.0.1:6379"
	}
	redisPassword := os.Getenv("MESSAGELOOP_TEST_REDIS_PASSWORD")
	if redisPassword == "" {
		redisPassword = os.Getenv("REDIS_PASSWORD")
	}

	redisCfg := config.RedisConfig{
		Addr:         redisAddr,
		Password:     redisPassword,
		DB:           db,
		DialTimeout:  "2s",
		ReadTimeout:  "2s",
		WriteTimeout: "2s",
	}
	client := redis.NewClient(&redis.Options{
		Addr:     redisCfg.Addr,
		Password: redisCfg.Password,
		DB:       redisCfg.DB,
		// Fast absence detection: with the default retry policy a local
		// connection-refused burns ~1.7s of backoff before the suite can skip.
		DialTimeout: 200 * time.Millisecond,
		MaxRetries:  -1,
	})
	b.Cleanup(func() { _ = client.Close() })

	pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		redistest.SkipOrFatal(b, "cluster resume benchmark", err)
	}
	require.NoError(b, client.FlushDB(pingCtx).Err())
	b.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_ = client.FlushDB(cleanupCtx).Err()
	})
	return redisCfg
}

// newBenchClusterRedisNode mirrors newClusterRedisTestNodeWithConfig for
// benchmarks: a Redis-backed cluster node with authentication required
// (takeover/resume is only allowed for authenticated connects).
func newBenchClusterRedisNode(b *testing.B, parent context.Context, redisCfg config.RedisConfig, nodeID string) *runtime.Node {
	b.Helper()

	node := runtime.NewNode(&config.Server{RequireAuth: true})
	node.SetBroker(redisbroker.New(redisCfg))
	node.SetPresenceStore(redisbroker.NewPresenceStore(redisCfg))

	// The redis session directory allocates the node epoch (KD-K27); the
	// first NewCluster only exists to resolve the incarnation used to wire
	// the bus / lease manager below.
	clusterDeps := runtime.ClusterDependencies{}
	clusterDeps.SessionDirectory = redisbroker.NewSessionDirectory(redisCfg)

	cluster, err := runtime.NewCluster(clusterpkg.ClusterOptions{Enabled: true, NodeID: nodeID, Backend: "redis"}, runtime.ClusterDependencies{
		SessionDirectory: clusterDeps.SessionDirectory,
	})
	require.NoError(b, err)

	clusterDeps.CommandBus = redisbroker.NewClusterCommandBus(redisCfg, cluster.NodeID(), cluster.IncarnationID(), testClusterHMACKey)
	clusterDeps.QueryStore = redisbroker.NewClusterQueryStore(redisCfg, cluster.NodeID(), cluster.IncarnationID())
	clusterDeps.NodeLeaseManager = runtime.NewClusterNodeLeaseManager(clusterDeps.SessionDirectory, runtime.ClusterNodeLeaseManagerConfig{
		NodeID:        cluster.NodeID(),
		IncarnationID: cluster.IncarnationID(),
	})
	clusterDeps.Repairer = runtime.NewClusterRepairer(node, clusterDeps.SessionDirectory, clusterDeps.QueryStore, runtime.ClusterRepairerConfig{Interval: 200 * time.Millisecond, MembershipInterval: 200 * time.Millisecond})
	clusterDeps.CommandBus.SetHandler(node.ClusterCommandHandler())

	cluster, err = runtime.NewCluster(clusterpkg.ClusterOptions{
		Enabled:       true,
		NodeID:        cluster.NodeID(),
		Backend:       cluster.Backend(),
		IncarnationID: cluster.IncarnationID(),
	}, clusterDeps)
	require.NoError(b, err)
	node.SetCluster(cluster)

	ctx, cancel := context.WithCancel(parent)
	b.Cleanup(func() {
		cancel()
		node.Shutdown()
	})
	require.NoError(b, node.Run(ctx))
	return node
}

// benchResumeConnected scans one transport's captured frames for the bare
// Connected envelope the resume path sends, asserting it carries Resumed for
// the taken-over session (untimed: it only guards the benchmark from quietly
// measuring failed resumes).
func benchResumeConnected(b *testing.B, t *integrationCapturingTransport, sessionID string) {
	b.Helper()
	var connected *clientpb.Connected
	for _, data := range t.messagesSnapshot() {
		var msg clientpb.OutboundMessage
		require.NoError(b, shared.JSONMarshaler{}.Unmarshal(data, &msg))
		if got := msg.GetConnected(); got != nil {
			connected = got
			break
		}
	}
	require.NotNil(b, connected, "the resume must send a Connected envelope")
	require.True(b, connected.Resumed)
	require.Equal(b, sessionID, connected.SessionId)
}

// BenchmarkResumeRemote measures the cross-node remote resume path end to
// end — lease read, owner check, compare-and-swap claim, takeover command to
// the old owner, subscription restore — for a session carrying 1 / 10 / 50
// subscriptions (design 2026-12-26 §5.3). The fixture follows
// TestClusterRedis_RemoteResumeTakeover: two Redis-backed nodes sharing a
// directory, a session connected and subscribed on node A, then resumed by
// session id on node B.
//
// Only node B's HandleMessage(connect) runs inside the timer. Setup and the
// per-iteration cleanup (close both ends, delete the lease and snapshot so
// b.N iterations do not pile Redis keys) run with the timer stopped.
func BenchmarkResumeRemote(b *testing.B) {
	redisCfg := requireResumeBenchRedis(b, clusterRedisIntegrationDB)
	ctx := context.Background()

	for _, subs := range []int{1, 10, 50} {
		b.Run(fmt.Sprintf("subs=%d", subs), func(b *testing.B) {
			nodeA := newBenchClusterRedisNode(b, ctx, redisCfg, "bench-a")
			nodeB := newBenchClusterRedisNode(b, ctx, redisCfg, "bench-b")

			authA := &integrationAuthProxy{userID: "bench-user"}
			authB := &integrationAuthProxy{userID: "bench-user"}
			require.NoError(b, nodeA.AddProxy(authA, "", session.SystemMethodAuthenticate))
			require.NoError(b, nodeB.AddProxy(authB, "", session.SystemMethodAuthenticate))

			directory := redisbroker.NewSessionDirectory(redisCfg)
			b.Cleanup(func() { _ = directory.Shutdown(ctx) })

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				// --- setup (untimed): session on node A with `subs` channels.
				b.StopTimer()
				oldTransport := &integrationCapturingTransport{}
				oldClient, _, err := runtime.NewClient(ctx, nodeA, oldTransport, shared.JSONMarshaler{})
				require.NoError(b, err)

				connectMsg := &clientpb.InboundMessage{
					Id: "bench-connect",
					Envelope: &clientpb.InboundMessage_Connect{
						Connect: &clientpb.Connect{Version: "2.0.0", ClientId: "bench-old", Token: "token"},
					},
				}
				require.NoError(b, oldClient.HandleMessage(ctx, connectMsg))
				oldSessionID := oldClient.SessionID()

				subscriptions := make([]*clientpb.Subscription, subs)
				for k := 0; k < subs; k++ {
					// The subscribe rides the client dispatch path, so every
					// channel must live under the session's namespace to pass
					// the central precheck. Unique per iteration so restore
					// always hydrates fresh state.
					subscriptions[k] = &clientpb.Subscription{
						Channel: fmt.Sprintf("%s:bench-resume-%s-%d", clusterIntegrationNamespace, uuid.NewString(), k),
					}
				}
				require.NoError(b, oldClient.HandleMessage(ctx, &clientpb.InboundMessage{
					Id: "bench-subscribe",
					Envelope: &clientpb.InboundMessage_Subscribe{
						Subscribe: &clientpb.Subscribe{Subscriptions: subscriptions},
					},
				}))

				newTransport := &integrationCapturingTransport{}
				newClientB, _, err := runtime.NewClient(ctx, nodeB, newTransport, shared.JSONMarshaler{})
				require.NoError(b, err)

				// --- timed: the full remote resume path on node B.
				b.StartTimer()
				require.NoError(b, newClientB.HandleMessage(ctx, &clientpb.InboundMessage{
					Id: "bench-resume",
					Envelope: &clientpb.InboundMessage_Connect{
						Connect: &clientpb.Connect{Version: "2.0.0", ClientId: "bench-new", Token: "token", SessionId: oldSessionID},
					},
				}))
				b.StopTimer()

				// --- verify + cleanup (untimed): prevent b.N iterations from
				// piling Redis keys and hub state.
				benchResumeConnected(b, newTransport, oldSessionID)
				require.Equal(b, oldSessionID, newClientB.SessionID())

				require.NoError(b, newClientB.Close(wire.Disconnect{Code: 3000, Reason: "resume bench cleanup"}))
				require.NoError(b, oldClient.Close(wire.Disconnect{Code: 3000, Reason: "resume bench cleanup"}))
				require.NoError(b, directory.DeleteSessionLease(ctx, oldSessionID))
				require.NoError(b, directory.DeleteSessionSnapshot(ctx, oldSessionID))
			}
		})
	}
}
