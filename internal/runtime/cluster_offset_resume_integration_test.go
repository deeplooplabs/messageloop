package runtime_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"strconv"

	clusterpkg "github.com/deeplooplabs/messageloop/internal/cluster"
	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/runtime"
	"github.com/deeplooplabs/messageloop/internal/session"
	"github.com/deeplooplabs/messageloop/internal/stream"
	"github.com/deeplooplabs/messageloop/pkg/redisbroker"
	shared "github.com/deeplooplabs/messageloop/protocol"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// clusterOffsetResumeDB is this file's dedicated Redis DB, outside the 8-15
// range the other suites use.
const clusterOffsetResumeDB = 6

// offsetFlushBoundary is the offsets-HASH flush interval the test node runs
// at: short enough that the flush lands inside a normal Eventually budget.
const offsetFlushBoundary = 100 * time.Millisecond

// newOffsetFlushTestNode is newClusterRedisTestNodeWithConfig with a short
// cluster.offset_flush_interval: the periodic flush (S1M-13 写入面二) must be
// configured BEFORE Node.Run wires the loop (全链路注入).
func newOffsetFlushTestNode(t *testing.T, parent context.Context, redisCfg config.RedisConfig, nodeID string, flushInterval time.Duration) *runtime.Node {
	t.Helper()

	node := runtime.NewNode(&config.Server{RequireAuth: true})
	node.SetBroker(redisbroker.New(redisCfg))
	node.SetPresenceStore(redisbroker.NewPresenceStore(redisCfg))
	node.SetOffsetFlushInterval(flushInterval)
	require.Equal(t, flushInterval, node.OffsetFlushInterval(),
		"the injected offset_flush_interval must be observable")

	sessionDirectory := redisbroker.NewSessionDirectory(redisCfg)
	first, err := runtime.NewCluster(clusterpkg.ClusterOptions{Enabled: true, NodeID: nodeID, Backend: "redis"}, runtime.ClusterDependencies{
		SessionDirectory: sessionDirectory,
	})
	require.NoError(t, err)

	deps := runtime.ClusterDependencies{SessionDirectory: sessionDirectory}
	deps.CommandBus = redisbroker.NewClusterCommandBus(redisCfg, first.NodeID(), first.IncarnationID(), testClusterHMACKey)
	deps.QueryStore = redisbroker.NewClusterQueryStore(redisCfg, first.NodeID(), first.IncarnationID())
	deps.NodeLeaseManager = runtime.NewClusterNodeLeaseManager(sessionDirectory, runtime.ClusterNodeLeaseManagerConfig{
		NodeID:        first.NodeID(),
		IncarnationID: first.IncarnationID(),
	})
	deps.Repairer = runtime.NewClusterRepairer(node, sessionDirectory, deps.QueryStore, runtime.ClusterRepairerConfig{
		Interval:           200 * time.Millisecond,
		MembershipInterval: 200 * time.Millisecond,
	})
	deps.CommandBus.SetHandler(node.ClusterCommandHandler())

	clusterRuntime, err := runtime.NewCluster(clusterpkg.ClusterOptions{
		Enabled:       true,
		NodeID:        first.NodeID(),
		Backend:       first.Backend(),
		IncarnationID: first.IncarnationID(),
	}, deps)
	require.NoError(t, err)
	node.SetCluster(clusterRuntime)

	ctx, cancel := context.WithCancel(parent)
	t.Cleanup(func() {
		cancel()
		node.Shutdown()
	})
	require.NoError(t, node.Run(ctx))
	return node
}

// decodeOutbound decodes one captured frame.
func decodeOutbound(t *testing.T, data []byte) *clientpb.OutboundMessage {
	t.Helper()
	msg := &clientpb.OutboundMessage{}
	require.NoError(t, (shared.JSONMarshaler{}).Unmarshal(data, msg))
	return msg
}

// TestClusterRedis_OffsetFlushDrivesResumeCheckpoint is the Redis integration
// leg of S1M-13 (design §3.2 resume 检查点): a session whose snapshot carries
// no ChannelOffsets (subscribed before anything was delivered) is resumed
// cross-node from the persisted offsets HASH — H of max(S,H,C) — with the
// checkpoint at H, never skipped and never replayed from the beginning.
func TestClusterRedis_OffsetFlushDrivesResumeCheckpoint(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterOffsetResumeDB)
	ctx := context.Background()

	nodeA := newOffsetFlushTestNode(t, ctx, redisCfg, "offset-flush-a", offsetFlushBoundary)
	nodeB := newOffsetFlushTestNode(t, ctx, redisCfg, "offset-flush-b", 0)

	authA := &integrationAuthProxy{userID: "offset-user"}
	authB := &integrationAuthProxy{userID: "offset-user"}
	require.NoError(t, nodeA.AddProxy(authA, "", session.SystemMethodAuthenticate))
	require.NoError(t, nodeB.AddProxy(authB, "", session.SystemMethodAuthenticate))

	oldTransport := &integrationCapturingTransport{}
	oldClient, _, err := runtime.NewClient(ctx, nodeA, oldTransport, shared.JSONMarshaler{})
	require.NoError(t, err)

	connectMsg := &clientpb.InboundMessage{
		Id: "connect-old",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{Version: "2.0.0", ClientId: "client-old", Token: "token"},
		},
	}
	require.NoError(t, oldClient.HandleMessage(ctx, connectMsg))
	oldSessionID := oldClient.SessionID()

	channel := clusterIntegrationNamespace + ":offset-resume-" + uuid.NewString()
	require.NoError(t, oldClient.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "subscribe-old",
		Envelope: &clientpb.InboundMessage_Subscribe{
			Subscribe: &clientpb.Subscribe{Subscriptions: []*clientpb.Subscription{{Channel: channel}}},
		},
	}))

	// Deliver two publications; the hub records Max Written offset =
	// secondOffset (Redis broker offsets are packed ms<<20|seq values, so
	// the exact numbers come from Publish's return).
	var firstOffset, secondOffset uint64
	for i := 0; i < 2; i++ {
		offset, err := nodeA.Publish(channel, &stream.Publication{Payload: []byte("m"), Kind: stream.PayloadKindText})
		require.NoError(t, err)
		require.NotZero(t, offset, "a persistent publish must carry an offset")
		if i == 0 {
			firstOffset = offset
		} else {
			secondOffset = offset
		}
	}
	require.Greater(t, secondOffset, firstOffset)
	require.Eventually(t, func() bool {
		sub, ok := nodeA.Hub().LookupSubscriber(channel, oldClient)
		return ok && sub.DeliveredOffset == secondOffset
	}, 5*time.Second, 20*time.Millisecond, "nodeA must deliver both publications")

	// The periodic flush persists H=secondOffset (S is absent: the snapshot
	// was written at subscribe time, before any delivery).
	offsetsKey := "ml:cluster:session:offsets:" + oldSessionID
	admin := redis.NewClient(&redis.Options{Addr: redisCfg.Addr, Password: redisCfg.Password, DB: redisCfg.DB})
	t.Cleanup(func() { _ = admin.Close() })
	require.Eventually(t, func() bool {
		stored, err := admin.HGetAll(ctx, offsetsKey).Result()
		return err == nil && stored[channel] == strconv.FormatUint(secondOffset, 10)
	}, 5*time.Second, 20*time.Millisecond, "the flush loop must persist H into the offsets HASH")

	// The snapshot confirms S is absent for the channel (subscribe-time
	// write, no delivery yet).
	directory := redisbroker.NewSessionDirectory(redisCfg)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })
	storedSnapshot, err := directory.GetSessionSnapshot(ctx, oldSessionID)
	require.NoError(t, err)
	require.NotNil(t, storedSnapshot)
	require.NotContains(t, storedSnapshot.ChannelOffsets, channel,
		"the fixture requires S to be absent: the snapshot predates the deliveries")

	// Cross-node resume with NO client cursor: C is absent too, so H=2 is
	// the only existing value of max(S,H,C) — the checkpoint must be H=2.
	newTransport := &integrationCapturingTransport{}
	newClient, _, err := runtime.NewClient(ctx, nodeB, newTransport, shared.JSONMarshaler{})
	require.NoError(t, err)
	require.NoError(t, newClient.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-new",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{Version: "2.0.0", ClientId: "client-new", Token: "token", SessionId: oldSessionID},
		},
	}))
	require.Eventually(t, func() bool {
		return nodeA.Hub().LookupSession(oldSessionID) == nil
	}, 5*time.Second, 50*time.Millisecond, "the takeover must fence the old attachment")

	// The RecoverComplete for the channel must NOT be a skip (H existed) and
	// must echo the H checkpoint (2) — not unset, not 0.
	require.Eventually(t, func() bool {
		for _, data := range newTransport.messagesSnapshot() {
			rc := decodeOutbound(t, data).GetRecoverComplete()
			if rc != nil && rc.GetChannel() == channel {
				return rc.GetError() == nil &&
					rc.GetPosition() != nil &&
					rc.GetPosition().Offset != nil
			}
		}
		return false
	}, 5*time.Second, 50*time.Millisecond, "the resume must run recovery (not skip) because H exists")

	var replayed []uint64
	var complete *clientpb.RecoverComplete
	for _, data := range newTransport.messagesSnapshot() {
		msg := decodeOutbound(t, data)
		if pub := msg.GetPublication(); pub != nil && len(pub.GetMessages()) > 0 {
			m := pub.GetMessages()[0]
			if m.GetReplay() && m.GetPosition() != nil && m.GetPosition().Offset != nil {
				replayed = append(replayed, m.GetPosition().GetOffset())
			}
		}
		if rc := msg.GetRecoverComplete(); rc != nil && rc.GetChannel() == channel {
			complete = rc
		}
	}
	require.NotNil(t, complete)
	assert.Empty(t, replayed, "history ends at H: nothing beyond H may replay (and the confirmed offsets must not repeat)")
	require.NotNil(t, complete.GetPosition().Offset)
	assert.Equal(t, secondOffset, complete.GetPosition().GetOffset(),
		"the echoed checkpoint must be H (max over S absent, H present, C absent)")

	// Continuity: a live publication lands on the resumed attachment with the
	// next offset — no gap, no replay.
	liveOffset, err := nodeB.Publish(channel, &stream.Publication{Payload: []byte("m3"), Kind: stream.PayloadKindText})
	require.NoError(t, err)
	require.Greater(t, liveOffset, secondOffset)
	require.Eventually(t, func() bool {
		for _, data := range newTransport.messagesSnapshot() {
			pub := decodeOutbound(t, data).GetPublication()
			if pub == nil || len(pub.GetMessages()) == 0 {
				continue
			}
			m := pub.GetMessages()[0]
			if !m.GetReplay() && m.GetPosition() != nil && m.GetPosition().Offset != nil {
				return m.GetPosition().GetOffset() == liveOffset
			}
		}
		return false
	}, 5*time.Second, 20*time.Millisecond, "the resumed session must receive the live publication")
}
