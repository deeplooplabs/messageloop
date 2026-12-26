package runtime_test

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/runtime"
	"github.com/deeplooplabs/messageloop/internal/session"
	"github.com/deeplooplabs/messageloop/pkg/redisbroker"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// clusterPresenceReadRepairTestDB isolates the S1M-12 presence read-repair
// integration scenario from the other Redis-backed suites (0-7 block; 4 is
// the S1M-16 live-bus sharding DB, 5 the offsets-hash DB, 8 the death
// cleanup DB).
const clusterPresenceReadRepairTestDB = 7

// TestClusterRedis_PresenceOwnerDeathReadRepair drives the S1M-12 TTL-less
// presence model over real Redis (design §3.2:226-232): a live owner's member
// is never pruned — not even by repeated reads while the membership view may
// lag; once the owner's node dies (view drops it, conclusive node-lease GET
// confirms), the next read on a peer filters the member, read-repairs it away
// through presenceRemoveScript, and synthesizes the leave the observer
// receives. No orphan member remains afterwards.
//
// The leave asserted here can only come from the read repair: the three-phase
// death cleanup's presence sweep fires at T0 + presence_grace (default 60s),
// far beyond this test's runtime.
func TestClusterRedis_PresenceOwnerDeathReadRepair(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterPresenceReadRepairTestDB)
	parent := context.Background()

	deathCtx, cancelDeath := context.WithCancel(parent)
	defer cancelDeath()
	nodeA := newClusterRedisTestNodeWithConfig(t, deathCtx, redisCfg, "rr-a", &config.Server{RequireAuth: true})
	nodeB := newClusterRedisTestNodeWithConfig(t, parent, redisCfg, "rr-b", &config.Server{RequireAuth: true})
	require.NoError(t, nodeA.AddProxy(&takeoverAuthProxy{userID: "rr-user"}, "", session.SystemMethodAuthenticate))
	require.NoError(t, nodeB.AddProxy(&takeoverAuthProxy{userID: "rr-user"}, "", session.SystemMethodAuthenticate))

	admin := redis.NewClient(&redis.Options{Addr: redisCfg.Addr, Password: redisCfg.Password, DB: redisCfg.DB})
	t.Cleanup(func() { _ = admin.Close() })
	leaseKeyA := redisbroker.NewOptions(redisCfg).ClusterNodePrefix + "rr-a:" + nodeA.ClusterIncarnationID()

	channel := takeoverRaceNamespace + ":rr-room"
	// The presence key layout is stable (presence_redis.go): member:ch:sid +
	// idx:ch under the presence prefix. The store type is unexported, so the
	// assertion client composes the keys from the options like the death
	// cleanup test composes the lease keys.
	presencePrefix := redisbroker.NewOptions(redisCfg).PresencePrefix

	// The doomed member lives on node-a; the observer watches from node-b.
	doomedTransport := newTakeoverTransport(false)
	doomed, closeDoomed := connectRaceClient(t, deathCtx, nodeA, doomedTransport, runtime.JSONMarshaler{}, "", "rr-doomed")
	defer func() { _ = closeDoomed() }()
	doomedSessionID := doomed.SessionID()
	subscribeRaceClient(t, deathCtx, doomed, channel)

	obsTransport := newTakeoverTransport(false)
	obs, closeObs := connectRaceClient(t, parent, nodeB, obsTransport, runtime.JSONMarshaler{}, "", "rr-obs")
	defer func() { _ = closeObs() }()
	subscribeRaceClient(t, parent, obs, channel)

	memberKey := presencePrefix + "member:" + channel + ":" + doomedSessionID
	indexKey := presencePrefix + "idx:" + channel

	// While node-a is alive the member must be visible through node-b —
	// whether node-b's membership view already covers node-a or still lags
	// (the conclusive GET vetoes a lagging view) — and repeated reads must
	// never prune it: an owner-alive member is never repaired. (The channel
	// also holds the observer's own record, ownered by node-b itself.)
	require.Eventually(t, func() bool {
		present, err := nodeB.Presence(parent, channel)
		return err == nil && present[doomedSessionID] != nil
	}, 5*time.Second, 20*time.Millisecond, "the live owner's member must be visible from the peer")
	for i := 0; i < 5; i++ {
		_, err := nodeB.Presence(parent, channel)
		require.NoError(t, err)
		exists, err := admin.Exists(parent, memberKey).Result()
		require.NoError(t, err)
		require.Equal(t, int64(1), exists,
			"repeated reads must never prune an owner-alive member")
	}

	// --- node-a dies: renewals stop, the lease key is gone ---
	cancelDeath()
	require.NoError(t, admin.Del(parent, leaseKeyA).Err())

	// The peer's membership view drops node-a within one beat (200ms in the
	// test helper) and the conclusive GET confirms the death, so the next
	// read filters the member and read-repairs it away.
	require.Eventually(t, func() bool {
		present, err := nodeB.Presence(parent, channel)
		return err == nil && present[doomedSessionID] == nil
	}, 15*time.Second, 50*time.Millisecond,
		"the dead owner's member must be filtered and read-repaired away")

	// No orphan state remains: member key gone, index drained by
	// presenceRemoveScript.
	exists, err := admin.Exists(parent, memberKey).Result()
	require.NoError(t, err)
	require.Zero(t, exists, "the read repair must delete the dead owner's member key")
	indexMembers, err := admin.SMembers(parent, indexKey).Result()
	require.NoError(t, err)
	require.NotContains(t, indexMembers, doomedSessionID,
		"the read repair must prune the dead member from the channel index")

	// The observer received the synthetic leave (gen-ordered fan-out path is
	// unchanged — only the trigger moved from TTL evaporation to owner death).
	require.Eventually(t, func() bool {
		for _, data := range obsTransport.messagesSnapshot() {
			outbound := &clientpb.OutboundMessage{}
			if (runtime.JSONMarshaler{}).Unmarshal(data, outbound) != nil {
				continue
			}
			event := outbound.GetPresenceEvent()
			if event != nil && event.GetInfo().GetSessionId() == doomedSessionID &&
				event.GetAction() == runtime.PresenceActionLeave {
				return true
			}
		}
		return false
	}, 10*time.Second, 50*time.Millisecond,
		"the read repair must synthesize the dead session's leave for covered subscribers")

	// The observer's own presence is untouched.
	present, err := nodeB.Presence(parent, channel)
	require.NoError(t, err)
	require.NotContains(t, present, doomedSessionID)
}
