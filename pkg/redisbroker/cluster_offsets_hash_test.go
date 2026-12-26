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

// clusterOffsetsHashTestDB is this file's dedicated Redis DB (outside the
// 8-15 range the other suites use).
const clusterOffsetsHashTestDB = 5

func requireOffsetsHashRedis(t *testing.T) (config.RedisConfig, *redis.Client) {
	t.Helper()

	redisCfg := config.RedisConfig{
		Addr:     firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_ADDR"), "127.0.0.1:6379"),
		Password: firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_PASSWORD"), os.Getenv("REDIS_PASSWORD")),
		DB:       clusterOffsetsHashTestDB,
	}
	admin := redis.NewClient(&redis.Options{
		Addr:        redisCfg.Addr,
		Password:    redisCfg.Password,
		DB:          redisCfg.DB,
		DialTimeout: 200 * time.Millisecond,
		MaxRetries:  -1,
	})
	pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := admin.Ping(pingCtx).Err(); err != nil {
		redistest.SkipOrFatal(t, "session offsets HASH tests", err)
	}
	require.NoError(t, admin.FlushDB(context.Background()).Err())
	t.Cleanup(func() {
		_ = admin.FlushDB(context.Background()).Err()
		_ = admin.Close()
	})
	return redisCfg, admin
}

// TestSessionDirectory_WriteSessionOffsets drives the offsets HASH write face
// (SessionOffsetWriter, S1M-13, design §3.2 快照与偏移): non-zero entries
// HSET into ml:cluster:session:offsets:{sid}, zero/empty channels are
// omitted, the TTL is set and refreshed by later writes, and an empty map
// writes nothing.
func TestSessionDirectory_WriteSessionOffsets(t *testing.T) {
	redisCfg, admin := requireOffsetsHashRedis(t)
	ctx := context.Background()
	directory := NewSessionDirectory(redisCfg).(*redisSessionDirectory)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })
	key := directory.sessionOffsetsKey("offsets-w-1")

	// Empty map: nothing is written, the key never exists.
	require.NoError(t, directory.WriteSessionOffsets(ctx, "offsets-w-1", map[string]uint64{}, time.Hour))
	exists, err := admin.Exists(ctx, key).Result()
	require.NoError(t, err)
	assert.Zero(t, exists, "an empty offsets map must not create the key")

	// A real write: non-zero entries land, the zero one is omitted, the TTL
	// is set.
	require.NoError(t, directory.WriteSessionOffsets(ctx, "offsets-w-1", map[string]uint64{
		"chat.1": 42,
		"chat.2": 7,
		"":       9,
		"chat.3": 0,
	}, time.Hour))
	stored, err := admin.HGetAll(ctx, key).Result()
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"chat.1": "42", "chat.2": "7"}, stored,
		"only non-zero, non-empty channels must be persisted")

	pttl, err := admin.PTTL(ctx, key).Result()
	require.NoError(t, err)
	assert.Greater(t, pttl, time.Minute, "the write must set the TTL")

	// A later write refreshes the TTL and merges fields (HSET semantics).
	require.NoError(t, directory.WriteSessionOffsets(ctx, "offsets-w-1", map[string]uint64{
		"chat.1": 50,
		"chat.4": 1,
	}, 2*time.Hour))
	stored, err = admin.HGetAll(ctx, key).Result()
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"chat.1": "50", "chat.2": "7", "chat.4": "1"}, stored)
	pttl, err = admin.PTTL(ctx, key).Result()
	require.NoError(t, err)
	assert.Greater(t, pttl, 90*time.Minute, "every write refreshes the TTL")

	// An all-zero write still refreshes nothing and writes nothing.
	require.NoError(t, directory.WriteSessionOffsets(ctx, "offsets-w-1", map[string]uint64{"chat.9": 0}, time.Hour))
	stored, err = admin.HGetAll(ctx, key).Result()
	require.NoError(t, err)
	assert.Len(t, stored, 3, "zero-valued entries never land")
}

// TestSessionDirectory_GetSessionResumeState drives the fused resume read
// (SessionResumeStateGetter, S1M-13): lease + snapshot + offsets HASH in one
// round trip with per-value nil semantics — an absent record is nil, an
// absent offsets HASH is a nil map, and present values decode exactly.
func TestSessionDirectory_GetSessionResumeState(t *testing.T) {
	redisCfg, _ := requireOffsetsHashRedis(t)
	ctx := context.Background()
	directory := NewSessionDirectory(redisCfg).(*redisSessionDirectory)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })

	// Everything absent: three nils.
	lease, snapshot, offsets, err := directory.GetSessionResumeState(ctx, "offsets-r-1")
	require.NoError(t, err)
	assert.Nil(t, lease)
	assert.Nil(t, snapshot)
	assert.Nil(t, offsets)

	// Lease + snapshot only: offsets read as nil (H missing is safe).
	ttl := time.Hour
	require.NoError(t, directory.PutSessionSnapshot(ctx, &cluster.ClusterSessionSnapshot{
		SessionID:     "offsets-r-1",
		UserID:        "user-1",
		Subscriptions: []cluster.ClusterSubscriptionSnapshot{{Channel: "chat.1"}},
	}, ttl))
	sampleLease := &cluster.ClusterSessionLease{
		SessionID:     "offsets-r-1",
		NodeID:        "node-a",
		IncarnationID: "inc-1",
		LeaseVersion:  3,
		UserID:        "user-1",
	}
	ok, err := directory.CompareAndSwapSessionLease(ctx, nil, sampleLease, 0)
	require.NoError(t, err)
	require.True(t, ok)

	lease, snapshot, offsets, err = directory.GetSessionResumeState(ctx, "offsets-r-1")
	require.NoError(t, err)
	require.NotNil(t, lease)
	assert.Equal(t, "node-a", lease.NodeID)
	assert.Equal(t, uint64(3), lease.LeaseVersion)
	require.NotNil(t, snapshot)
	assert.Equal(t, "offsets-r-1", snapshot.SessionID)
	assert.Nil(t, offsets, "an absent offsets HASH must read as nil, not an empty map")
	assert.Nil(t, snapshot.FlushedOffsets, "the persisted snapshot blob carries no transient field")

	// Offsets land: the fused read surfaces them for the recovery path.
	require.NoError(t, directory.WriteSessionOffsets(ctx, "offsets-r-1", map[string]uint64{
		"chat.1": 11,
		"chat.2": 5,
	}, ttl))
	lease, snapshot, offsets, err = directory.GetSessionResumeState(ctx, "offsets-r-1")
	require.NoError(t, err)
	require.NotNil(t, lease)
	require.NotNil(t, snapshot)
	assert.Equal(t, map[string]uint64{"chat.1": 11, "chat.2": 5}, offsets)

	// The offsets HASH survives independently of the snapshot: delete the
	// snapshot and the fused read still returns lease + offsets (nil
	// snapshot) with the same per-value semantics.
	require.NoError(t, directory.DeleteSessionSnapshot(ctx, "offsets-r-1"))
	_, snapshot, offsets, err = directory.GetSessionResumeState(ctx, "offsets-r-1")
	require.NoError(t, err)
	assert.Nil(t, snapshot)
	assert.NotNil(t, offsets)
}

// TestSessionDirectory_OffsetsReleasedWithSession re-runs the release-script
// DEL against a write-face-persisted HASH (S1M-13 §6: release DEL 断言复跑):
// the owner-exact release removes lease, snapshot AND offsets in one step.
func TestSessionDirectory_OffsetsReleasedWithSession(t *testing.T) {
	redisCfg, admin := requireOffsetsHashRedis(t)
	ctx := context.Background()
	directory := NewSessionDirectory(redisCfg).(*redisSessionDirectory)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })

	sid := "offsets-release-1"
	owner := cluster.ClusterNodeProjection{NodeID: "node-a", IncarnationID: "inc-1"}
	lease := &cluster.ClusterSessionLease{SessionID: sid, NodeID: "node-a", IncarnationID: "inc-1", LeaseVersion: 1}
	ok, err := directory.CompareAndSwapSessionLease(ctx, nil, lease, 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, directory.PutSessionSnapshot(ctx, &cluster.ClusterSessionSnapshot{SessionID: sid}, time.Hour))
	require.NoError(t, directory.WriteSessionOffsets(ctx, sid, map[string]uint64{"chat.1": 9}, time.Hour))

	// A foreign owner releases nothing.
	released, err := directory.ReleaseSessionState(ctx, sid, cluster.ClusterNodeProjection{NodeID: "node-b", IncarnationID: "inc-2"}, "", "")
	require.NoError(t, err)
	assert.False(t, released)
	exists, err := admin.Exists(ctx, directory.sessionOffsetsKey(sid)).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), exists, "a refused release must not touch the offsets HASH")

	// The owner releases everything, offsets included.
	released, err = directory.ReleaseSessionState(ctx, sid, owner, "", "")
	require.NoError(t, err)
	assert.True(t, released)
	exists, err = admin.Exists(ctx, directory.sessionLeaseKey(sid), directory.sessionSnapshotKey(sid), directory.sessionOffsetsKey(sid)).Result()
	require.NoError(t, err)
	assert.Zero(t, exists, "the release must DEL the lease, the snapshot and the offsets HASH")
}
