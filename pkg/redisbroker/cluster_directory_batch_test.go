package redisbroker

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/cluster"
	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/redistest"
)

// clusterDirectoryBatchTestDB isolates the session-directory batch-read test
// (S1M-03) from the other Redis-backed suites (12 command bus, 14/15 runtime).
const clusterDirectoryBatchTestDB = 13

// TestSessionDirectory_GetSessionLeasesMGET drives the
// SessionLeaseBatchGetter implementation against Redis (S1M-03): one MGET
// resolves many leases positionally aligned, absent leases come back nil, and
// the returned leases match what the per-session GetSessionLease reads.
func TestSessionDirectory_GetSessionLeasesMGET(t *testing.T) {
	redisCfg := config.RedisConfig{
		Addr:     firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_ADDR"), "127.0.0.1:6379"),
		Password: firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_PASSWORD"), os.Getenv("REDIS_PASSWORD")),
		DB:       clusterDirectoryBatchTestDB,
	}

	probe := redis.NewClient(&redis.Options{
		Addr:        redisCfg.Addr,
		Password:    redisCfg.Password,
		DB:          redisCfg.DB,
		DialTimeout: 200 * time.Millisecond,
		MaxRetries:  -1,
	})
	pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := probe.Ping(pingCtx).Err(); err != nil {
		redistest.SkipOrFatal(t, "session directory batch-read test", err)
	}
	require.NoError(t, probe.FlushDB(context.Background()).Err())
	t.Cleanup(func() {
		_ = probe.FlushDB(context.Background()).Err()
	})
	_ = probe.Close()

	directory := NewSessionDirectory(redisCfg)
	t.Cleanup(func() {
		_ = directory.Shutdown(context.Background())
	})

	// The batch getter is the optional extension the expansion asserts for.
	batch, ok := directory.(cluster.SessionLeaseBatchGetter)
	require.True(t, ok, "the redis directory must implement SessionLeaseBatchGetter")

	ctx := context.Background()
	lease := func(sid, user string) *cluster.ClusterSessionLease {
		return &cluster.ClusterSessionLease{
			SessionID:     sid,
			NodeID:        "node-a",
			IncarnationID: "inc-a",
			UserID:        user,
			Namespace:     "dev",
			LeaseVersion:  1,
			ExpiresAt:     time.Now().Add(time.Minute),
		}
	}
	for _, l := range []*cluster.ClusterSessionLease{lease("sess-1", "U"), lease("sess-3", "U")} {
		won, err := directory.CompareAndSwapSessionLease(ctx, nil, l, time.Minute)
		require.NoError(t, err)
		require.True(t, won)
	}

	leases, err := batch.GetSessionLeases(ctx, []string{"sess-1", "sess-2", "sess-3", "sess-4"})
	require.NoError(t, err)
	require.Len(t, leases, 4, "positionally aligned with the input")
	require.NotNil(t, leases[0])
	require.Equal(t, "sess-1", leases[0].SessionID)
	require.Equal(t, "U", leases[0].UserID)
	require.Nil(t, leases[1], "absent leases are nil at their position")
	require.NotNil(t, leases[2])
	require.Equal(t, "sess-3", leases[2].SessionID)
	require.Nil(t, leases[3])

	// Per-session reads agree with the batch result.
	for i, sid := range []string{"sess-1", "sess-2", "sess-3", "sess-4"} {
		single, err := directory.GetSessionLease(ctx, sid)
		require.NoError(t, err)
		if leases[i] == nil {
			require.Nil(t, single, sid)
			continue
		}
		require.NotNil(t, single)
		require.Equal(t, leases[i].SessionID, single.SessionID)
	}

	// An empty input returns an empty result; empty IDs resolve to nil
	// instead of addressing an empty-string key.
	empty, err := batch.GetSessionLeases(ctx, nil)
	require.NoError(t, err)
	require.Empty(t, empty)
	withEmpty, err := batch.GetSessionLeases(ctx, []string{"sess-1", ""})
	require.NoError(t, err)
	require.NotNil(t, withEmpty[0])
	require.Nil(t, withEmpty[1])
}
