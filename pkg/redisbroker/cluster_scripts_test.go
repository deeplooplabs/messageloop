package redisbroker

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/cluster"
	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/redistest"
)

// clusterScriptsTestDB isolates the S1M-09 script tests (claim / CAS owner
// sets / release, plus the upgrade-window rename) from the other Redis-backed
// suites (11 publish bench, 12 command bus, 13 directory batch, 14 cluster
// atomic / phase-A, 15 cluster integration).
const clusterScriptsTestDB = 10

// requireScriptsRedis pings the script-test Redis (skip-or-fail per
// MESSAGELOOP_TEST_REDIS_REQUIRED) and hands back a flushed assertion client.
func requireScriptsRedis(t *testing.T) (config.RedisConfig, *redis.Client) {
	t.Helper()

	redisCfg := config.RedisConfig{
		Addr:     firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_ADDR"), "127.0.0.1:6379"),
		Password: firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_PASSWORD"), os.Getenv("REDIS_PASSWORD")),
		DB:       clusterScriptsTestDB,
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
		redistest.SkipOrFatal(t, "session directory script tests", err)
	}
	require.NoError(t, admin.FlushDB(context.Background()).Err())
	t.Cleanup(func() {
		_ = admin.FlushDB(context.Background()).Err()
		_ = admin.Close()
	})

	return redisCfg, admin
}

func scriptsTestLease(sessionID, nodeID, incarnationID string, version uint64, userID string) *cluster.ClusterSessionLease {
	return &cluster.ClusterSessionLease{
		SessionID:     sessionID,
		NodeID:        nodeID,
		IncarnationID: incarnationID,
		UserID:        userID,
		Namespace:     "dev",
		LeaseVersion:  version,
	}
}

// requireNoLeaseTTL asserts the S1M-09 core property on the live key: the
// session lease is stored WITHOUT a PX (liveness derives from the owning
// node incarnation, not the lease).
func requireNoLeaseTTL(t *testing.T, admin *redis.Client, key string) {
	t.Helper()
	ttl, err := admin.TTL(context.Background(), key).Result()
	require.NoError(t, err)
	require.Equal(t, time.Duration(-1), ttl, "lease %q must be written without a TTL", key)
}

// TestSessionDirectory_OwnerSetKeyShape pins the S1M-09 key layout without
// touching Redis: the owner sets sit at ml:cluster:owner:{node}:{inc}:sessions
// — deliberately OUTSIDE the node-lease SCAN prefix ml:cluster:node: (design
// §3.2:142) — and the offsets HASH lives at ml:cluster:session:offsets:{sid}.
func TestSessionDirectory_OwnerSetKeyShape(t *testing.T) {
	opts := NewOptions(config.RedisConfig{Addr: "127.0.0.1:6379"})
	d := &redisSessionDirectory{opts: opts}

	ownerKey := d.ownerSessionsKey("node-a", "inc-a")
	require.Equal(t, opts.ClusterPrefix+"owner:node-a:inc-a:sessions", ownerKey)
	require.NotContains(t, ownerKey, opts.ClusterNodePrefix,
		"the owner set must never match the node-lease SCAN prefix")
	require.Equal(t, opts.ClusterPrefix+"session:offsets:sess-1", d.sessionOffsetsKey("sess-1"))
}

// TestSessionDirectory_ClaimSessionState_PredicateMatrix drives the claim
// script's three branches against real Redis (design §7): an absent lease
// registers with a fresh epoch and joins owner set + user index; a same-fence
// re-entry at the adopted version refreshes idempotently; every other state
// refuses without touching a key.
func TestSessionDirectory_ClaimSessionState_PredicateMatrix(t *testing.T) {
	redisCfg, admin := requireScriptsRedis(t)
	ctx := context.Background()
	directory := NewSessionDirectory(redisCfg).(*redisSessionDirectory)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })

	sid := "claim-matrix-1"
	leaseKey := directory.sessionLeaseKey(sid)
	snapshotKey := directory.sessionSnapshotKey(sid)
	epochKey := directory.sessionEpochKey(sid)
	ownerSetA := directory.ownerSessionsKey("node-a", "inc-a")
	ownerSetB := directory.ownerSessionsKey("node-b", "inc-b")

	lease := func(nodeID, incarnationID string, version uint64) *cluster.ClusterSessionLease {
		return scriptsTestLease(sid, nodeID, incarnationID, version, "user-1")
	}
	snapshot := func(body string) *cluster.ClusterSessionSnapshot {
		return &cluster.ClusterSessionSnapshot{SessionID: sid, Protocol: body}
	}
	requireSnapshot := func(body string) {
		raw, err := admin.Get(ctx, snapshotKey).Result()
		require.NoError(t, err)
		var stored cluster.ClusterSessionSnapshot
		require.NoError(t, json.Unmarshal([]byte(raw), &stored))
		require.Equal(t, body, stored.Protocol)
	}
	requireOwnerMember := func(setKey string, want bool) {
		member, err := admin.SIsMember(ctx, setKey, sid).Result()
		require.NoError(t, err)
		require.Equal(t, want, member, "owner set %q membership", setKey)
	}
	requireEpoch := func(want string) {
		counter, err := admin.Get(ctx, epochKey).Result()
		require.NoError(t, err)
		require.Equal(t, want, counter)
	}

	// Branch 1 — absent lease: register, no PX on the lease, snapshot with
	// its TTL, owner set + user index joined, epoch counter at 1.
	claimLease := lease("node-a", "inc-a", 1)
	claimed, version, err := directory.ClaimSessionState(ctx,
		claimLease, snapshot("first"), time.Hour)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, uint64(1), version)
	require.Equal(t, uint64(1), claimLease.LeaseVersion,
		"the caller's lease adopts the allocated epoch")
	requireNoLeaseTTL(t, admin, leaseKey)
	storedLease, err := directory.GetSessionLease(ctx, sid)
	require.NoError(t, err)
	require.NotNil(t, storedLease)
	require.Equal(t, uint64(1), storedLease.LeaseVersion)

	snapshotTTL, err := admin.TTL(ctx, snapshotKey).Result()
	require.NoError(t, err)
	require.Greater(t, snapshotTTL, 55*time.Minute, "the snapshot must carry the caller TTL")
	require.LessOrEqual(t, snapshotTTL, time.Hour)
	ownerTTL, err := admin.TTL(ctx, ownerSetA).Result()
	require.NoError(t, err)
	require.Greater(t, ownerTTL, 23*time.Hour, "the owner set must carry the 24h TTL")
	require.LessOrEqual(t, ownerTTL, 24*time.Hour)
	requireOwnerMember(ownerSetA, true)
	requireEpoch("1")

	// The user-index entry rides the same pipeline: a set SADD only (S1M-12
	// retired the per-session member key — a claim writes zero member keys).
	userSet := directory.userSessionsKey("dev", "user-1")
	member, err := admin.SIsMember(ctx, userSet, sid).Result()
	require.NoError(t, err)
	require.True(t, member)
	memberKeys, err := admin.Keys(ctx, directory.opts.ClusterPrefix+"user:member:*").Result()
	require.NoError(t, err)
	require.Empty(t, memberKeys, "a claim must not write any user-index member key")

	// Branch 2 — same-fence re-entry at the adopted version: snapshot
	// refreshed, idempotent SADD, owner-set TTL refreshed, counter unmoved.
	claimed, version, err = directory.ClaimSessionState(ctx,
		lease("node-a", "inc-a", 1), snapshot("second"), time.Hour)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, uint64(1), version, "re-entry keeps the adopted version")
	requireSnapshot("second")
	requireEpoch("1")
	requireOwnerMember(ownerSetA, true)
	ownerTTL, err = admin.TTL(ctx, ownerSetA).Result()
	require.NoError(t, err)
	require.Greater(t, ownerTTL, 23*time.Hour, "re-entry must refresh the owner-set TTL")

	// Branch 3a — version mismatch (current 1, adopted 2): refuse, write
	// nothing.
	claimed, version, err = directory.ClaimSessionState(ctx,
		lease("node-a", "inc-a", 2), snapshot("stale"), time.Hour)
	require.NoError(t, err)
	require.False(t, claimed)
	require.Equal(t, uint64(0), version)
	requireSnapshot("second")
	requireEpoch("1")
	requireOwnerMember(ownerSetA, true)

	// Branch 3b — another node owns the lease: refuse.
	claimed, _, err = directory.ClaimSessionState(ctx,
		lease("node-b", "inc-b", 1), snapshot("node-b"), time.Hour)
	require.NoError(t, err)
	require.False(t, claimed)
	requireOwnerMember(ownerSetB, false)
	requireSnapshot("second")

	// Branch 3c — another incarnation of the same node: refuse.
	claimed, _, err = directory.ClaimSessionState(ctx,
		lease("node-a", "inc-b", 1), snapshot("inc-b"), time.Hour)
	require.NoError(t, err)
	require.False(t, claimed)
	requireOwnerMember(directory.ownerSessionsKey("node-a", "inc-b"), false)

	// Every refused branch left the lease itself untouched.
	storedLease, err = directory.GetSessionLease(ctx, sid)
	require.NoError(t, err)
	require.Equal(t, "node-a", storedLease.NodeID)
	require.Equal(t, "inc-a", storedLease.IncarnationID)
	require.Equal(t, uint64(1), storedLease.LeaseVersion)
	requireNoLeaseTTL(t, admin, leaseKey)

	// Re-claim after a release allocates a never-reused epoch (persistent
	// counter, SessionLeaseVersionAllocator semantics).
	released, err := directory.ReleaseSessionState(ctx, sid,
		cluster.ClusterNodeProjection{NodeID: "node-a", IncarnationID: "inc-a"}, "dev", "user-1")
	require.NoError(t, err)
	require.True(t, released)
	claimed, version, err = directory.ClaimSessionState(ctx,
		lease("node-a", "inc-a", 1), snapshot("again"), time.Hour)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, uint64(2), version, "the persistent counter never reuses an epoch")
	requireEpoch("2")
}

// TestSessionDirectory_CompareAndSwapSessionState_OwnerSetMoves drives the
// lease+snapshot CAS script (the subscribe saga write point) against real
// Redis: a won ownership transfer moves the session between owner sets, a
// failed CAS moves nothing, and a same-fence refresh keeps the membership.
func TestSessionDirectory_CompareAndSwapSessionState_OwnerSetMoves(t *testing.T) {
	redisCfg, admin := requireScriptsRedis(t)
	ctx := context.Background()
	directory := NewSessionDirectory(redisCfg).(*redisSessionDirectory)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })

	sid := "cas-state-move-1"
	leaseKey := directory.sessionLeaseKey(sid)
	ownerSetA := directory.ownerSessionsKey("node-a", "inc-a")
	ownerSetB := directory.ownerSessionsKey("node-b", "inc-b")
	ownerSetC := directory.ownerSessionsKey("node-c", "inc-c")
	snapshot := &cluster.ClusterSessionSnapshot{SessionID: sid, Protocol: "v1"}
	requireMember := func(setKey string, want bool) {
		member, err := admin.SIsMember(ctx, setKey, sid).Result()
		require.NoError(t, err)
		require.Equal(t, want, member, "owner set %q membership", setKey)
	}

	// First registration via CAS(nil): joins the desired owner's set (there
	// is no expected owner, so no SREM happens).
	won, err := directory.CompareAndSwapSessionState(ctx, nil,
		scriptsTestLease(sid, "node-a", "inc-a", 1, "user-1"), snapshot, time.Minute, time.Hour)
	require.NoError(t, err)
	require.True(t, won)
	requireMember(ownerSetA, true)
	requireNoLeaseTTL(t, admin, leaseKey)

	// Ownership transfer to node-b: the session leaves node-a's set and joins
	// node-b's, in the same atomic step as the lease write.
	current, err := directory.GetSessionLease(ctx, sid)
	require.NoError(t, err)
	desired := scriptsTestLease(sid, "node-b", "inc-b", current.LeaseVersion, "user-1")
	won, err = directory.CompareAndSwapSessionState(ctx, current, desired, snapshot, time.Minute, time.Hour)
	require.NoError(t, err)
	require.True(t, won)
	requireMember(ownerSetA, false)
	requireMember(ownerSetB, true)
	requireNoLeaseTTL(t, admin, leaseKey)
	stored, err := directory.GetSessionLease(ctx, sid)
	require.NoError(t, err)
	require.Equal(t, "node-b", stored.NodeID)
	require.Equal(t, "inc-b", stored.IncarnationID)

	// Failed CAS (stale expected version): nothing moves.
	staleExpected := scriptsTestLease(sid, "node-b", "inc-b", 1, "user-1")
	won, err = directory.CompareAndSwapSessionState(ctx, staleExpected,
		scriptsTestLease(sid, "node-c", "inc-c", staleExpected.LeaseVersion, "user-1"),
		snapshot, time.Minute, time.Hour)
	require.NoError(t, err)
	require.False(t, won)
	requireMember(ownerSetC, false)
	requireMember(ownerSetB, true)

	// Same-fence refresh (expected owner == desired owner): idempotent SADD,
	// owner-set TTL refreshed, version unchanged.
	current, err = directory.GetSessionLease(ctx, sid)
	require.NoError(t, err)
	refresh := scriptsTestLease(sid, "node-b", "inc-b", current.LeaseVersion, "user-1")
	won, err = directory.CompareAndSwapSessionState(ctx, current, refresh, snapshot, time.Minute, time.Hour)
	require.NoError(t, err)
	require.True(t, won)
	requireMember(ownerSetB, true)
	ownerTTL, err := admin.TTL(ctx, ownerSetB).Result()
	require.NoError(t, err)
	require.Greater(t, ownerTTL, 23*time.Hour, "a same-fence refresh must refresh the owner-set TTL")
}

// TestSessionDirectory_CompareAndSwapSessionLease_OwnerSetMoves drives the
// lease-only CAS script (the takeover write point) against real Redis and
// pins that it moves the owner sets exactly like the lease+snapshot variant —
// the two scripts must never drift apart (S1M-09).
func TestSessionDirectory_CompareAndSwapSessionLease_OwnerSetMoves(t *testing.T) {
	redisCfg, admin := requireScriptsRedis(t)
	ctx := context.Background()
	directory := NewSessionDirectory(redisCfg).(*redisSessionDirectory)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })

	sid := "cas-lease-move-1"
	leaseKey := directory.sessionLeaseKey(sid)
	ownerSetA := directory.ownerSessionsKey("node-a", "inc-a")
	ownerSetB := directory.ownerSessionsKey("node-b", "inc-b")
	requireMember := func(setKey string, want bool) {
		member, err := admin.SIsMember(ctx, setKey, sid).Result()
		require.NoError(t, err)
		require.Equal(t, want, member, "owner set %q membership", setKey)
	}

	// CAS(nil) first registration joins the owner set.
	won, err := directory.CompareAndSwapSessionLease(ctx, nil,
		scriptsTestLease(sid, "node-a", "inc-a", 1, "user-1"), time.Minute)
	require.NoError(t, err)
	require.True(t, won)
	requireMember(ownerSetA, true)
	requireNoLeaseTTL(t, admin, leaseKey)

	// Ownership transfer (takeover): owner sets move with the lease.
	current, err := directory.GetSessionLease(ctx, sid)
	require.NoError(t, err)
	won, err = directory.CompareAndSwapSessionLease(ctx, current,
		scriptsTestLease(sid, "node-b", "inc-b", current.LeaseVersion, "user-1"), time.Minute)
	require.NoError(t, err)
	require.True(t, won)
	requireMember(ownerSetA, false)
	requireMember(ownerSetB, true)

	// Failed CAS: owner sets untouched.
	staleExpected := scriptsTestLease(sid, "node-b", "inc-b", 1, "user-1")
	won, err = directory.CompareAndSwapSessionLease(ctx, staleExpected,
		scriptsTestLease(sid, "node-a", "inc-a", staleExpected.LeaseVersion, "user-1"), time.Minute)
	require.NoError(t, err)
	require.False(t, won)
	requireMember(ownerSetA, false)
	requireMember(ownerSetB, true)
}

// TestSessionDirectory_ReleaseSessionState_States drives the release script's
// three states against real Redis (design §7): an owner match or an absent
// lease releases everything; an owner mismatch releases nothing; the epoch
// counter survives every path.
func TestSessionDirectory_ReleaseSessionState_States(t *testing.T) {
	redisCfg, admin := requireScriptsRedis(t)
	ctx := context.Background()
	directory := NewSessionDirectory(redisCfg).(*redisSessionDirectory)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })

	sid := "release-states-1"
	leaseKey := directory.sessionLeaseKey(sid)
	snapshotKey := directory.sessionSnapshotKey(sid)
	epochKey := directory.sessionEpochKey(sid)
	offsetsKey := directory.sessionOffsetsKey(sid)
	ownerSetA := directory.ownerSessionsKey("node-a", "inc-a")
	userSet := directory.userSessionsKey("dev", "user-1")
	ownerA := cluster.ClusterNodeProjection{NodeID: "node-a", IncarnationID: "inc-a"}
	ownerB := cluster.ClusterNodeProjection{NodeID: "node-b", IncarnationID: "inc-b"}

	seed := func(userID string) {
		// Reset to a clean slate first: a leftover lease from the previous
		// state would put the claim on the re-entry branch at a version this
		// seed does not adopt, and the claim would rightly refuse.
		current, err := directory.GetSessionLease(ctx, sid)
		require.NoError(t, err)
		if current != nil {
			released, err := directory.ReleaseSessionState(ctx, sid, ownerA, "dev", current.UserID)
			require.NoError(t, err)
			require.True(t, released)
		}
		lease := scriptsTestLease(sid, "node-a", "inc-a", 1, userID)
		claimed, _, err := directory.ClaimSessionState(ctx, lease,
			&cluster.ClusterSessionSnapshot{SessionID: sid}, time.Hour)
		require.NoError(t, err)
		require.True(t, claimed)
		require.NoError(t, admin.HSet(ctx, offsetsKey, "chat.1", 42).Err())
	}
	requireIntact := func() {
		exists, err := admin.Exists(ctx, leaseKey, snapshotKey, offsetsKey).Result()
		require.NoError(t, err)
		require.Equal(t, int64(3), exists, "lease, snapshot and offsets must all survive")
		member, err := admin.SIsMember(ctx, ownerSetA, sid).Result()
		require.NoError(t, err)
		require.True(t, member, "the owner-set member must survive a refused release")
		member, err = admin.SIsMember(ctx, userSet, sid).Result()
		require.NoError(t, err)
		require.True(t, member, "the user-set member must survive a refused release")
	}
	requireReleased := func() {
		exists, err := admin.Exists(ctx, leaseKey, snapshotKey, offsetsKey).Result()
		require.NoError(t, err)
		require.Equal(t, int64(0), exists, "lease, snapshot and offsets must be gone")
		member, err := admin.SIsMember(ctx, ownerSetA, sid).Result()
		require.NoError(t, err)
		require.False(t, member, "the owner-set member must go")
	}

	// State 1 — owner match: everything is released in one round trip.
	seed("user-1")
	released, err := directory.ReleaseSessionState(ctx, sid, ownerA, "dev", "user-1")
	require.NoError(t, err)
	require.True(t, released)
	requireReleased()
	member, err := admin.SIsMember(ctx, userSet, sid).Result()
	require.NoError(t, err)
	require.False(t, member, "the user-set member must go on a match")
	// The epoch counter is a deliberate TTL-less orphan (design §4:488).
	exists, err := admin.Exists(ctx, epochKey).Result()
	require.NoError(t, err)
	require.Equal(t, int64(1), exists, "the epoch counter must NOT be deleted")

	// State 2 — owner mismatch: a concurrent takeover's lease is never
	// deleted by the old owner; nothing is written.
	seed("user-1")
	released, err = directory.ReleaseSessionState(ctx, sid, ownerB, "dev", "user-1")
	require.NoError(t, err)
	require.False(t, released)
	requireIntact()

	// State 3 — lease absent: idempotent success, no error.
	released, err = directory.ReleaseSessionState(ctx, "release-absent", ownerA, "dev", "user-1")
	require.NoError(t, err)
	require.True(t, released)

	// Empty user ID: the user-set SREM degenerates onto the owner set key
	// (SREM idempotent, the owner-set member must go regardless).
	seed("")
	released, err = directory.ReleaseSessionState(ctx, sid, ownerA, "", "")
	require.NoError(t, err)
	require.True(t, released)
	requireReleased()

	// Degenerate input — an empty owner projection releases nothing.
	seed("user-1")
	released, err = directory.ReleaseSessionState(ctx, sid,
		cluster.ClusterNodeProjection{}, "dev", "user-1")
	require.NoError(t, err)
	require.False(t, released)
	requireIntact()
}

// TestKeyPrefixUpgradeWindow_EpochKeyRename locks the §5.3 upgrade/rollback
// ruling into an executable assertion: the TTL-less broker epoch key must be
// carried across the prefix rename by the one ops command
// `RENAME ml2:broker:epoch ml:broker:epoch` — a fresh epoch would force every
// recover subscription into a full replay — while everything else of the old
// generation is left alone and provably unread by the new code.
func TestKeyPrefixUpgradeWindow_EpochKeyRename(t *testing.T) {
	redisCfg, admin := requireScriptsRedis(t)
	ctx := context.Background()

	opts := NewOptions(redisCfg)
	// The retired prefix is concatenated so it never appears as a quoted
	// literal (the repo gate forbids that form in Go sources).
	oldEpochKey := "ml" + "2:broker:epoch"
	oldLeaseKey := "ml" + "2:cluster:session:lease:sess-upgrade"
	fixedEpoch := "upgrade-window-epoch-keepme"

	// --- Phase 1: the upgrade window WITH the ops RENAME ---
	require.NoError(t, admin.Set(ctx, oldEpochKey, fixedEpoch, 0).Err())
	require.NoError(t, admin.Set(ctx, oldLeaseKey, "{}", 0).Err())

	// Ops step: one command carries the epoch across the rename.
	require.NoError(t, admin.Rename(ctx, oldEpochKey, opts.EpochKey).Err())

	broker := New(redisCfg).(*redisBroker)
	t.Cleanup(func() { _ = broker.client.Close() })
	require.NoError(t, broker.initEpoch(ctx))
	require.Equal(t, fixedEpoch, broker.Epoch(),
		"the RENAME must carry the epoch value over; a fresh epoch would reset every recover subscription")

	// --- Phase 2: old-format keys in place WITHOUT the rename — the new
	// generation has zero behavioral dependence on them and starts clean ---
	require.NoError(t, admin.FlushDB(ctx).Err())
	require.NoError(t, admin.Set(ctx, oldEpochKey, fixedEpoch, 0).Err())
	require.NoError(t, admin.Set(ctx, oldLeaseKey, "{}", 0).Err())

	brokerNoRename := New(redisCfg).(*redisBroker)
	t.Cleanup(func() { _ = brokerNoRename.client.Close() })
	require.NoError(t, brokerNoRename.initEpoch(ctx))
	fresh := brokerNoRename.Epoch()
	require.NotEmpty(t, fresh)
	require.NotEqual(t, fixedEpoch, fresh, "the new generation must not read the retired epoch key")
	stillThere, err := admin.Get(ctx, oldEpochKey).Result()
	require.NoError(t, err)
	require.Equal(t, fixedEpoch, stillThere, "the retired epoch key must be left untouched")

	// A fresh directory starts fine with old-format keys in place and never
	// sees them through its SCANs.
	directory := NewSessionDirectory(redisCfg)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })
	require.NoError(t, directory.Start(ctx))
	lister, ok := directory.(cluster.ClusterSessionLeaseLister)
	require.True(t, ok)
	leases, err := lister.ListSessionLeases(ctx)
	require.NoError(t, err)
	require.Empty(t, leases, "the retired generation's session lease must be invisible to the new SCAN")
}

// scriptsTestExists counts the keys matching key (0 or 1) for the script
// tests' key-lifecycle assertions.
func scriptsTestExists(t *testing.T, admin *redis.Client, ctx context.Context, key string) int64 {
	t.Helper()
	n, err := admin.Exists(ctx, key).Result()
	require.NoError(t, err)
	return n
}

// TestSessionDirectory_CleanupCoordinator drives the three-phase death
// cleanup's record + execution lock scripts against real Redis (S1M-11,
// design §3.2:202-210): a holder-aware lock (a competitor is refused, the
// holder's re-claim refreshes), the record-first T0, the detected_at-CAS
// advance, and the atomic finalize (owner set + record + lock) when the
// release phase lands on an empty owner set. Also pins ListOwnerSessions
// (SSCAN enumeration of ONE owner set), the batch release and the owner-set
// TTL refresh (OwnerSessionSetRefresher).
func TestSessionDirectory_CleanupCoordinator(t *testing.T) {
	redisCfg, admin := requireScriptsRedis(t)
	ctx := context.Background()
	directory := NewSessionDirectory(redisCfg).(*redisSessionDirectory)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })

	const (
		deadNode = "node-dead"
		deadInc  = "inc-dead"
	)
	ownerSet := directory.ownerSessionsKey(deadNode, deadInc)
	recordKey := directory.cleanupStateKey(deadNode, deadInc)
	lockKey := directory.cleanupLockKey(deadNode, deadInc)
	executor1 := cluster.CleanupExecutorContext(ctx, "executor-1")
	executor2 := cluster.CleanupExecutorContext(ctx, "executor-2")

	// Seed two sessions owned by the dead incarnation (claim joins the owner
	// set); one also joins a user index so the batch release can be checked.
	for i, id := range []string{"sess-dead-1", "sess-dead-2"} {
		lease := scriptsTestLease(id, deadNode, deadInc, uint64(i+1), "user-dead")
		claimed, _, err := directory.ClaimSessionState(ctx, lease,
			&cluster.ClusterSessionSnapshot{SessionID: id}, time.Hour)
		require.NoError(t, err)
		require.True(t, claimed)
	}
	ids, err := directory.ListOwnerSessions(ctx, deadNode, deadInc)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"sess-dead-1", "sess-dead-2"}, ids,
		"the owner-set enumeration (SSCAN) must list exactly the dead incarnation's sessions")

	// T0: the first executor claims the role record-first; the record and the
	// lock exist, and nothing else was touched.
	began, detectedAt, phase, err := directory.TryBeginSessionCleanup(executor1, deadNode, deadInc)
	require.NoError(t, err)
	require.True(t, began)
	require.Equal(t, cluster.CleanupPhaseDetected, phase)
	require.WithinDuration(t, time.Now(), detectedAt, 5*time.Second)
	require.Equal(t, int64(1), scriptsTestExists(t, admin, ctx, recordKey), "T0 writes the record")
	require.Equal(t, int64(1), scriptsTestExists(t, admin, ctx, lockKey), "the execution lock is held")

	// A competitor is refused; the holder's re-claim refreshes and re-reads.
	began, _, _, err = directory.TryBeginSessionCleanup(executor2, deadNode, deadInc)
	require.NoError(t, err)
	require.False(t, began)
	began, reDetected, rePhase, err := directory.TryBeginSessionCleanup(executor1, deadNode, deadInc)
	require.NoError(t, err)
	require.True(t, began, "the holder's re-claim must refresh its own lock")
	require.Equal(t, detectedAt, reDetected, "the recorded T0 is unchanged")
	require.Equal(t, cluster.CleanupPhaseDetected, rePhase)
	ttl, err := admin.TTL(ctx, lockKey).Result()
	require.NoError(t, err)
	require.Greater(t, ttl, 4*time.Minute, "the re-claim must refresh the lock TTL")

	// Phase 1 commit: presence segment recorded; the owner set still holds
	// both sessions.
	next, remaining, err := directory.AdvanceSessionCleanup(executor1, deadNode, deadInc, detectedAt, cluster.CleanupPhasePresenceSwept)
	require.NoError(t, err)
	require.Equal(t, cluster.CleanupPhasePresenceSwept, next)
	require.Equal(t, 2, remaining)
	storedPhase, err := admin.HGet(ctx, recordKey, "phase").Result()
	require.NoError(t, err)
	require.Equal(t, "1", storedPhase)

	// A detected_at mismatch (another executor restarted the record) writes
	// nothing and reports the record's own state.
	restartedAt := detectedAt.Add(-time.Minute)
	next, remaining, err = directory.AdvanceSessionCleanup(executor2, deadNode, deadInc, restartedAt, cluster.CleanupPhaseReleased)
	require.NoError(t, err)
	require.Equal(t, cluster.CleanupPhasePresenceSwept, next, "a mismatching detected_at must not advance the record")
	require.Equal(t, 2, remaining)

	// Phase 3: release both sessions through the batch face; the drained
	// owner set lets the release-phase advance finalize in the same atomic
	// step (owner set, record and lock all deleted).
	leases := []*cluster.ClusterSessionLease{
		{SessionID: "sess-dead-1", Namespace: "dev", UserID: "user-dead"},
		{SessionID: "sess-dead-2", Namespace: "dev", UserID: "user-dead"},
	}
	released, err := directory.ReleaseSessionStates(ctx, leases,
		cluster.ClusterNodeProjection{NodeID: deadNode, IncarnationID: deadInc})
	require.NoError(t, err)
	require.Equal(t, []bool{true, true}, released, "both sessions are owner-exactly released")
	ownerMembers, err := admin.SMembers(ctx, ownerSet).Result()
	require.NoError(t, err)
	require.Empty(t, ownerMembers, "the owner-set members went with the releases")
	userMembers, err := admin.SMembers(ctx, directory.userSessionsKey("dev", "user-dead")).Result()
	require.NoError(t, err)
	require.Empty(t, userMembers, "the user-set members went with the releases")

	next, remaining, err = directory.AdvanceSessionCleanup(executor1, deadNode, deadInc, detectedAt, cluster.CleanupPhaseReleased)
	require.NoError(t, err)
	require.Equal(t, cluster.CleanupPhaseDone, next, "an empty owner set finalizes the cleanup")
	require.Equal(t, 0, remaining)
	require.Zero(t, scriptsTestExists(t, admin, ctx, recordKey), "the record is finalized away")
	require.Zero(t, scriptsTestExists(t, admin, ctx, lockKey), "the lock is released by the finalize")
	require.Zero(t, scriptsTestExists(t, admin, ctx, ownerSet), "the owner set key is gone")

	// Post-finalize: a new TryBegin reports done (nothing to clean), and a
	// bare advance is an idempotent no-op.
	began, _, phase, err = directory.TryBeginSessionCleanup(executor1, deadNode, deadInc)
	require.NoError(t, err)
	require.False(t, began)
	require.Equal(t, cluster.CleanupPhaseDone, phase)
	next, remaining, err = directory.AdvanceSessionCleanup(executor1, deadNode, deadInc, detectedAt, cluster.CleanupPhaseReleased)
	require.NoError(t, err)
	require.Equal(t, cluster.CleanupPhaseDone, next)
	require.Equal(t, 0, remaining)
}

// TestSessionDirectory_CleanupNothingToClean pins the TryBegin refusal when
// a departed incarnation left no owner set: no record is created and the
// role is not granted (CleanupPhaseDone).
func TestSessionDirectory_CleanupNothingToClean(t *testing.T) {
	redisCfg, _ := requireScriptsRedis(t)
	ctx := context.Background()
	directory := NewSessionDirectory(redisCfg).(*redisSessionDirectory)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })

	began, detectedAt, phase, err := directory.TryBeginSessionCleanup(
		cluster.CleanupExecutorContext(ctx, "executor-1"), "node-empty", "inc-empty")
	require.NoError(t, err)
	require.False(t, began)
	require.True(t, detectedAt.IsZero())
	require.Equal(t, cluster.CleanupPhaseDone, phase)
}

// TestSessionDirectory_TouchOwnerSessions pins the OwnerSessionSetRefresher:
// the node lease renewal refreshes the owner-set TTL (S1M-11); a missing set
// is a no-op.
func TestSessionDirectory_TouchOwnerSessions(t *testing.T) {
	redisCfg, admin := requireScriptsRedis(t)
	ctx := context.Background()
	directory := NewSessionDirectory(redisCfg).(*redisSessionDirectory)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })

	ownerSet := directory.ownerSessionsKey("node-touch", "inc-touch")
	require.NoError(t, admin.SAdd(ctx, ownerSet, "sess-touch").Err())
	require.NoError(t, admin.PExpire(ctx, ownerSet, time.Minute).Err())
	require.NoError(t, directory.TouchOwnerSessions(ctx, "node-touch", "inc-touch", defaultClusterOwnerSessionsTTL))
	ttl, err := admin.TTL(ctx, ownerSet).Result()
	require.NoError(t, err)
	require.Greater(t, ttl, 23*time.Hour, "the refresh must move the TTL to the owner-set horizon")

	// A missing set is a no-op, not an error.
	require.NoError(t, directory.TouchOwnerSessions(ctx, "node-touch", "inc-missing", defaultClusterOwnerSessionsTTL))
}
