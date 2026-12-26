package sim

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/cluster"
)

func testLease(sessionID, nodeID, incarnationID string, version uint64) *cluster.ClusterSessionLease {
	return &cluster.ClusterSessionLease{
		SessionID:     sessionID,
		NodeID:        nodeID,
		IncarnationID: incarnationID,
		LeaseVersion:  version,
		ExpiresAt:     time.Now().Add(time.Hour),
	}
}

// TestDirectory_CASNilClaimsOnce: the first CAS(nil) claims the empty slot;
// a second CAS(nil) fails and leaves the winner's lease untouched.
func TestDirectory_CASNilClaimsOnce(t *testing.T) {
	dir := NewDirectory()
	ctx := context.Background()

	ok, err := dir.CompareAndSwapSessionLease(ctx, nil, testLease("sess-1", "node-a", "inc-a", 1), time.Minute)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = dir.CompareAndSwapSessionLease(ctx, nil, testLease("sess-1", "node-b", "inc-b", 1), time.Minute)
	require.NoError(t, err)
	require.False(t, ok, "second CAS(nil) must lose")

	lease, err := dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	require.Equal(t, "node-a", lease.NodeID)
	require.Equal(t, "inc-a", lease.IncarnationID)
	require.Equal(t, uint64(1), lease.LeaseVersion)
}

// TestDirectory_SameFenceRefresh: a CAS whose expected matches the current
// record on all four fencing fields succeeds (same-fence refresh); a stale
// version fails and changes nothing.
func TestDirectory_SameFenceRefresh(t *testing.T) {
	dir := NewDirectory()
	ctx := context.Background()

	ok, err := dir.CompareAndSwapSessionLease(ctx, nil, testLease("sess-1", "node-a", "inc-a", 1), time.Minute)
	require.NoError(t, err)
	require.True(t, ok)

	current, err := dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)

	refresh := testLease("sess-1", "node-a", "inc-a", 1)
	refresh.UserID = "user-1"
	refresh.LastActivityAt = 42
	ok, err = dir.CompareAndSwapSessionLease(ctx, current, refresh, time.Minute)
	require.NoError(t, err)
	require.True(t, ok, "same-fence refresh must succeed")

	lease, err := dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	require.Equal(t, "user-1", lease.UserID)
	require.Equal(t, int64(42), lease.LastActivityAt)
	require.Equal(t, uint64(1), lease.LeaseVersion, "refresh keeps the version")

	// A stale expected record (wrong version) must lose, value unchanged.
	stale := testLease("sess-1", "node-a", "inc-a", 99)
	ok, err = dir.CompareAndSwapSessionLease(ctx, stale, testLease("sess-1", "node-a", "inc-a", 100), time.Minute)
	require.NoError(t, err)
	require.False(t, ok)
	lease, err = dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	require.Equal(t, uint64(1), lease.LeaseVersion)
}

// TestDirectory_TakeoverBumpsVersion: the winner's CAS(expected=A v1,
// desired=B v2) succeeds exactly like production resumeRemoteSession.
func TestDirectory_TakeoverBumpsVersion(t *testing.T) {
	dir := NewDirectory()
	ctx := context.Background()

	ok, err := dir.CompareAndSwapSessionLease(ctx, nil, testLease("sess-1", "node-a", "inc-a", 1), time.Minute)
	require.NoError(t, err)
	require.True(t, ok)

	current, err := dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	ok, err = dir.CompareAndSwapSessionLease(ctx, current, testLease("sess-1", "node-b", "inc-b", 2), time.Minute)
	require.NoError(t, err)
	require.True(t, ok)

	lease, err := dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	require.Equal(t, "node-b", lease.NodeID)
	require.Equal(t, uint64(2), lease.LeaseVersion)

	// The loser cannot write its stale fencing back.
	ok, err = dir.CompareAndSwapSessionLease(ctx, testLease("sess-1", "node-a", "inc-a", 1), testLease("sess-1", "node-a", "inc-a", 1), time.Minute)
	require.NoError(t, err)
	require.False(t, ok)
	lease, err = dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	require.Equal(t, "node-b", lease.NodeID)
}

// TestDirectory_MultiSessionIsolation: leases are keyed per session; claiming
// one session must not disturb another.
func TestDirectory_MultiSessionIsolation(t *testing.T) {
	dir := NewDirectory()
	ctx := context.Background()

	ok, err := dir.CompareAndSwapSessionLease(ctx, nil, testLease("sess-1", "node-a", "inc-a", 1), time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = dir.CompareAndSwapSessionLease(ctx, nil, testLease("sess-2", "node-b", "inc-b", 1), time.Minute)
	require.NoError(t, err)
	require.True(t, ok)

	// CAS(nil) on sess-1 fails even though sess-2 exists elsewhere.
	ok, err = dir.CompareAndSwapSessionLease(ctx, nil, testLease("sess-1", "node-b", "inc-b", 1), time.Minute)
	require.NoError(t, err)
	require.False(t, ok)

	leases, err := dir.ListSessionLeases(ctx)
	require.NoError(t, err)
	require.Len(t, leases, 2)
}

// TestDirectory_DeleteSessionLeaseSyncsUserIndex: deleting a lease drops its
// user-index membership, like the Redis directory.
func TestDirectory_DeleteSessionLeaseSyncsUserIndex(t *testing.T) {
	dir := NewDirectory()
	ctx := context.Background()

	lease := testLease("sess-1", "node-a", "inc-a", 1)
	lease.UserID = "user-1"
	ok, err := dir.CompareAndSwapSessionLease(ctx, nil, lease, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, dir.AddUserSession(ctx, "", "user-1", "sess-1", time.Minute))

	sessions, err := dir.ListUserSessions(ctx, "", "user-1")
	require.NoError(t, err)
	require.Equal(t, []string{"sess-1"}, sessions)

	require.NoError(t, dir.DeleteSessionLease(ctx, "sess-1"))

	stored, err := dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	require.Nil(t, stored)
	sessions, err = dir.ListUserSessions(ctx, "", "user-1")
	require.NoError(t, err)
	require.Empty(t, sessions)
	require.Equal(t, []string{"sess-1"}, dir.DeletedSessionLeases())
}

// TestDirectory_DeleteSessionLeaseIfOwner: the atomic compare-and-delete
// (SessionLeaseOwnerDeleter) mirrors the Redis Lua script — a matching owner
// deletes the lease and syncs the user index; a foreign owner or an absent
// lease deletes nothing.
func TestDirectory_DeleteSessionLeaseIfOwner(t *testing.T) {
	dir := NewDirectory()
	ctx := context.Background()

	lease := testLease("sess-1", "node-a", "inc-a", 2)
	lease.UserID = "user-1"
	ok, err := dir.CompareAndSwapSessionLease(ctx, nil, lease, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, dir.AddUserSession(ctx, "", "user-1", "sess-1", time.Minute))

	// A foreign owner (the re-owning resume node) must delete nothing.
	deleted, err := dir.DeleteSessionLeaseIfOwner(ctx, "sess-1", "node-b", "inc-b")
	require.NoError(t, err)
	require.False(t, deleted)
	stored, err := dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	require.NotNil(t, stored, "a foreign owner must not delete the lease")
	require.Equal(t, "node-a", stored.NodeID)
	require.Empty(t, dir.DeletedSessionLeases())

	// The exact owner deletes the lease and drops the user-index membership.
	deleted, err = dir.DeleteSessionLeaseIfOwner(ctx, "sess-1", "node-a", "inc-a")
	require.NoError(t, err)
	require.True(t, deleted)
	stored, err = dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	require.Nil(t, stored)
	sessions, err := dir.ListUserSessions(ctx, "", "user-1")
	require.NoError(t, err)
	require.Empty(t, sessions)
	require.Equal(t, []string{"sess-1"}, dir.DeletedSessionLeases())

	// An absent lease deletes nothing.
	deleted, err = dir.DeleteSessionLeaseIfOwner(ctx, "sess-1", "node-a", "inc-a")
	require.NoError(t, err)
	require.False(t, deleted)
}

// TestDirectory_NodeLeases: node leases key on (NodeID, IncarnationID) and
// the fixture delete removes exactly one record.
func TestDirectory_NodeLeases(t *testing.T) {
	dir := NewDirectory()
	ctx := context.Background()

	put := func(nodeID, incarnationID string) {
		require.NoError(t, dir.PutNodeLease(ctx, &cluster.ClusterNodeLease{
			NodeID:        nodeID,
			IncarnationID: incarnationID,
			ExpiresAt:     time.Now().Add(time.Hour),
		}, time.Minute))
	}
	put("node-a", "inc-a")
	put("node-a", "inc-a2")
	put("node-b", "inc-b")

	leases, err := dir.ListNodeLeases(ctx)
	require.NoError(t, err)
	require.Len(t, leases, 3)

	dir.DeleteNodeLease("node-a", "inc-a")
	lease, err := dir.GetNodeLease(ctx, "node-a", "inc-a")
	require.NoError(t, err)
	require.Nil(t, lease)
	lease, err = dir.GetNodeLease(ctx, "node-a", "inc-a2")
	require.NoError(t, err)
	require.NotNil(t, lease, "same node, other incarnation must survive")
}

// TestDirectory_SnapshotRoundTrip: snapshots store per session and deep-copy
// on the way in and out.
func TestDirectory_SnapshotRoundTrip(t *testing.T) {
	dir := NewDirectory()
	ctx := context.Background()

	snapshot := &cluster.ClusterSessionSnapshot{
		SessionID:      "sess-1",
		UserID:         "user-1",
		Subscriptions:  []cluster.ClusterSubscriptionSnapshot{{Channel: "news"}},
		ChannelOffsets: map[string]uint64{"news": 7},
	}
	require.NoError(t, dir.PutSessionSnapshot(ctx, snapshot, time.Minute))
	snapshot.ChannelOffsets["news"] = 99 // mutate caller state after Put

	stored, err := dir.GetSessionSnapshot(ctx, "sess-1")
	require.NoError(t, err)
	require.Equal(t, "user-1", stored.UserID)
	require.Equal(t, uint64(7), stored.ChannelOffsets["news"], "stored snapshot must not alias caller state")

	require.NoError(t, dir.DeleteSessionSnapshot(ctx, "sess-1"))
	stored, err = dir.GetSessionSnapshot(ctx, "sess-1")
	require.NoError(t, err)
	require.Nil(t, stored)
}

// TestDirectory_CompareAndSwapSessionStateAtomic: the combined CAS writes the
// lease and the snapshot under one lock (PR-KA-D10 §1.2) — a won compare
// stores both, a lost compare stores neither.
func TestDirectory_CompareAndSwapSessionStateAtomic(t *testing.T) {
	dir := NewDirectory()
	ctx := context.Background()

	// First registration: expected == nil on an empty slot writes both.
	ok, err := dir.CompareAndSwapSessionState(ctx, nil, testLease("sess-1", "node-a", "inc-a", 1),
		&cluster.ClusterSessionSnapshot{SessionID: "sess-1", UserID: "user-1"}, time.Minute, time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
	snapshot, err := dir.GetSessionSnapshot(ctx, "sess-1")
	require.NoError(t, err)
	require.Equal(t, "user-1", snapshot.UserID, "the snapshot lands with the winning CAS")

	// Same-fence refresh: lease and snapshot move together.
	current, err := dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	refresh := testLease("sess-1", "node-a", "inc-a", 1)
	refresh.LastActivityAt = 42
	ok, err = dir.CompareAndSwapSessionState(ctx, current, refresh,
		&cluster.ClusterSessionSnapshot{SessionID: "sess-1", UserID: "user-2"}, time.Minute, time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
	snapshot, err = dir.GetSessionSnapshot(ctx, "sess-1")
	require.NoError(t, err)
	require.Equal(t, "user-2", snapshot.UserID)

	// A stale compare writes neither key: the lease keeps the winner's record
	// and the snapshot keeps the last won view.
	ok, err = dir.CompareAndSwapSessionState(ctx, testLease("sess-1", "node-a", "inc-a", 99),
		testLease("sess-1", "node-a", "inc-a", 100),
		&cluster.ClusterSessionSnapshot{SessionID: "sess-1", UserID: "user-stale"}, time.Minute, time.Hour)
	require.NoError(t, err)
	require.False(t, ok)
	lease, err := dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	require.Equal(t, uint64(1), lease.LeaseVersion)
	snapshot, err = dir.GetSessionSnapshot(ctx, "sess-1")
	require.NoError(t, err)
	require.Equal(t, "user-2", snapshot.UserID, "a lost compare must not touch the snapshot")
}

// TestDirectory_GetSessionLeasesPositional pins the SessionLeaseBatchGetter
// contract (S1M-03): the result is positionally aligned with the input and
// absent leases are nil, so a user-index expansion can resolve many leases in
// one call without losing the input order.
func TestDirectory_GetSessionLeasesPositional(t *testing.T) {
	dir := NewDirectory()
	ctx := context.Background()

	for _, lease := range []*cluster.ClusterSessionLease{
		testLease("sess-1", "node-a", "inc-a", 1),
		testLease("sess-3", "node-a", "inc-a", 1),
	} {
		ok, err := dir.CompareAndSwapSessionLease(ctx, nil, lease, time.Minute)
		require.NoError(t, err)
		require.True(t, ok)
	}

	leases, err := dir.GetSessionLeases(ctx, []string{"sess-1", "sess-2", "sess-3", "sess-4"})
	require.NoError(t, err)
	require.Len(t, leases, 4)
	require.NotNil(t, leases[0])
	require.Equal(t, "sess-1", leases[0].SessionID)
	require.Nil(t, leases[1], "a missing lease must be nil at its position")
	require.NotNil(t, leases[2])
	require.Equal(t, "sess-3", leases[2].SessionID)
	require.Nil(t, leases[3])

	// The batch result must not alias the stored records: mutating a returned
	// lease must not leak into the directory.
	leases[0].NodeID = "mutated"
	stored, err := dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	require.Equal(t, "node-a", stored.NodeID)

	// An empty input yields an empty, non-nil result.
	empty, err := dir.GetSessionLeases(ctx, nil)
	require.NoError(t, err)
	require.Empty(t, empty)
}

// --- S1M-09: node-scoped ownership (claim / CAS owner sets / release) ---

// TestDirectory_ClaimSessionState_Branches mirrors the claim predicate matrix
// (design §7): absent lease registers with a fresh epoch; same-fence re-entry
// at the adopted version refreshes state idempotently; every other state —
// version mismatch, another node, another incarnation of the same node —
// refuses without writing anything.
func TestDirectory_ClaimSessionState_Branches(t *testing.T) {
	ctx := context.Background()
	snapshot := func(body string) *cluster.ClusterSessionSnapshot {
		return &cluster.ClusterSessionSnapshot{SessionID: "sess-1", Protocol: body}
	}

	// Branch 1: absent lease registers and joins the owner set.
	dir := NewDirectory()
	lease := testLease("sess-1", "node-a", "inc-a", 1)
	lease.UserID = "user-1"
	claimed, version, err := dir.ClaimSessionState(ctx, lease, snapshot("first"), time.Hour)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, uint64(1), version, "a fresh epoch counter issues 1")
	require.Equal(t, uint64(1), lease.LeaseVersion, "the caller's lease adopts the allocated epoch")
	require.Equal(t, []string{"sess-1"}, dir.OwnerSessions("node-a", "inc-a"))

	stored, err := dir.GetSessionSnapshot(ctx, "sess-1")
	require.NoError(t, err)
	require.NotNil(t, stored)
	require.Equal(t, "first", stored.Protocol)

	ids, err := dir.ListUserSessions(ctx, "", "user-1")
	require.NoError(t, err)
	require.Contains(t, ids, "sess-1", "a claim with a user joins the user index")

	// Branch 2: same-fence re-entry at the adopted version refreshes the
	// snapshot and is idempotent; the epoch counter does not move.
	reEntry := testLease("sess-1", "node-a", "inc-a", 1)
	reEntry.UserID = "user-1"
	claimed, version, err = dir.ClaimSessionState(ctx, reEntry, snapshot("second"), time.Hour)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, uint64(1), version, "re-entry keeps the adopted version")
	require.Equal(t, []string{"sess-1"}, dir.OwnerSessions("node-a", "inc-a"), "SADD is idempotent")
	stored, err = dir.GetSessionSnapshot(ctx, "sess-1")
	require.NoError(t, err)
	require.Equal(t, "second", stored.Protocol, "re-entry refreshes the snapshot")

	// Branch 3a: version mismatch refuses and writes nothing.
	stale := testLease("sess-1", "node-a", "inc-a", 2)
	claimed, version, err = dir.ClaimSessionState(ctx, stale, snapshot("stale"), time.Hour)
	require.NoError(t, err)
	require.False(t, claimed)
	require.Equal(t, uint64(0), version)
	stored, err = dir.GetSessionSnapshot(ctx, "sess-1")
	require.NoError(t, err)
	require.Equal(t, "second", stored.Protocol, "a refused claim must not touch the snapshot")
	require.Equal(t, []string{"sess-1"}, dir.OwnerSessions("node-a", "inc-a"))

	// Branch 3b: another node's lease refuses.
	otherNode := testLease("sess-1", "node-b", "inc-b", 1)
	claimed, _, err = dir.ClaimSessionState(ctx, otherNode, snapshot("node-b"), time.Hour)
	require.NoError(t, err)
	require.False(t, claimed)
	require.Empty(t, dir.OwnerSessions("node-b", "inc-b"), "a refused claim must not join the other set")

	// Branch 3c: another incarnation of the same node refuses too.
	otherIncarnation := testLease("sess-1", "node-a", "inc-b", 1)
	claimed, _, err = dir.ClaimSessionState(ctx, otherIncarnation, snapshot("inc-b"), time.Hour)
	require.NoError(t, err)
	require.False(t, claimed)
	require.Empty(t, dir.OwnerSessions("node-a", "inc-b"))

	// The lease is untouched by every refused claim.
	current, err := dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	require.Equal(t, "node-a", current.NodeID)
	require.Equal(t, "inc-a", current.IncarnationID)
	require.Equal(t, uint64(1), current.LeaseVersion)

	// Re-claim after release allocates a never-reused epoch.
	released, err := dir.ReleaseSessionState(ctx, "sess-1",
		cluster.ClusterNodeProjection{NodeID: "node-a", IncarnationID: "inc-a"}, "", "user-1")
	require.NoError(t, err)
	require.True(t, released)
	fresh := testLease("sess-1", "node-a", "inc-a", 1)
	claimed, version, err = dir.ClaimSessionState(ctx, fresh, snapshot("again"), time.Hour)
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, uint64(2), version, "the persistent counter never reuses an epoch")
}

// TestDirectory_ReleaseSessionState_States mirrors the release predicate
// matrix (design §7): an owner match or an absent lease releases everything;
// an owner mismatch releases nothing; the epoch counter survives every path.
func TestDirectory_ReleaseSessionState_States(t *testing.T) {
	ctx := context.Background()
	build := func() *Directory {
		dir := NewDirectory()
		lease := testLease("sess-1", "node-a", "inc-a", 1)
		lease.UserID = "user-1"
		lease.Namespace = "dev"
		_, _, err := dir.ClaimSessionState(ctx, lease,
			&cluster.ClusterSessionSnapshot{SessionID: "sess-1"}, time.Hour)
		require.NoError(t, err)
		dir.PutSessionOffset("sess-1", "chat.1", 42)
		return dir
	}
	owner := cluster.ClusterNodeProjection{NodeID: "node-a", IncarnationID: "inc-a"}

	// Owner match: the whole state is released, the epoch counter stays.
	dir := build()
	released, err := dir.ReleaseSessionState(ctx, "sess-1", owner, "dev", "user-1")
	require.NoError(t, err)
	require.True(t, released)
	lease, err := dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	require.Nil(t, lease)
	snapshot, err := dir.GetSessionSnapshot(ctx, "sess-1")
	require.NoError(t, err)
	require.Nil(t, snapshot)
	require.Empty(t, dir.OwnerSessions("node-a", "inc-a"), "the owner set member must go")
	ids, err := dir.ListUserSessions(ctx, "dev", "user-1")
	require.NoError(t, err)
	require.NotContains(t, ids, "sess-1", "the user index member must go")
	require.Empty(t, dir.sessionOffsets["sess-1"], "the offsets record must go")

	// Owner mismatch: nothing is released — a concurrent takeover's lease
	// must never be deleted by the old owner.
	dir = build()
	released, err = dir.ReleaseSessionState(ctx, "sess-1",
		cluster.ClusterNodeProjection{NodeID: "node-b", IncarnationID: "inc-b"}, "dev", "user-1")
	require.NoError(t, err)
	require.False(t, released)
	lease, err = dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	require.NotNil(t, lease, "the new owner's lease must survive")
	require.Equal(t, []string{"sess-1"}, dir.OwnerSessions("node-a", "inc-a"))
	ids, err = dir.ListUserSessions(ctx, "dev", "user-1")
	require.NoError(t, err)
	require.Contains(t, ids, "sess-1")
	require.Len(t, dir.sessionOffsets["sess-1"], 1, "offsets must survive a refused release")

	// Absent lease: release is idempotent and still reports success.
	released, err = dir.ReleaseSessionState(ctx, "sess-unknown", owner, "dev", "user-1")
	require.NoError(t, err)
	require.True(t, released)

	// An empty user ID releases the owner-set member only (the user-set
	// SREM degenerates onto the owner set key, SREM being idempotent).
	dir = build()
	released, err = dir.ReleaseSessionState(ctx, "sess-1", owner, "", "")
	require.NoError(t, err)
	require.True(t, released)
	require.Empty(t, dir.OwnerSessions("node-a", "inc-a"))

	// Degenerate input: an empty owner projection releases nothing.
	dir = build()
	released, err = dir.ReleaseSessionState(ctx, "sess-1",
		cluster.ClusterNodeProjection{}, "dev", "user-1")
	require.NoError(t, err)
	require.False(t, released)
}

// TestDirectory_CASMovesOwnerSets pins the S1M-09 owner-set bookkeeping on
// both CAS paths: a won ownership transfer moves the session from the
// expected owner's set to the desired owner's set, a failed CAS moves
// nothing, and a same-fence refresh keeps the membership.
func TestDirectory_CASMovesOwnerSets(t *testing.T) {
	ctx := context.Background()
	snapshot := &cluster.ClusterSessionSnapshot{SessionID: "sess-1"}

	// Lease-only CAS (the takeover path).
	dir := NewDirectory()
	first := testLease("sess-1", "node-a", "inc-a", 1)
	_, err := dir.CompareAndSwapSessionLease(ctx, nil, first, time.Minute)
	require.NoError(t, err)
	require.Equal(t, []string{"sess-1"}, dir.OwnerSessions("node-a", "inc-a"),
		"a CAS(nil) first registration joins the owner set")

	current, err := dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	takeover := testLease("sess-1", "node-b", "inc-b", current.LeaseVersion)
	ok, err := dir.CompareAndSwapSessionLease(ctx, current, takeover, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.Empty(t, dir.OwnerSessions("node-a", "inc-a"), "the old owner set must lose the member")
	require.Equal(t, []string{"sess-1"}, dir.OwnerSessions("node-b", "inc-b"), "the new owner set must gain the member")

	// A failed CAS must not move anything: the current lease is at version 2
	// after the takeover, so an expected version of 1 is stale.
	stale, err := dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	require.Equal(t, uint64(2), stale.LeaseVersion)
	staleExpected := testLease("sess-1", "node-b", "inc-b", 1)
	ok, err = dir.CompareAndSwapSessionLease(ctx, staleExpected,
		testLease("sess-1", "node-c", "inc-c", staleExpected.LeaseVersion), time.Minute)
	require.NoError(t, err)
	require.False(t, ok, "a stale expected version must lose")
	require.Empty(t, dir.OwnerSessions("node-c", "inc-c"))
	require.Equal(t, []string{"sess-1"}, dir.OwnerSessions("node-b", "inc-b"))

	// Lease+snapshot CAS (the subscribe saga path): same-fence refresh keeps
	// the membership; the atomic transfer moves it like the lease-only CAS.
	lease, err := dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	ok, err = dir.CompareAndSwapSessionState(ctx, lease,
		testLease("sess-1", "node-b", "inc-b", lease.LeaseVersion), snapshot, time.Minute, time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []string{"sess-1"}, dir.OwnerSessions("node-b", "inc-b"),
		"a same-fence refresh is idempotent")

	lease, err = dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	ok, err = dir.CompareAndSwapSessionState(ctx, lease,
		testLease("sess-1", "node-c", "inc-c", lease.LeaseVersion), snapshot, time.Minute, time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
	require.Empty(t, dir.OwnerSessions("node-b", "inc-b"))
	require.Equal(t, []string{"sess-1"}, dir.OwnerSessions("node-c", "inc-c"))
}
