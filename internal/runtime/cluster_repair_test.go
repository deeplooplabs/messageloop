package runtime

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/cluster"
)

// membershipFakeDirectory is a SessionDirectory with working node/session
// lease enumeration, owner session sets, the in-memory SessionStateCleaner
// mirror, and CAS semantics, backing the membership/OnLeave tests. The
// cleaner mirror follows the sim Directory's semantics: a 300s execution
// lock, a record-first T0 (phase 0 when an owner set exists), and a
// detected_at-CAS advance that finalizes (record + owner set + lock deleted)
// when the release phase lands on an empty owner set.
type membershipFakeDirectory struct {
	*fakeSessionDirectory

	mu                 sync.Mutex
	memberLeases       map[string]*ClusterNodeLease
	sessionLeases      map[string]*ClusterSessionLease
	ownerSessions      map[string]map[string]struct{}
	cleanupRecords     map[string]*membershipCleanupRecord
	cleanupLocks       map[string]time.Time
	cleanupLockHolders map[string]string
	deletedSessions    []string

	lastRedisErrorAt    time.Time
	lastRedisErrorKnown bool
}

type membershipCleanupRecord struct {
	detectedAt time.Time
	phase      int
}

func newMembershipFakeDirectory() *membershipFakeDirectory {
	return &membershipFakeDirectory{
		fakeSessionDirectory: &fakeSessionDirectory{},
		memberLeases:         make(map[string]*ClusterNodeLease),
		sessionLeases:        make(map[string]*ClusterSessionLease),
		ownerSessions:        make(map[string]map[string]struct{}),
		cleanupRecords:       make(map[string]*membershipCleanupRecord),
		cleanupLocks:         make(map[string]time.Time),
		cleanupLockHolders:   make(map[string]string),
	}
}

func nodeLeaseMapKey(nodeID, incarnationID string) string { return nodeID + ":" + incarnationID }

func (d *membershipFakeDirectory) putNodeLease(lease *ClusterNodeLease) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.memberLeases[nodeLeaseMapKey(lease.NodeID, lease.IncarnationID)] = lease
}

func (d *membershipFakeDirectory) deleteNodeLease(nodeID, incarnationID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.memberLeases, nodeLeaseMapKey(nodeID, incarnationID))
}

func (d *membershipFakeDirectory) ListNodeLeases(context.Context) ([]*ClusterNodeLease, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	leases := make([]*ClusterNodeLease, 0, len(d.memberLeases))
	for _, lease := range d.memberLeases {
		leases = append(leases, lease)
	}
	return leases, nil
}

func (d *membershipFakeDirectory) ListSessionLeases(context.Context) ([]*ClusterSessionLease, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	leases := make([]*ClusterSessionLease, 0, len(d.sessionLeases))
	for _, lease := range d.sessionLeases {
		leases = append(leases, lease)
	}
	return leases, nil
}

func (d *membershipFakeDirectory) putSessionLease(lease *ClusterSessionLease) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.sessionLeases[lease.SessionID] = lease
	d.joinOwnerLocked(lease.NodeID, lease.IncarnationID, lease.SessionID)
}

// joinOwnerLocked mirrors the claim/CAS owner-set join.
func (d *membershipFakeDirectory) joinOwnerLocked(nodeID, incarnationID, sessionID string) {
	key := nodeLeaseMapKey(nodeID, incarnationID)
	set, ok := d.ownerSessions[key]
	if !ok {
		set = make(map[string]struct{})
		d.ownerSessions[key] = set
	}
	set[sessionID] = struct{}{}
}

// leaveOwnerLocked mirrors the owner-set SREM; an emptied set is deleted so
// the mirror never accumulates empty shells (matching the Redis DEL-on-empty
// behavior the cleanup finalize relies on).
func (d *membershipFakeDirectory) leaveOwnerLocked(nodeID, incarnationID, sessionID string) {
	key := nodeLeaseMapKey(nodeID, incarnationID)
	set, ok := d.ownerSessions[key]
	if !ok {
		return
	}
	delete(set, sessionID)
	if len(set) == 0 {
		delete(d.ownerSessions, key)
	}
}

func (d *membershipFakeDirectory) ownerSetSize(nodeID, incarnationID string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.ownerSessions[nodeLeaseMapKey(nodeID, incarnationID)])
}

// ListOwnerSessions implements OwnerSessionLister over the mirror.
func (d *membershipFakeDirectory) ListOwnerSessions(_ context.Context, nodeID, incarnationID string) ([]string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	set := d.ownerSessions[nodeLeaseMapKey(nodeID, incarnationID)]
	ids := make([]string, 0, len(set))
	for sessionID := range set {
		ids = append(ids, sessionID)
	}
	return ids, nil
}

// RecordRedisError scripts a backend error observation for the stable-window
// tests (the RedisErrorObserver face).
func (d *membershipFakeDirectory) RecordRedisError(at time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lastRedisErrorAt = at
	d.lastRedisErrorKnown = true
}

// LastRedisErrorAt implements RedisErrorObserver (S1M-11 stable window).
func (d *membershipFakeDirectory) LastRedisErrorAt() (time.Time, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.lastRedisErrorAt, d.lastRedisErrorKnown
}

// TryBeginSessionCleanup implements SessionStateCleaner over the mirror (the
// holder-aware execution lock and record-first semantics of the Redis script;
// the holder is the context's CleanupExecutorID).
func (d *membershipFakeDirectory) TryBeginSessionCleanup(ctx context.Context, nodeID, incarnationID string) (bool, time.Time, int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	key := nodeLeaseMapKey(nodeID, incarnationID)
	now := time.Now()
	holder := cluster.CleanupExecutorID(ctx)
	if deadline, held := d.cleanupLocks[key]; held && now.Before(deadline) {
		if holder != d.cleanupLockHolders[key] {
			return false, time.Time{}, CleanupPhaseBusy, nil
		}
		d.cleanupLocks[key] = now.Add(300 * time.Second)
	} else {
		d.cleanupLocks[key] = now.Add(300 * time.Second)
		d.cleanupLockHolders[key] = holder
	}
	if record := d.cleanupRecords[key]; record != nil {
		return true, record.detectedAt, record.phase, nil
	}
	if len(d.ownerSessions[key]) == 0 {
		delete(d.cleanupLocks, key)
		delete(d.cleanupLockHolders, key)
		return false, time.Time{}, CleanupPhaseDone, nil
	}
	d.cleanupRecords[key] = &membershipCleanupRecord{detectedAt: now, phase: CleanupPhaseDetected}
	return true, now, CleanupPhaseDetected, nil
}

// AdvanceSessionCleanup implements the detected_at-CAS advance; reaching the
// release phase with an empty owner set finalizes (set, record, lock gone).
func (d *membershipFakeDirectory) AdvanceSessionCleanup(_ context.Context, nodeID, incarnationID string, detectedAt time.Time, phase int) (int, int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	key := nodeLeaseMapKey(nodeID, incarnationID)
	record := d.cleanupRecords[key]
	if record == nil {
		return CleanupPhaseDone, 0, nil
	}
	if !record.detectedAt.Equal(detectedAt) {
		return record.phase, len(d.ownerSessions[key]), nil
	}
	remaining := len(d.ownerSessions[key])
	if phase >= CleanupPhaseReleased && remaining == 0 {
		delete(d.ownerSessions, key)
		delete(d.cleanupRecords, key)
		delete(d.cleanupLocks, key)
		delete(d.cleanupLockHolders, key)
		return CleanupPhaseDone, 0, nil
	}
	if phase > record.phase {
		record.phase = phase
	}
	d.cleanupLocks[key] = time.Now().Add(300 * time.Second)
	return record.phase, remaining, nil
}

// cleanupState exposes the mirror's record for assertions.
func (d *membershipFakeDirectory) cleanupState(nodeID, incarnationID string) (time.Time, int, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	record, ok := d.cleanupRecords[nodeLeaseMapKey(nodeID, incarnationID)]
	if !ok {
		return time.Time{}, 0, false
	}
	return record.detectedAt, record.phase, true
}

// DeleteSessionLease mirrors the Redis directory: the lease is removed, the
// owner-set member and the user index membership go with it.
func (d *membershipFakeDirectory) DeleteSessionLease(ctx context.Context, sessionID string) error {
	d.mu.Lock()
	lease := d.sessionLeases[sessionID]
	delete(d.sessionLeases, sessionID)
	d.deletedSessions = append(d.deletedSessions, sessionID)
	if lease != nil {
		d.leaveOwnerLocked(lease.NodeID, lease.IncarnationID, sessionID)
	}
	d.mu.Unlock()
	if lease != nil && lease.UserID != "" {
		return d.RemoveUserSession(ctx, lease.Namespace, lease.UserID, sessionID)
	}
	return nil
}

// DeleteSessionLeaseIfOwner mirrors the Redis Lua compare-and-delete
// (SessionLeaseOwnerDeleter): the owner compare and the delete commit
// atomically under the directory mutex, and a mismatched owner deletes
// nothing, so the OnLeave tests exercise the same owner-exact semantics as
// the production directory.
func (d *membershipFakeDirectory) DeleteSessionLeaseIfOwner(ctx context.Context, sessionID, nodeID, incarnationID string) (bool, error) {
	d.mu.Lock()
	lease := d.sessionLeases[sessionID]
	if lease == nil || lease.NodeID != nodeID || lease.IncarnationID != incarnationID {
		d.mu.Unlock()
		return false, nil
	}
	delete(d.sessionLeases, sessionID)
	d.deletedSessions = append(d.deletedSessions, sessionID)
	d.leaveOwnerLocked(nodeID, incarnationID, sessionID)
	userID, namespace := lease.UserID, lease.Namespace
	d.mu.Unlock()
	if userID == "" {
		return true, nil
	}
	return true, d.RemoveUserSession(ctx, namespace, userID, sessionID)
}

// CompareAndSwapSessionLease applies CAS semantics over the session lease map
// (CAS(nil) is the first-registration claim). A won ownership change moves
// the owner-set memberships exactly like the production scripts.
func (d *membershipFakeDirectory) CompareAndSwapSessionLease(_ context.Context, expected, desired *ClusterSessionLease, _ time.Duration) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	current := d.sessionLeases[desired.SessionID]
	if !fakeLeaseEqual(current, expected) {
		return false, nil
	}
	if expected != nil && (expected.NodeID != desired.NodeID || expected.IncarnationID != desired.IncarnationID) {
		d.leaveOwnerLocked(expected.NodeID, expected.IncarnationID, desired.SessionID)
	}
	d.joinOwnerLocked(desired.NodeID, desired.IncarnationID, desired.SessionID)
	d.sessionLeases[desired.SessionID] = desired
	return true, nil
}

func (d *membershipFakeDirectory) hasSessionLease(sessionID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.sessionLeases[sessionID]
	return ok
}

// cleanupTestConfig returns the repairer config the three-phase tests drive:
// short presence-grace / resume windows (300ms/500ms) so the executor loop
// completes inside the assertion timeouts while the recorded phases stay
// observable between the segments.
func cleanupTestConfig(nodeID, incarnationID string, onLeave func(nodeID, incarnationID string)) ClusterRepairerConfig {
	return ClusterRepairerConfig{
		NodeID:              nodeID,
		IncarnationID:       incarnationID,
		PresenceGrace:       300 * time.Millisecond,
		CleanupResumeWindow: 500 * time.Millisecond,
		OnLeave:             onLeave,
	}
}

// waitForCleanupCompletion polls until the three-phase cleanup of the dead
// incarnation reached its terminal state: leases released, owner set gone and
// the cleanup record deleted.
func waitForCleanupCompletion(t *testing.T, directory *membershipFakeDirectory, sessionIDs []string, nodeID, incarnationID string) {
	t.Helper()
	require.Eventually(t, func() bool {
		for _, sessionID := range sessionIDs {
			if directory.hasSessionLease(sessionID) {
				return false
			}
		}
		if directory.ownerSetSize(nodeID, incarnationID) != 0 {
			return false
		}
		_, _, exists := directory.cleanupState(nodeID, incarnationID)
		return !exists
	}, 3*time.Second, 5*time.Millisecond, "the three-phase cleanup must reach its terminal state")
}

// TestClusterRepairer_OnLeaveInvalidatesDeadIncarnation is §7.12 adapted to
// the three-phase death cleanup (S1M-11): once a node's lease disappears and
// the departure is confirmed, the executor writes the cleanup record at T0
// (no immediate deletion — the dead owner's sessions are resumable through
// the bypass), then releases the leases at T0+resume_window. The assertion
// property transferred from the old immediate-delete test: the FINAL state
// is identical (dead fencing gone, own leases intact, user index synced,
// owner projection dropped), reached idempotently and owner-exactly.
func TestClusterRepairer_OnLeaveInvalidatesDeadIncarnation(t *testing.T) {
	ctx := context.Background()
	directory := newMembershipFakeDirectory()
	directory.putNodeLease(&ClusterNodeLease{NodeID: "node-self", IncarnationID: "inc-self", ExpiresAt: time.Now().Add(time.Minute)})
	directory.putNodeLease(&ClusterNodeLease{NodeID: "node-b", IncarnationID: "inc-b", ExpiresAt: time.Now().Add(time.Minute)})
	directory.putSessionLease(&ClusterSessionLease{
		SessionID: "sess-b", NodeID: "node-b", IncarnationID: "inc-b",
		UserID: "U1", LeaseVersion: 3,
	})
	directory.putSessionLease(&ClusterSessionLease{
		SessionID: "sess-self", NodeID: "node-self", IncarnationID: "inc-self",
		UserID: "U2", LeaseVersion: 1,
	})
	store := &repairTestQueryStore{}

	var leaves []string
	repairer := NewClusterRepairer(nil, directory, store, cleanupTestConfig("node-self", "inc-self",
		func(nodeID, incarnationID string) { leaves = append(leaves, nodeID+"/"+incarnationID) })).(*clusterRepairer)

	// First beat only primes the alive set — no OnLeave may fire.
	require.NoError(t, repairer.membershipOnce(ctx))
	assert.Empty(t, leaves)
	assert.True(t, directory.hasSessionLease("sess-b"))

	// node-b dies: its node lease disappears. The next beat confirms the
	// departure and starts the cleanup: record-first at T0, no deletion yet.
	directory.deleteNodeLease("node-b", "inc-b")
	require.NoError(t, repairer.membershipOnce(ctx))

	require.Equal(t, []string{"node-b/inc-b"}, leaves, "the departed incarnation must OnLeave exactly once")
	require.Eventually(t, func() bool {
		_, _, exists := directory.cleanupState("node-b", "inc-b")
		return exists
	}, 3*time.Second, 5*time.Millisecond,
		"T0 must write the cleanup record before any deletion (the executor claims asynchronously)")
	_, phase, _ := directory.cleanupState("node-b", "inc-b")
	require.GreaterOrEqual(t, phase, CleanupPhaseDetected)
	assert.True(t, directory.hasSessionLease("sess-self"), "our own leases must be untouched")

	// The executor loop releases at T0+resume_window and finalizes.
	waitForCleanupCompletion(t, directory, []string{"sess-b"}, "node-b", "inc-b")
	assert.False(t, directory.hasSessionLease("sess-b"),
		"the dead incarnation's session fencing must be released in phase 3")
	assert.True(t, directory.hasSessionLease("sess-self"), "our own leases must be untouched")
	assert.Contains(t, directory.removedUsers, userSessionEntry{userID: "U1", sessionID: "sess-b"},
		"releasing the lease must sync the user index")
	assert.Contains(t, store.deleted, ClusterNodeProjection{NodeID: "node-b", IncarnationID: "inc-b"},
		"the dead incarnation's owner projection must be dropped at T0")

	// The fencing is gone: a first-registration CAS(nil) succeeds.
	ok, err := directory.CompareAndSwapSessionLease(ctx, nil, &ClusterSessionLease{
		SessionID: "sess-b", NodeID: "node-c", IncarnationID: "inc-c", LeaseVersion: 1,
	}, time.Minute)
	require.NoError(t, err)
	require.True(t, ok, "CAS(nil) must succeed once the dead incarnation's fencing is released")

	// A later beat with no change must not OnLeave again.
	require.NoError(t, repairer.membershipOnce(ctx))
	require.Len(t, leaves, 1)
}

// TestClusterRepairer_CleanupSurvivesOwnerExactSkips: a session taken over by
// a live node between the record write and the release sweep survives every
// phase (owner-exact), and the taken-over owner-set member is drained only
// from the dead incarnation's set — the new owner's fencing stays intact.
func TestClusterRepairer_CleanupSurvivesOwnerExactSkips(t *testing.T) {
	ctx := context.Background()
	directory := newMembershipFakeDirectory()
	directory.putNodeLease(&ClusterNodeLease{NodeID: "node-self", IncarnationID: "inc-self", ExpiresAt: time.Now().Add(time.Minute)})
	directory.putNodeLease(&ClusterNodeLease{NodeID: "node-b", IncarnationID: "inc-b", ExpiresAt: time.Now().Add(time.Minute)})
	directory.putSessionLease(&ClusterSessionLease{
		SessionID: "sess-gone", NodeID: "node-b", IncarnationID: "inc-b",
		UserID: "U1", LeaseVersion: 3,
	})
	directory.putSessionLease(&ClusterSessionLease{
		SessionID: "sess-taken", NodeID: "node-b", IncarnationID: "inc-b",
		UserID: "U2", LeaseVersion: 5,
	})
	repairer := NewClusterRepairer(nil, directory, nil, cleanupTestConfig("node-self", "inc-self", nil)).(*clusterRepairer)

	// Prime, then kill node-b while node-c takes sess-taken over (the same
	// interleaving a live cluster produces during a crash + resume race).
	require.NoError(t, repairer.membershipOnce(ctx))
	directory.deleteNodeLease("node-b", "inc-b")
	directory.mu.Lock()
	directory.sessionLeases["sess-taken"] = &ClusterSessionLease{
		SessionID: "sess-taken", NodeID: "node-c", IncarnationID: "inc-c",
		UserID: "U2", LeaseVersion: 6,
	}
	directory.leaveOwnerLocked("node-b", "inc-b", "sess-taken")
	directory.joinOwnerLocked("node-c", "inc-c", "sess-taken")
	directory.mu.Unlock()

	require.NoError(t, repairer.membershipOnce(ctx))
	waitForCleanupCompletion(t, directory, []string{"sess-gone"}, "node-b", "inc-b")

	assert.False(t, directory.hasSessionLease("sess-gone"),
		"the lease still naming the dead incarnation must be released")
	assert.True(t, directory.hasSessionLease("sess-taken"),
		"the taken-over lease must survive every phase")
	assert.Equal(t, []string{"sess-gone"}, directory.deletedSessions)
	assert.Contains(t, directory.removedUsers, userSessionEntry{userID: "U1", sessionID: "sess-gone"})
	assert.NotContains(t, directory.removedUsers, userSessionEntry{userID: "U2", sessionID: "sess-taken"},
		"the new owner's user index membership must stay")
}

// TestClusterRepairer_NeverOnLeavesSelf: even if our own node lease is
// missing from a scan (a SCAN hiccup must not invalidate our own fencing),
// no cleanup record may be written and no session released.
func TestClusterRepairer_NeverOnLeavesSelf(t *testing.T) {
	ctx := context.Background()
	directory := newMembershipFakeDirectory()
	directory.putNodeLease(&ClusterNodeLease{NodeID: "node-self", IncarnationID: "inc-self", ExpiresAt: time.Now().Add(time.Minute)})
	directory.putSessionLease(&ClusterSessionLease{
		SessionID: "sess-self", NodeID: "node-self", IncarnationID: "inc-self",
		LeaseVersion: 1,
	})

	var leaves []string
	repairer := NewClusterRepairer(nil, directory, nil, cleanupTestConfig("node-self", "inc-self",
		func(nodeID, incarnationID string) { leaves = append(leaves, nodeID+"/"+incarnationID) })).(*clusterRepairer)

	require.NoError(t, repairer.membershipOnce(ctx))
	directory.deleteNodeLease("node-self", "inc-self")
	require.NoError(t, repairer.membershipOnce(ctx))

	assert.Empty(t, leaves, "the repairer must never OnLeave its own incarnation")
	assert.True(t, directory.hasSessionLease("sess-self"))
	assert.Empty(t, directory.deletedSessions)
	_, _, exists := directory.cleanupState("node-self", "inc-self")
	assert.False(t, exists, "no cleanup record may exist for our own incarnation")
}

// TestClusterRepairer_ExpiredNodeLeaseCountsAsLeft: a lease record whose
// ExpiresAt has passed counts as departed even though the key still exists;
// the three-phase cleanup releases the expired incarnation's sessions.
func TestClusterRepairer_ExpiredNodeLeaseCountsAsLeft(t *testing.T) {
	ctx := context.Background()
	directory := newMembershipFakeDirectory()
	directory.putNodeLease(&ClusterNodeLease{NodeID: "node-self", IncarnationID: "inc-self", ExpiresAt: time.Now().Add(time.Minute)})
	directory.putNodeLease(&ClusterNodeLease{NodeID: "node-b", IncarnationID: "inc-b", ExpiresAt: time.Now().Add(time.Minute)})
	directory.putSessionLease(&ClusterSessionLease{
		SessionID: "sess-b", NodeID: "node-b", IncarnationID: "inc-b",
		LeaseVersion: 1,
	})

	var leaves []string
	repairer := NewClusterRepairer(nil, directory, nil, cleanupTestConfig("node-self", "inc-self",
		func(nodeID, incarnationID string) { leaves = append(leaves, nodeID+"/"+incarnationID) })).(*clusterRepairer)

	require.NoError(t, repairer.membershipOnce(ctx))
	// The lease record lingers but is expired.
	directory.putNodeLease(&ClusterNodeLease{NodeID: "node-b", IncarnationID: "inc-b", ExpiresAt: time.Now().Add(-time.Second)})
	require.NoError(t, repairer.membershipOnce(ctx))

	require.Equal(t, []string{"node-b/inc-b"}, leaves)
	waitForCleanupCompletion(t, directory, []string{"sess-b"}, "node-b", "inc-b")
	assert.False(t, directory.hasSessionLease("sess-b"))
}

// TestClusterRepairer_StableWindowBlocksOnLeave pins the stable window rule
// (S1M-11, design §3.3:281): while a directory error is younger than the
// node lease TTL, OnLeave cleanup must not fire (one slow Redis failover is
// not the whole cluster dying). Once the error ages past the window, the
// next beat proceeds. A 30s Redis outage simulated through the window leaves
// zero false OnLeave.
func TestClusterRepairer_StableWindowBlocksOnLeave(t *testing.T) {
	ctx := context.Background()
	directory := newMembershipFakeDirectory()
	directory.putNodeLease(&ClusterNodeLease{NodeID: "node-self", IncarnationID: "inc-self", ExpiresAt: time.Now().Add(time.Minute)})
	directory.putNodeLease(&ClusterNodeLease{NodeID: "node-b", IncarnationID: "inc-b", ExpiresAt: time.Now().Add(time.Minute)})
	directory.putSessionLease(&ClusterSessionLease{
		SessionID: "sess-b", NodeID: "node-b", IncarnationID: "inc-b",
		LeaseVersion: 1,
	})

	var leaves []string
	repairer := NewClusterRepairer(nil, directory, nil, cleanupTestConfig("node-self", "inc-self",
		func(nodeID, incarnationID string) { leaves = append(leaves, nodeID+"/"+incarnationID) })).(*clusterRepairer)
	require.Equal(t, DefaultNodeLeaseTTL, repairer.cfg.NodeLeaseTTL,
		"the stable window is the node lease TTL (default 20s)")

	require.NoError(t, repairer.membershipOnce(ctx))
	directory.deleteNodeLease("node-b", "inc-b")
	// The directory error is fresh: inside the stable window.
	directory.RecordRedisError(time.Now().Add(-time.Second))
	require.NoError(t, repairer.membershipOnce(ctx))
	assert.Empty(t, leaves, "an error inside the stable window must block OnLeave")
	_, _, exists := directory.cleanupState("node-b", "inc-b")
	assert.False(t, exists, "no cleanup record may be written inside the stable window")
	assert.True(t, directory.hasSessionLease("sess-b"), "no session may be touched inside the window")

	// The error ages past the window: the relay (or the next departure
	// observation) proceeds with the cleanup.
	directory.RecordRedisError(time.Now().Add(-2 * DefaultNodeLeaseTTL))
	require.NoError(t, repairer.membershipOnce(ctx))
	require.Equal(t, []string{"node-b/inc-b"}, leaves,
		"an error older than the stable window must let OnLeave fire")
	waitForCleanupCompletion(t, directory, []string{"sess-b"}, "node-b", "inc-b")
}

// TestClusterRepairer_CleanupRelayThroughPending pins the relay: the first
// executor dies mid-cleanup (its context ends, its lock is gone, the record
// is kept) and a SECOND repairer — which saw the dead incarnation alive —
// continues from the recorded phase, reaching the same terminal state. The
// sim asserts the same property end to end (design §7:739).
func TestClusterRepairer_CleanupRelayThroughPending(t *testing.T) {
	directory := newMembershipFakeDirectory()
	directory.putNodeLease(&ClusterNodeLease{NodeID: "node-self", IncarnationID: "inc-self", ExpiresAt: time.Now().Add(time.Minute)})
	directory.putNodeLease(&ClusterNodeLease{NodeID: "node-b", IncarnationID: "inc-b", ExpiresAt: time.Now().Add(time.Minute)})
	directory.putSessionLease(&ClusterSessionLease{
		SessionID: "sess-b", NodeID: "node-b", IncarnationID: "inc-b",
		UserID: "U1", LeaseVersion: 3,
	})

	var leaves []string
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	defer cancelFirst()
	first := NewClusterRepairer(nil, directory, nil, cleanupTestConfig("node-self", "inc-self",
		func(nodeID, incarnationID string) { leaves = append(leaves, nodeID+"/"+incarnationID) })).(*clusterRepairer)
	// The second repairer sees node-b alive on its priming beat, so its next
	// departure beat picks the cleanup up after the first executor dies.
	second := NewClusterRepairer(nil, directory, nil, cleanupTestConfig("node-c", "inc-c", nil)).(*clusterRepairer)

	require.NoError(t, second.membershipOnce(context.Background()))
	require.NoError(t, first.membershipOnce(firstCtx))
	directory.deleteNodeLease("node-b", "inc-b")
	require.NoError(t, first.membershipOnce(firstCtx))
	require.Equal(t, []string{"node-b/inc-b"}, leaves)

	// The first executor completes the presence segment; the release segment
	// waits on the resume window. Simulate its death: stop its loop, then
	// drop the execution lock it held (the production counterpart is the 300s
	// lock expiry).
	require.Eventually(t, func() bool {
		_, currentPhase, _ := directory.cleanupState("node-b", "inc-b")
		return currentPhase >= CleanupPhasePresenceSwept
	}, 3*time.Second, 5*time.Millisecond, "the first executor must complete the presence segment")
	cancelFirst()
	require.Eventually(t, func() bool {
		first.cleanupMu.Lock()
		entry := first.pending[nodeIncarnation{nodeID: "node-b", incarnationID: "inc-b"}]
		first.cleanupMu.Unlock()
		if entry == nil {
			return true
		}
		entry.mu.Lock()
		defer entry.mu.Unlock()
		return !entry.running
	}, 3*time.Second, 5*time.Millisecond, "the cancelled executor must release its claim")
	directory.mu.Lock()
	delete(directory.cleanupLocks, nodeLeaseMapKey("node-b", "inc-b"))
	directory.mu.Unlock()
	_, recordedPhase, _ := directory.cleanupState("node-b", "inc-b")
	require.GreaterOrEqual(t, recordedPhase, CleanupPhasePresenceSwept,
		"the record must carry the completed segment for the successor")

	// The second repairer's beats relay from the recorded phase and finish.
	require.NoError(t, second.membershipOnce(context.Background()))
	waitForCleanupCompletion(t, directory, []string{"sess-b"}, "node-b", "inc-b")
	assert.False(t, directory.hasSessionLease("sess-b"), "the relay must release the dead incarnation's sessions")
}

// TestClusterRepairer_Lifecycle covers Start/Shutdown of the single ticker
// (short membership period, long repair period) with no fixed sleeps.
func TestClusterRepairer_Lifecycle(t *testing.T) {
	directory := newMembershipFakeDirectory()
	directory.putNodeLease(&ClusterNodeLease{NodeID: "node-self", IncarnationID: "inc-self", ExpiresAt: time.Now().Add(time.Minute)})

	repairer := NewClusterRepairer(nil, directory, nil, ClusterRepairerConfig{
		NodeID:             "node-self",
		IncarnationID:      "inc-self",
		Interval:           time.Hour,
		MembershipInterval: 5 * time.Millisecond,
	})
	require.IsType(t, &clusterRepairer{}, repairer)
	require.NoError(t, repairer.Start(context.Background()))
	require.NoError(t, repairer.Start(context.Background()), "Start must be idempotent")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, repairer.Shutdown(shutdownCtx))
	require.NoError(t, repairer.Shutdown(shutdownCtx), "Shutdown must be idempotent")
}

// TestNewCluster_DerivesSingleRepairer pins §5.3: NewCluster owns exactly one
// repairer, derived from the session directory when the caller does not wire
// one; a directory without lease enumeration yields the no-op repairer.
func TestNewCluster_DerivesSingleRepairer(t *testing.T) {
	t.Parallel()

	runtime, err := NewCluster(ClusterOptions{Enabled: true, NodeID: "node-a", Backend: "memory"}, ClusterDependencies{
		SessionDirectory: &fakeSessionDirectory{},
	})
	require.NoError(t, err)
	require.IsType(t, &noopClusterRepairer{}, runtime.deps.Repairer,
		"a non-listing directory gets the no-op repairer")

	listing, err := NewCluster(ClusterOptions{Enabled: true, NodeID: "node-a", Backend: "memory"}, ClusterDependencies{
		SessionDirectory: newMembershipFakeDirectory(),
	})
	require.NoError(t, err)
	require.IsType(t, &clusterRepairer{}, listing.deps.Repairer,
		"a lease-listing directory gets the real repairer")

	// Exactly one repairer is part of the lifecycle components.
	count := 0
	for _, component := range listing.components() {
		if component == listing.deps.Repairer {
			count++
		}
	}
	require.Equal(t, 1, count, "NewCluster must start exactly one repairer")
}
