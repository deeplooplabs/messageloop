package sim

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/deeplooplabs/messageloop/internal/cluster"
)

// Directory is the simulator's authoritative in-memory session directory: one
// instance is shared by every node in a World, exactly like the Redis
// directory in production. It implements cluster.SessionDirectory plus
// the lease listers the repairer needs (ClusterSessionLeaseLister and
// ClusterNodeLeaseLister) and the S1M-09 node-scoped ownership extensions
// (SessionStateClaimer / SessionStateReleaser).
//
// CompareAndSwapSessionLease uses the production equality predicate
// (SessionID, NodeID, IncarnationID, LeaseVersion — see fakeLeaseEqual and
// the production Lua compareAndSwapSessionLeaseScript) and performs the
// check and the swap atomically under one lock, so two concurrent CAS(nil)
// claims have exactly one winner.
// There is deliberately no unconditional Put: every lease write goes through
// the CAS, like the production hot paths.
//
// The owner-session sets (one set per node incarnation, S1M-09) mirror the
// Redis ml:cluster:owner:{node}:{inc}:sessions keys: every successful lease
// ownership write (claim or CAS) joins the new owner's set and leaves the
// old owner's set, so node-death cleanup can later traverse exactly the dead
// incarnation's sessions (S1M-11). In-memory sets carry no TTL; the expiry
// bookkeeping is Redis-side only.
type Directory struct {
	mu sync.Mutex

	sessionLeases  map[string]*cluster.ClusterSessionLease
	sessionEpochs  map[string]uint64
	snapshots      map[string]*cluster.ClusterSessionSnapshot
	nodeLeases     map[nodeIncarnation]*cluster.ClusterNodeLease
	users          map[string]map[string]struct{}
	ownerSessions  map[nodeIncarnation]map[string]struct{}
	sessionOffsets map[string]map[string]uint64

	// deletedSessionLeases records every DeleteSessionLease call, in order,
	// so tests can assert that a fenced node never unbound the new owner.
	deletedSessionLeases []string

	// Three-phase dead-node cleanup mirror (S1M-11): the cleanup records and
	// the execution locks (holder + expiry deadline) behind the
	// SessionStateCleaner, and the clock the timestamps are taken from (nil →
	// real time). World.SetClock wires the scenario clock so cleanup windows
	// can be advanced deterministically.
	cleanupRecords map[nodeIncarnation]*cleanupRecord
	cleanupLocks   map[nodeIncarnation]*cleanupLock
	clock          *Clock

	// lastRedisErrorAt backs the RedisErrorObserver (S1M-11 stable window);
	// scenarios script it via RecordRedisError.
	lastRedisErrorAt    time.Time
	lastRedisErrorKnown bool

	// sessionLeaseScanCalls counts full ListSessionLeases enumerations so the
	// zero-SCAN assertion (design §7:738) can prove cleanup and self-audit
	// never traverse the whole lease keyspace.
	sessionLeaseScanCalls int
}

// cleanupRecord is the in-memory ml:cluster:cleanup:{node}:{inc} HASH.
type cleanupRecord struct {
	detectedAt time.Time
	phase      int
}

// cleanupLockTTL mirrors the Redis execution lock (SET NX PX 300000): the
// deadline an abandoned executor's peer waits out before resuming from the
// recorded phase.
const cleanupLockTTL = 300 * time.Second

// cleanupLock is one execution lock: the holder identity comes from the
// caller's context (CleanupExecutorID), mirroring the Redis lock value.
type cleanupLock struct {
	holder   string
	deadline time.Time
}

// SetClock wires the scenario clock: cleanup record timestamps and lock
// deadlines are taken from it, so fixtures advance time deterministically.
// Nil (the default) falls back to real time.
func (d *Directory) SetClock(clock *Clock) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.clock = clock
}

func (d *Directory) nowLocked() time.Time {
	if d.clock != nil {
		return d.clock.Now()
	}
	return time.Now()
}

type nodeIncarnation struct {
	nodeID        string
	incarnationID string
}

// NewDirectory returns an empty shared Directory.
func NewDirectory() *Directory {
	return &Directory{
		sessionLeases:  make(map[string]*cluster.ClusterSessionLease),
		sessionEpochs:  make(map[string]uint64),
		snapshots:      make(map[string]*cluster.ClusterSessionSnapshot),
		nodeLeases:     make(map[nodeIncarnation]*cluster.ClusterNodeLease),
		users:          make(map[string]map[string]struct{}),
		ownerSessions:  make(map[nodeIncarnation]map[string]struct{}),
		sessionOffsets: make(map[string]map[string]uint64),
		cleanupRecords: make(map[nodeIncarnation]*cleanupRecord),
		cleanupLocks:   make(map[nodeIncarnation]*cleanupLock),
	}
}

func (d *Directory) Start(context.Context) error    { return nil }
func (d *Directory) Shutdown(context.Context) error { return nil }

// NextSessionEpoch reserves one persistent epoch for sessionID. Like the
// Redis directory, normal CAS operations allocate inline; the counter is not
// cleared by DeleteSessionLease.
func (d *Directory) NextSessionEpoch(_ context.Context, sessionID string) (uint64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.sessionEpochs[sessionID]++
	return d.sessionEpochs[sessionID], nil
}

// PutNodeLease stores the node liveness record under (NodeID, IncarnationID).
func (d *Directory) PutNodeLease(_ context.Context, lease *cluster.ClusterNodeLease, _ time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	copy := *lease
	d.nodeLeases[nodeIncarnation{nodeID: lease.NodeID, incarnationID: lease.IncarnationID}] = &copy
	return nil
}

// GetNodeLease returns the stored node lease, or nil when absent.
func (d *Directory) GetNodeLease(_ context.Context, nodeID, incarnationID string) (*cluster.ClusterNodeLease, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	lease := d.nodeLeases[nodeIncarnation{nodeID: nodeID, incarnationID: incarnationID}]
	if lease == nil {
		return nil, nil
	}
	copy := *lease
	return &copy, nil
}

// DeleteNodeLease drops a node liveness record. It is a fixture helper (the
// production SessionDirectory interface has no node-lease delete: records
// expire by TTL) used to script a dead node without waiting out the TTL.
func (d *Directory) DeleteNodeLease(nodeID, incarnationID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.nodeLeases, nodeIncarnation{nodeID: nodeID, incarnationID: incarnationID})
}

// ListNodeLeases enumerates every stored node lease (ClusterNodeLeaseLister).
func (d *Directory) ListNodeLeases(context.Context) ([]*cluster.ClusterNodeLease, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	leases := make([]*cluster.ClusterNodeLease, 0, len(d.nodeLeases))
	for _, lease := range d.nodeLeases {
		copy := *lease
		leases = append(leases, &copy)
	}
	return leases, nil
}

// CompareAndSwapSessionLease atomically swaps the session lease when the
// current record equals expected on the fencing fields (SessionID, NodeID,
// IncarnationID, LeaseVersion). expected == nil matches an absent record
// (first registration). A failed compare leaves the stored lease untouched.
// On success the owner-session sets follow the lease ownership (S1M-09): the
// session joins the desired owner's set and leaves the expected owner's set
// (no leave when expected is nil — there is no previous owner set to leave),
// mirroring the extended Redis CAS scripts.
func (d *Directory) CompareAndSwapSessionLease(_ context.Context, expected, desired *cluster.ClusterSessionLease, _ time.Duration) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	current := d.sessionLeases[desired.SessionID]
	if !leaseEqual(current, expected) {
		return false, nil
	}
	d.moveOwnerSessionLocked(expected, desired)
	d.allocateEpochLocked(current, expected, desired)
	copy := *desired
	d.sessionLeases[desired.SessionID] = &copy
	return true, nil
}

// CompareAndSwapSessionState implements the optional atomic lease+snapshot
// write (SessionStateCompareAndSwapper, PR-KA-D10 §1.2): the four-field
// compare, the lease swap and the snapshot store commit under the same lock,
// so a failed compare leaves both records untouched. Owner-session set
// bookkeeping is identical to CompareAndSwapSessionLease (S1M-09: both CAS
// scripts are lease ownership write points and must move the owner sets in
// lockstep).
func (d *Directory) CompareAndSwapSessionState(_ context.Context, expected, desired *cluster.ClusterSessionLease, snapshot *cluster.ClusterSessionSnapshot, _, _ time.Duration) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	current := d.sessionLeases[desired.SessionID]
	if !leaseEqual(current, expected) {
		return false, nil
	}
	d.moveOwnerSessionLocked(expected, desired)
	d.allocateEpochLocked(current, expected, desired)
	leaseCopy := *desired
	d.sessionLeases[desired.SessionID] = &leaseCopy
	if snapshot != nil {
		d.snapshots[snapshot.SessionID] = copySnapshot(snapshot)
	}
	return true, nil
}

// moveOwnerSessionLocked mirrors the owner-set section of the extended Redis
// CAS scripts (S1M-09): on a won CAS the session joins the desired owner's
// set, and when an expected owner is named its set loses the member (a
// same-fence refresh removes and re-adds within the same set, which is
// observably identical to the script's idempotent SADD-only path).
func (d *Directory) moveOwnerSessionLocked(expected, desired *cluster.ClusterSessionLease) {
	if expected != nil {
		d.removeOwnerSessionLocked(nodeIncarnation{nodeID: expected.NodeID, incarnationID: expected.IncarnationID}, desired.SessionID)
	}
	d.addOwnerSessionLocked(nodeIncarnation{nodeID: desired.NodeID, incarnationID: desired.IncarnationID}, desired.SessionID)
}

// addOwnerSessionLocked joins sessionID to the owner's session set, creating
// the set on first use (the Redis SADD equivalent).
func (d *Directory) addOwnerSessionLocked(owner nodeIncarnation, sessionID string) {
	sessions := d.ownerSessions[owner]
	if sessions == nil {
		sessions = make(map[string]struct{})
		d.ownerSessions[owner] = sessions
	}
	sessions[sessionID] = struct{}{}
}

// removeOwnerSessionLocked drops sessionID from the owner's session set; an
// empty set is deleted so the mirror never accumulates empty shells.
func (d *Directory) removeOwnerSessionLocked(owner nodeIncarnation, sessionID string) {
	sessions := d.ownerSessions[owner]
	if sessions == nil {
		return
	}
	delete(sessions, sessionID)
	if len(sessions) == 0 {
		delete(d.ownerSessions, owner)
	}
}

// OwnerSessions returns the session IDs currently owned by
// (nodeID, incarnationID), sorted for deterministic assertions. This is the
// in-memory mirror of the ml:cluster:owner:{node}:{inc}:sessions set the
// node-death cleanup will traverse (S1M-11).
func (d *Directory) OwnerSessions(nodeID, incarnationID string) []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	sessions := d.ownerSessions[nodeIncarnation{nodeID: nodeID, incarnationID: incarnationID}]
	result := make([]string, 0, len(sessions))
	for sessionID := range sessions {
		result = append(result, sessionID)
	}
	sort.Strings(result)
	return result
}

// ListOwnerSessions implements OwnerSessionLister over the owner-set mirror
// (S1M-11): cleanup and self-audit enumerate exactly one incarnation's set.
// The in-memory model has no SCAN batching; the zero-full-SCAN assertion is
// pinned via SessionLeaseScanCount instead.
func (d *Directory) ListOwnerSessions(_ context.Context, nodeID, incarnationID string) ([]string, error) {
	return d.OwnerSessions(nodeID, incarnationID), nil
}

// SessionLeaseScanCount reports how many full ListSessionLeases enumerations
// ran. The S1M-11 cleanup and self-audit must never add to it: they traverse
// only single owner sets (design §7:738).
func (d *Directory) SessionLeaseScanCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.sessionLeaseScanCalls
}

// TouchOwnerSessions implements OwnerSessionSetRefresher as a no-op: the
// in-memory owner sets carry no TTL (the expiry bookkeeping is Redis-side
// only), so there is nothing to refresh.
func (d *Directory) TouchOwnerSessions(_ context.Context, _, _ string, _ time.Duration) error {
	return nil
}

// ReleaseSessionStates implements SessionStateBatchReleaser over the
// per-session release mirror: the owner-exact semantics are identical to
// ReleaseSessionState, evaluated per element under one lock (the in-memory
// model has no pipeline batching). Every entry must be non-nil and carry
// SessionID; ownership is re-checked against the stored lease, so a stale
// entry never releases a new owner's state.
func (d *Directory) ReleaseSessionStates(_ context.Context, leases []*cluster.ClusterSessionLease, expectedOwner cluster.ClusterNodeProjection) ([]bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	results := make([]bool, len(leases))
	for i, lease := range leases {
		if lease == nil || lease.SessionID == "" || expectedOwner.NodeID == "" || expectedOwner.IncarnationID == "" {
			continue
		}
		sessionID := lease.SessionID
		if existing := d.sessionLeases[sessionID]; existing != nil &&
			(existing.NodeID != expectedOwner.NodeID || existing.IncarnationID != expectedOwner.IncarnationID) {
			continue
		}
		delete(d.sessionLeases, sessionID)
		delete(d.snapshots, sessionID)
		delete(d.sessionOffsets, sessionID)
		d.removeOwnerSessionLocked(nodeIncarnation{nodeID: expectedOwner.NodeID, incarnationID: expectedOwner.IncarnationID}, sessionID)
		if lease.UserID != "" {
			d.removeUserSessionLocked(lease.Namespace, lease.UserID, sessionID)
		}
		d.deletedSessionLeases = append(d.deletedSessionLeases, sessionID)
		results[i] = true
	}
	return results, nil
}

// TryBeginSessionCleanup implements SessionStateCleaner over the record and
// lock mirrors (S1M-11): acquire the execution lock (with the production
// 300s deadline; the holder is the context's CleanupExecutorID), read —
// creating it record-first at T0 when an owner set exists — the cleanup
// record, and report the recorded state. A lock held by another executor
// refuses with CleanupPhaseBusy; the holder's own re-claim refreshes and
// proceeds. A finished (or never-started) cleanup without an owner set
// refuses with CleanupPhaseDone.
func (d *Directory) TryBeginSessionCleanup(ctx context.Context, nodeID, incarnationID string) (bool, time.Time, int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	owner := nodeIncarnation{nodeID: nodeID, incarnationID: incarnationID}
	now := d.nowLocked()
	holder := cluster.CleanupExecutorID(ctx)
	if lock, held := d.cleanupLocks[owner]; held {
		if now.Before(lock.deadline) {
			if lock.holder != holder {
				return false, time.Time{}, cluster.CleanupPhaseBusy, nil
			}
			lock.deadline = now.Add(cleanupLockTTL)
		} else {
			d.cleanupLocks[owner] = &cleanupLock{holder: holder, deadline: now.Add(cleanupLockTTL)}
		}
	} else {
		d.cleanupLocks[owner] = &cleanupLock{holder: holder, deadline: now.Add(cleanupLockTTL)}
	}
	if record := d.cleanupRecords[owner]; record != nil {
		return true, record.detectedAt, record.phase, nil
	}
	if _, owned := d.ownerSessions[owner]; !owned {
		delete(d.cleanupLocks, owner)
		return false, time.Time{}, cluster.CleanupPhaseDone, nil
	}
	d.cleanupRecords[owner] = &cleanupRecord{detectedAt: now, phase: cluster.CleanupPhaseDetected}
	return true, now, cluster.CleanupPhaseDetected, nil
}

// AdvanceSessionCleanup implements the record-CAS advance of
// SessionStateCleaner (S1M-11): a detectedAt mismatch means another executor
// restarted the cleanup — nothing is written and the record's own state is
// returned. On a match the phase moves forward (monotonic), the lock deadline
// refreshes, and reaching the release phase with an empty owner set finalizes
// atomically (owner set, record and lock all deleted, CleanupPhaseDone).
func (d *Directory) AdvanceSessionCleanup(_ context.Context, nodeID, incarnationID string, detectedAt time.Time, phase int) (int, int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	owner := nodeIncarnation{nodeID: nodeID, incarnationID: incarnationID}
	record := d.cleanupRecords[owner]
	if record == nil {
		return cluster.CleanupPhaseDone, 0, nil
	}
	if !record.detectedAt.Equal(detectedAt) {
		return record.phase, len(d.ownerSessions[owner]), nil
	}
	remaining := len(d.ownerSessions[owner])
	if phase >= cluster.CleanupPhaseReleased && remaining == 0 {
		delete(d.ownerSessions, owner)
		delete(d.cleanupRecords, owner)
		delete(d.cleanupLocks, owner)
		return cluster.CleanupPhaseDone, 0, nil
	}
	if phase > record.phase {
		record.phase = phase
	}
	if lock, held := d.cleanupLocks[owner]; held {
		lock.deadline = d.nowLocked().Add(cleanupLockTTL)
	}
	return record.phase, remaining, nil
}

// ReleaseCleanupLock forcibly drops the execution lock of one cleanup — the
// fixture helper that scripts "the executor died mid-segment" (the production
// counterpart is the 300s lock expiry). The record is kept, so the next
// TryBeginSessionCleanup resumes from the recorded phase.
func (d *Directory) ReleaseCleanupLock(nodeID, incarnationID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.cleanupLocks, nodeIncarnation{nodeID: nodeID, incarnationID: incarnationID})
}

// CleanupState exposes the mirror's cleanup record for scenario assertions:
// detectedAt, phase, and whether the record exists at all.
func (d *Directory) CleanupState(nodeID, incarnationID string) (time.Time, int, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	record := d.cleanupRecords[nodeIncarnation{nodeID: nodeID, incarnationID: incarnationID}]
	if record == nil {
		return time.Time{}, 0, false
	}
	return record.detectedAt, record.phase, true
}

// RecordRedisError scripts a backend error observation for the stable window
// (S1M-11): the in-memory model has no real network, so scenarios inject the
// timestamps directly.
func (d *Directory) RecordRedisError(at time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lastRedisErrorAt = at
	d.lastRedisErrorKnown = true
}

// LastRedisErrorAt implements RedisErrorObserver over the scripted error
// time (S1M-11 stable window).
func (d *Directory) LastRedisErrorAt() (time.Time, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.lastRedisErrorAt, d.lastRedisErrorKnown
}

// allocateEpochLocked mirrors the Redis directory's persistent epoch
// counter: a same-fence refresh keeps the existing version, while every
// ownership change (including rollback, expiry, deletion and recreation)
// allocates a strictly larger version. sessionEpochs is intentionally not
// cleared by DeleteSessionLease.
func (d *Directory) allocateEpochLocked(current, expected, desired *cluster.ClusterSessionLease) {
	if current != nil && expected != nil &&
		current.NodeID == desired.NodeID &&
		current.IncarnationID == desired.IncarnationID &&
		desired.LeaseVersion == expected.LeaseVersion {
		return
	}
	floor := desired.LeaseVersion
	if floor < 1 {
		floor = 1
	}
	if current != nil && current.LeaseVersion+1 > floor {
		floor = current.LeaseVersion + 1
	}
	if d.sessionEpochs[desired.SessionID]+1 > floor {
		floor = d.sessionEpochs[desired.SessionID] + 1
	}
	d.sessionEpochs[desired.SessionID] = floor
	desired.LeaseVersion = floor
}

// leaseEqual mirrors the production lease comparison: only the fencing
// fields (SessionID, NodeID, IncarnationID, LeaseVersion) participate.
func leaseEqual(current, expected *cluster.ClusterSessionLease) bool {
	if current == nil || expected == nil {
		return current == nil && expected == nil
	}
	return current.SessionID == expected.SessionID &&
		current.NodeID == expected.NodeID &&
		current.IncarnationID == expected.IncarnationID &&
		current.LeaseVersion == expected.LeaseVersion
}

// GetSessionLease returns the stored session lease, or nil when absent.
func (d *Directory) GetSessionLease(_ context.Context, sessionID string) (*cluster.ClusterSessionLease, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	lease := d.sessionLeases[sessionID]
	if lease == nil {
		return nil, nil
	}
	copy := *lease
	return &copy, nil
}

// GetSessionLeases returns the stored session leases positionally aligned
// with sessionIDs (SessionLeaseBatchGetter, S1M-03); absent leases are nil.
func (d *Directory) GetSessionLeases(_ context.Context, sessionIDs []string) ([]*cluster.ClusterSessionLease, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	leases := make([]*cluster.ClusterSessionLease, len(sessionIDs))
	for i, sessionID := range sessionIDs {
		lease := d.sessionLeases[sessionID]
		if lease == nil {
			continue
		}
		copy := *lease
		leases[i] = &copy
	}
	return leases, nil
}

// DeleteSessionLease drops the session lease and, like the Redis directory,
// syncs the user index: a lease with a UserID is removed from that user's
// session set.
func (d *Directory) DeleteSessionLease(_ context.Context, sessionID string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if lease := d.sessionLeases[sessionID]; lease != nil && lease.UserID != "" {
		d.removeUserSessionLocked(lease.Namespace, lease.UserID, sessionID)
	}
	delete(d.sessionLeases, sessionID)
	d.deletedSessionLeases = append(d.deletedSessionLeases, sessionID)
	return nil
}

// DeletedSessionLeases returns the session IDs passed to DeleteSessionLease,
// in call order. Tests use it to prove a fenced node never unbound the new
// owner's lease.
func (d *Directory) DeletedSessionLeases() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.deletedSessionLeases...)
}

// DeleteSessionLeaseIfOwner implements SessionLeaseOwnerDeleter with the same
// compare-and-delete semantics as the Redis Lua script: the owner compare and
// the delete commit under the directory lock, so a lease re-owned between a
// caller's stale read and this call is never deleted, and a mismatching owner
// leaves the stored lease untouched.
func (d *Directory) DeleteSessionLeaseIfOwner(_ context.Context, sessionID, nodeID, incarnationID string) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	lease := d.sessionLeases[sessionID]
	if lease == nil || lease.NodeID != nodeID || lease.IncarnationID != incarnationID {
		return false, nil
	}
	if lease.UserID != "" {
		d.removeUserSessionLocked(lease.Namespace, lease.UserID, sessionID)
	}
	delete(d.sessionLeases, sessionID)
	d.deletedSessionLeases = append(d.deletedSessionLeases, sessionID)
	return true, nil
}

// ClaimSessionState implements SessionStateClaimer with the same three
// branches as the Redis claimSessionStateScript (S1M-09, design §3.2 注册):
// an absent lease is registered (epoch allocated, lease + snapshot written,
// owner set joined, user index updated); a lease owned by this node
// incarnation at exactly the locally adopted version is a same-fence re-entry
// (snapshot refreshed, idempotent owner-set join); anything else refuses with
// nothing written. The in-memory model has no TTLs, so the snapshot/owner-set
// expiry arguments only mirror the Redis round trip's writes.
func (d *Directory) ClaimSessionState(_ context.Context, lease *cluster.ClusterSessionLease, snapshot *cluster.ClusterSessionSnapshot, _ time.Duration) (bool, uint64, error) {
	if lease == nil || lease.SessionID == "" {
		return false, 0, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	owner := nodeIncarnation{nodeID: lease.NodeID, incarnationID: lease.IncarnationID}
	current := d.sessionLeases[lease.SessionID]
	if current != nil {
		// Re-entry only for the exact same fence at the locally adopted
		// version; every other state refuses without touching a single key.
		if current.NodeID != lease.NodeID ||
			current.IncarnationID != lease.IncarnationID ||
			current.LeaseVersion != lease.LeaseVersion {
			return false, 0, nil
		}
		if snapshot != nil && snapshot.SessionID != "" {
			d.snapshots[snapshot.SessionID] = copySnapshot(snapshot)
		}
		d.addOwnerSessionLocked(owner, lease.SessionID)
		if lease.UserID != "" {
			d.addUserSessionLocked(lease.Namespace, lease.UserID, lease.SessionID)
		}
		return true, current.LeaseVersion, nil
	}

	// Absent lease: allocate the epoch exactly like the Redis script — the
	// counter is persistent, so released-then-reclaimed sessions never reuse
	// a version (SessionLeaseVersionAllocator semantics).
	d.allocateEpochLocked(nil, nil, lease)
	leaseCopy := *lease
	d.sessionLeases[lease.SessionID] = &leaseCopy
	if snapshot != nil && snapshot.SessionID != "" {
		d.snapshots[snapshot.SessionID] = copySnapshot(snapshot)
	}
	d.addOwnerSessionLocked(owner, lease.SessionID)
	if lease.UserID != "" {
		d.addUserSessionLocked(lease.Namespace, lease.UserID, lease.SessionID)
	}
	return true, lease.LeaseVersion, nil
}

// ReleaseSessionState implements SessionStateReleaser with the owner-exact
// semantics of the Redis releaseSessionStateScript (S1M-09, design §3.2
// 注销): a lease that is absent or still owned by expectedOwner releases
// everything (lease, snapshot, offsets, owner-set member, user-index
// member); a lease re-owned by a concurrent takeover is never touched. The
// persistent epoch counter is deliberately not cleared, like its Redis
// counterpart.
func (d *Directory) ReleaseSessionState(_ context.Context, sessionID string, expectedOwner cluster.ClusterNodeProjection, namespace, userID string) (bool, error) {
	if sessionID == "" || expectedOwner.NodeID == "" || expectedOwner.IncarnationID == "" {
		return false, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if lease := d.sessionLeases[sessionID]; lease != nil &&
		(lease.NodeID != expectedOwner.NodeID || lease.IncarnationID != expectedOwner.IncarnationID) {
		return false, nil
	}
	delete(d.sessionLeases, sessionID)
	delete(d.snapshots, sessionID)
	delete(d.sessionOffsets, sessionID)
	d.removeOwnerSessionLocked(nodeIncarnation{nodeID: expectedOwner.NodeID, incarnationID: expectedOwner.IncarnationID}, sessionID)
	if userID != "" {
		d.removeUserSessionLocked(namespace, userID, sessionID)
	}
	d.deletedSessionLeases = append(d.deletedSessionLeases, sessionID)
	return true, nil
}

// PutSessionOffset records the last delivered offset for one channel of a
// session (the in-memory ml:cluster:session:offsets:{sid} HASH). Scenario
// seeding helper: the production write face (WriteSessionOffsets, S1M-13)
// is what nodes drive at detach and on the periodic flush.
func (d *Directory) PutSessionOffset(sessionID, channel string, offset uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	offsets := d.sessionOffsets[sessionID]
	if offsets == nil {
		offsets = make(map[string]uint64)
		d.sessionOffsets[sessionID] = offsets
	}
	offsets[channel] = offset
}

// SessionOffsets returns a copy of one session's offsets HASH for scenario
// assertions (nil when the session never wrote offsets).
func (d *Directory) SessionOffsets(sessionID string) map[string]uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	stored := d.sessionOffsets[sessionID]
	if len(stored) == 0 {
		return nil
	}
	out := make(map[string]uint64, len(stored))
	for channel, offset := range stored {
		out[channel] = offset
	}
	return out
}

// WriteSessionOffsets implements SessionOffsetWriter over the offsets mirror
// (S1M-13, design §3.2 快照与偏移): non-zero entries are stored per channel,
// zero-valued and empty-channel entries are skipped, and the TTL argument is
// accepted but ignored (the in-memory model has no expiry bookkeeping).
func (d *Directory) WriteSessionOffsets(_ context.Context, sessionID string, offsets map[string]uint64, _ time.Duration) error {
	if sessionID == "" || len(offsets) == 0 {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	stored := d.sessionOffsets[sessionID]
	if stored == nil {
		stored = make(map[string]uint64)
		d.sessionOffsets[sessionID] = stored
	}
	for channel, offset := range offsets {
		if channel == "" || offset == 0 {
			continue
		}
		stored[channel] = offset
	}
	return nil
}

// GetSessionResumeState implements SessionResumeStateGetter as the direct
// in-memory triple read (S1M-13): lease, snapshot and offsets HASH in one
// call under the directory lock, with the same per-value nil semantics as
// the standalone getters (an absent record is nil, an absent offsets HASH is
// a nil map).
func (d *Directory) GetSessionResumeState(_ context.Context, sessionID string) (*cluster.ClusterSessionLease, *cluster.ClusterSessionSnapshot, map[string]uint64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var lease *cluster.ClusterSessionLease
	if stored := d.sessionLeases[sessionID]; stored != nil {
		copy := *stored
		lease = &copy
	}
	var snapshot *cluster.ClusterSessionSnapshot
	if stored := d.snapshots[sessionID]; stored != nil {
		snapshot = copySnapshot(stored)
	}
	var offsets map[string]uint64
	if stored := d.sessionOffsets[sessionID]; len(stored) > 0 {
		offsets = make(map[string]uint64, len(stored))
		for channel, offset := range stored {
			offsets[channel] = offset
		}
	}
	return lease, snapshot, offsets, nil
}

// ListSessionLeases enumerates every stored session lease
// (ClusterSessionLeaseLister). Each call is counted (SessionLeaseScanCount)
// so the S1M-11 zero-full-SCAN assertion can prove the cleanup and the
// self-audit never reach this method.
func (d *Directory) ListSessionLeases(context.Context) ([]*cluster.ClusterSessionLease, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.sessionLeaseScanCalls++
	leases := make([]*cluster.ClusterSessionLease, 0, len(d.sessionLeases))
	for _, lease := range d.sessionLeases {
		copy := *lease
		leases = append(leases, &copy)
	}
	return leases, nil
}

// PutSessionSnapshot stores the resumable session state under SessionID.
func (d *Directory) PutSessionSnapshot(_ context.Context, snapshot *cluster.ClusterSessionSnapshot, _ time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.snapshots[snapshot.SessionID] = copySnapshot(snapshot)
	return nil
}

// GetSessionSnapshot returns the stored snapshot, or nil when absent.
func (d *Directory) GetSessionSnapshot(_ context.Context, sessionID string) (*cluster.ClusterSessionSnapshot, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	snapshot := d.snapshots[sessionID]
	if snapshot == nil {
		return nil, nil
	}
	return copySnapshot(snapshot), nil
}

// DeleteSessionSnapshot drops the stored snapshot.
func (d *Directory) DeleteSessionSnapshot(_ context.Context, sessionID string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.snapshots, sessionID)
	return nil
}

// copySnapshot deep-copies the mutable slices/maps so stored state is never
// aliased with caller state.
func copySnapshot(snapshot *cluster.ClusterSessionSnapshot) *cluster.ClusterSessionSnapshot {
	copy := *snapshot
	copy.Subscriptions = append([]cluster.ClusterSubscriptionSnapshot(nil), snapshot.Subscriptions...)
	if snapshot.ChannelOffsets != nil {
		copy.ChannelOffsets = make(map[string]uint64, len(snapshot.ChannelOffsets))
		for channel, offset := range snapshot.ChannelOffsets {
			copy.ChannelOffsets[channel] = offset
		}
	}
	if snapshot.AuthContext != nil {
		copy.AuthContext = make(map[string]string, len(snapshot.AuthContext))
		for key, value := range snapshot.AuthContext {
			copy.AuthContext[key] = value
		}
	}
	return &copy
}

// AddUserSession records that sessionID currently belongs to (namespace,
// userID). Empty user IDs never enter the index.
func (d *Directory) AddUserSession(_ context.Context, namespace, userID, sessionID string, _ time.Duration) error {
	if userID == "" || sessionID == "" {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.addUserSessionLocked(namespace, userID, sessionID)
	return nil
}

// addUserSessionLocked joins sessionID to the (namespace, userID) index set,
// creating the set on first use.
func (d *Directory) addUserSessionLocked(namespace, userID, sessionID string) {
	key := userIndexKey(namespace, userID)
	sessions := d.users[key]
	if sessions == nil {
		sessions = make(map[string]struct{})
		d.users[key] = sessions
	}
	sessions[sessionID] = struct{}{}
}

// RemoveUserSession drops a session's membership from a (namespace, user)
// index.
func (d *Directory) RemoveUserSession(_ context.Context, namespace, userID, sessionID string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.removeUserSessionLocked(namespace, userID, sessionID)
	return nil
}

func (d *Directory) removeUserSessionLocked(namespace, userID, sessionID string) {
	key := userIndexKey(namespace, userID)
	sessions := d.users[key]
	if sessions == nil {
		return
	}
	delete(sessions, sessionID)
	if len(sessions) == 0 {
		delete(d.users, key)
	}
}

// ListUserSessions returns the indexed session IDs of (namespace, userID) (a
// hint, never authoritative).
func (d *Directory) ListUserSessions(_ context.Context, namespace, userID string) ([]string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	sessions := d.users[userIndexKey(namespace, userID)]
	result := make([]string, 0, len(sessions))
	for sessionID := range sessions {
		result = append(result, sessionID)
	}
	return result, nil
}

// userIndexKey composes the in-memory user index key for a (namespace, user)
// pair; the NUL separator keeps the pair unambiguous.
func userIndexKey(namespace, userID string) string {
	return namespace + "\x00" + userID
}

var (
	_ cluster.SessionDirectory              = (*Directory)(nil)
	_ cluster.SessionLeaseBatchGetter       = (*Directory)(nil)
	_ cluster.SessionStateCompareAndSwapper = (*Directory)(nil)
	_ cluster.SessionLeaseOwnerDeleter      = (*Directory)(nil)
	_ cluster.ClusterSessionLeaseLister     = (*Directory)(nil)
	_ cluster.ClusterNodeLeaseLister        = (*Directory)(nil)
	_ cluster.SessionLeaseVersionAllocator  = (*Directory)(nil)
	_ cluster.SessionStateClaimer           = (*Directory)(nil)
	_ cluster.SessionStateReleaser          = (*Directory)(nil)
	_ cluster.SessionStateCleaner           = (*Directory)(nil)
	_ cluster.OwnerSessionLister            = (*Directory)(nil)
	_ cluster.SessionStateBatchReleaser     = (*Directory)(nil)
	_ cluster.OwnerSessionSetRefresher      = (*Directory)(nil)
	_ cluster.SessionOffsetWriter           = (*Directory)(nil)
	_ cluster.SessionResumeStateGetter      = (*Directory)(nil)
	_ cluster.RedisErrorObserver            = (*Directory)(nil)
)
