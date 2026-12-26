package runtime_test

// PR-KA-C1 constitution scenarios (spec §5): the fencing contract locked in
// on the deterministic two-node simulator (internal/cluster/sim). These tests
// never touch Redis and never sleep: delivery is synchronous, lost Evicts are
// scripted with Bus.DropNext, and membership beats are driven by direct
// SimMembershipOnce calls.

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/cluster"
	"github.com/deeplooplabs/messageloop/internal/cluster/sim"
	"github.com/deeplooplabs/messageloop/internal/runtime"
	"github.com/deeplooplabs/messageloop/internal/session"
	"github.com/deeplooplabs/messageloop/internal/wire"
	"github.com/deeplooplabs/messageloop/protocol"
)

// simNoopTransport backs the re-attachment in the LocalDetachAttach scenario.
type simNoopTransport struct{}

func (simNoopTransport) Write([]byte) error              { return nil }
func (simNoopTransport) WriteMany(...[]byte) error       { return nil }
func (simNoopTransport) Healthy() error                  { return nil }
func (simNoopTransport) Close(protocol.Disconnect) error { return nil }
func (simNoopTransport) RemoteAddr() string              { return "sim" }

// attachedCount counts, across both nodes, how many hubs hold sessionID in
// the Attached state. The fencing contract allows at most one at any time.
func attachedCount(w *sim.World, sessionID string) int {
	count := 0
	for _, node := range []*runtime.Node{w.A, w.B} {
		if s := node.Hub().LookupSession(sessionID); s != nil && s.State() == session.SessionAttached {
			count++
		}
	}
	return count
}

// requireLease asserts the Directory's current fencing for sessionID.
func requireLease(t *testing.T, w *sim.World, sessionID, nodeID, incarnationID string, version uint64) {
	t.Helper()
	lease, err := w.Dir.GetSessionLease(context.Background(), sessionID)
	require.NoError(t, err)
	require.NotNil(t, lease)
	require.Equal(t, nodeID, lease.NodeID)
	require.Equal(t, incarnationID, lease.IncarnationID)
	require.Equal(t, version, lease.LeaseVersion)
}

// TestSim_StealThenPing (§5.1): A owns sess-1; B wins the cross-node resume
// (CAS v1→v2 + takeover). A's next sync — the ping refresh — must be fenced
// and must not write A's lease back over B's.
func TestSim_StealThenPing(t *testing.T) {
	w := sim.NewWorld()
	ctx := context.Background()

	aClient, err := w.AddClient(w.A, "sess-1", "user-1", "client-1")
	require.NoError(t, err)
	requireLease(t, w, "sess-1", "node-a", "inc-a", 1)

	// B binds the same session: the real resume path claims the lease and the
	// synchronous bus delivers the takeover to A.
	bClient, err := w.NewResumeClient(w.B)
	require.NoError(t, err)
	_, resumed, err := runtime.SimResumeRemoteSession(w.B, ctx, bClient, "sess-1", "user-1")
	require.NoError(t, err)
	require.True(t, resumed)
	requireLease(t, w, "sess-1", "node-b", "inc-b", 2)

	// A's next ping refresh is fenced and writes nothing back.
	err = runtime.SimSyncClusterSessionState(w.A, ctx, aClient)
	require.ErrorIs(t, err, cluster.ErrSessionFenced)
	requireLease(t, w, "sess-1", "node-b", "inc-b", 2)
}

// TestSim_BindThenEvictFences (§5.2): with the bus in default synchronous
// mode, B's Bind delivers the Evict to A: A's session is Fenced (Closed, not
// Detached), evicted from A's hub, and A never unbinds B's lease.
func TestSim_BindThenEvictFences(t *testing.T) {
	w := sim.NewWorld()
	ctx := context.Background()

	aClient, err := w.AddClient(w.A, "sess-1", "user-1", "client-1")
	require.NoError(t, err)
	require.Equal(t, session.SessionAttached, aClient.State())

	bClient, err := w.NewResumeClient(w.B)
	require.NoError(t, err)
	_, resumed, err := runtime.SimResumeRemoteSession(w.B, ctx, bClient, "sess-1", "user-1")
	require.NoError(t, err)
	require.True(t, resumed)

	require.Equal(t, session.SessionClosed, aClient.State(), "evicted session is Fenced, not Detached")
	require.Nil(t, w.A.Hub().LookupSession("sess-1"), "fenced session leaves A's hub")
	requireLease(t, w, "sess-1", "node-b", "inc-b", 2)
	require.Empty(t, w.Dir.DeletedSessionLeases(), "a fenced node must not unbind the new owner's lease")
}

// TestSim_LostEvictNoDual (§5.3): the Evict is dropped, so A keeps serving
// until its next sync observes the fencing loss — but the Directory already
// belongs to B, and at no step is the session Attached on both nodes.
func TestSim_LostEvictNoDual(t *testing.T) {
	w := sim.NewWorld()
	ctx := context.Background()

	aClient, err := w.AddClient(w.A, "sess-1", "user-1", "client-1")
	require.NoError(t, err)

	w.Bus.DropNext() // the takeover Evict to A vanishes
	bClient, err := w.NewResumeClient(w.B)
	require.NoError(t, err)
	_, resumed, err := runtime.SimResumeRemoteSession(w.B, ctx, bClient, "sess-1", "user-1")
	require.NoError(t, err)
	require.True(t, resumed, "the CAS claim survives the lost Evict (the old node has no live node lease)")

	// The Directory is authoritative: B owns the fencing even though A's
	// local attachment is still up (the Evict never arrived).
	requireLease(t, w, "sess-1", "node-b", "inc-b", 2)
	require.Equal(t, session.SessionAttached, aClient.State())
	require.LessOrEqual(t, attachedCount(w, "sess-1"), 1)

	// A learns of the fencing loss on its next sync and fences itself.
	err = runtime.SimSyncClusterSessionState(w.A, ctx, aClient)
	require.ErrorIs(t, err, cluster.ErrSessionFenced)
	require.NoError(t, aClient.Fence(protocol.DisconnectStale))
	require.Equal(t, session.SessionClosed, aClient.State())
	require.Nil(t, w.A.Hub().LookupSession("sess-1"))

	// Only now does B attach the resumed session: the single Attached copy.
	require.NoError(t, w.AttachResumed(w.B, bClient, "sess-1", "user-1", "client-1"))
	require.Equal(t, 1, attachedCount(w, "sess-1"))
	require.Same(t, bClient, w.B.Hub().LookupSession("sess-1"))
	requireLease(t, w, "sess-1", "node-b", "inc-b", 2)
	require.Empty(t, w.Dir.DeletedSessionLeases())
}

// TestSim_LocalDetachAttach (§5.4): a same-node resume window (Detach →
// Attach) keeps the Session pointer, the hub entry, and the Directory
// fencing; it is not a Fence.
func TestSim_LocalDetachAttach(t *testing.T) {
	w := sim.NewWorld()

	client, err := w.AddClient(w.A, "sess-4", "user-4", "client-4")
	require.NoError(t, err)
	require.Equal(t, session.SessionAttached, client.State())

	client.Detach(protocol.Disconnect{Code: 3000, Reason: "transport swap"})
	require.Equal(t, session.SessionDetached, client.State(), "local handover is Detach, never Fence")
	requireLease(t, w, "sess-4", "node-a", "inc-a", 1)

	require.NoError(t, client.Attach(&session.Attachment{
		Transport: simNoopTransport{},
		Marshaler: shared.JSONMarshaler{},
		Protocol:  "ws",
	}))
	require.Equal(t, session.SessionAttached, client.State())

	// The hub entry is the very same Session object, and the Directory
	// fencing never changed hands or version.
	require.Same(t, client, w.A.Hub().LookupSession("sess-4"))
	requireLease(t, w, "sess-4", "node-a", "inc-a", 1)
	require.Empty(t, w.Dir.DeletedSessionLeases())
}

// simCleanupRepairer builds a deterministic cleanup repairer over the world's
// directory: the injected clock switches the repairer into event-driven mode
// (one inline step per membership beat, no goroutines, no real sleeps), and
// the windows are sim-scale seconds instead of the 60s/10m production
// defaults.
func simCleanupRepairer(w *sim.World, nodeID, incarnationID string, presenceGrace, resumeWindow time.Duration) cluster.ClusterRepairer {
	return runtime.NewClusterRepairer(nil, w.Dir, nil, runtime.ClusterRepairerConfig{
		NodeID:              nodeID,
		IncarnationID:       incarnationID,
		Now:                 w.Clock.Now,
		PresenceGrace:       presenceGrace,
		CleanupResumeWindow: resumeWindow,
	})
}

// putSimNodeLease registers a live node lease in the shared directory.
func putSimNodeLease(t *testing.T, w *sim.World, nodeID, incarnationID string) {
	t.Helper()
	require.NoError(t, w.Dir.PutNodeLease(context.Background(), &cluster.ClusterNodeLease{
		NodeID:        nodeID,
		IncarnationID: incarnationID,
		StartedAt:     w.Clock.Now(),
		ExpiresAt:     w.Clock.Now().Add(time.Hour),
	}, time.Hour))
}

// TestSim_DeadNodeOnLeave (§5.5, S1M-11): once A's node lease is gone and the
// departure is confirmed, the executor records T0 WITHOUT deleting anything
// (the dead owner's sessions stay resumable through the bypass), sweeps the
// presence at T0+presence_grace, releases the fencing at T0+resume_window and
// finalizes the record — and the whole cleanup traverses only A's owner set
// (zero full-keyspace SCAN, design §7:738). Afterwards B can claim sess-1
// with CAS(nil).
func TestSim_DeadNodeOnLeave(t *testing.T) {
	w := sim.NewWorld()
	ctx := context.Background()

	_, err := w.AddClient(w.A, "sess-1", "user-1", "client-1")
	require.NoError(t, err)
	require.NoError(t, w.Dir.AddUserSession(ctx, "", "user-1", "sess-1", time.Hour))
	putSimNodeLease(t, w, "node-a", "inc-a")
	putSimNodeLease(t, w, "node-b", "inc-b")

	// The observer runs with the sim clock: beats are explicit steps.
	repairer := simCleanupRepairer(w, "node-b", "inc-b", 30*time.Second, 60*time.Second)

	// First beat only primes the alive set.
	require.NoError(t, runtime.SimMembershipOnce(repairer, ctx))
	requireLease(t, w, "sess-1", "node-a", "inc-a", 1)
	require.NoError(t, w.Clock.Advance(time.Second))

	// A dies; the next beat confirms the departure and records T0 — record
	// first, no deletion: the dead owner's session is still resumable.
	w.Dir.DeleteNodeLease("node-a", "inc-a")
	require.NoError(t, runtime.SimMembershipOnce(repairer, ctx))
	requireLease(t, w, "sess-1", "node-a", "inc-a", 1)
	_, _, recordExists := w.Dir.CleanupState("node-a", "inc-a")
	require.True(t, recordExists, "T0 must write the cleanup record before any deletion")

	// T0 + presence_grace: the presence segment runs, phase 1 recorded; the
	// fencing still stands.
	require.NoError(t, w.Clock.Advance(31*time.Second))
	require.NoError(t, runtime.SimMembershipOnce(repairer, ctx))
	requireLease(t, w, "sess-1", "node-a", "inc-a", 1)
	_, phase, _ := w.Dir.CleanupState("node-a", "inc-a")
	require.Equal(t, cluster.CleanupPhasePresenceSwept, phase)

	// T0 + resume_window: the release segment empties the owner set and the
	// advance finalizes (owner set + record deleted).
	require.NoError(t, w.Clock.Advance(31*time.Second))
	require.NoError(t, runtime.SimMembershipOnce(repairer, ctx))

	lease, err := w.Dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	require.Nil(t, lease, "the release segment invalidates the dead incarnation's fencing")
	sessions, err := w.Dir.ListUserSessions(ctx, "", "user-1")
	require.NoError(t, err)
	require.Empty(t, sessions, "the release syncs the user index")
	require.Empty(t, w.Dir.OwnerSessions("node-a", "inc-a"), "the owner set is gone")
	_, _, recordExists = w.Dir.CleanupState("node-a", "inc-a")
	require.False(t, recordExists, "the cleanup record is finalized away")
	require.Zero(t, w.Dir.SessionLeaseScanCount(),
		"the cleanup must traverse only the dead owner set (zero full SCANs)")

	// B may claim the session — no TTL wait beyond the resume window.
	ok, err := w.Dir.CompareAndSwapSessionLease(ctx, nil, &cluster.ClusterSessionLease{
		SessionID:     "sess-1",
		NodeID:        "node-b",
		IncarnationID: "inc-b",
		LeaseVersion:  1,
	}, time.Hour)
	require.NoError(t, err)
	require.True(t, ok, "CAS(nil) succeeds after the cleanup")
	requireLease(t, w, "sess-1", "node-b", "inc-b", 2)

	// Further beats fire nothing: the cleanup is done.
	require.NoError(t, runtime.SimMembershipOnce(repairer, ctx))
	requireLease(t, w, "sess-1", "node-b", "inc-b", 2)
}

// TestSim_CleanupRelaySegments (design §7:739): the first executor
// interrupts IN EACH SEGMENT — the lock is released, the record is kept — and
// a second executor continues from the recorded phase. The final state is
// identical to a single uninterrupted cleanup.
func TestSim_CleanupRelaySegments(t *testing.T) {
	w := sim.NewWorld()
	ctx := context.Background()

	_, err := w.AddClient(w.A, "sess-relay", "user-relay", "client-relay")
	require.NoError(t, err)
	require.NoError(t, w.Dir.AddUserSession(ctx, "", "user-relay", "sess-relay", time.Hour))
	putSimNodeLease(t, w, "node-a", "inc-a")
	putSimNodeLease(t, w, "node-b", "inc-b")

	// Two executors over the shared directory: node-b starts the cleanup,
	// node-c (identity-only repairer) takes the relay over.
	first := simCleanupRepairer(w, "node-b", "inc-b", 30*time.Second, 60*time.Second)
	second := simCleanupRepairer(w, "node-c", "inc-c", 30*time.Second, 60*time.Second)

	// Both prime their alive view while node-a is alive.
	require.NoError(t, runtime.SimMembershipOnce(first, ctx))
	require.NoError(t, runtime.SimMembershipOnce(second, ctx))
	require.NoError(t, w.Clock.Advance(time.Second))

	// node-a dies; the first executor records T0 and completes the presence
	// segment (one beat per step, clock-driven).
	w.Dir.DeleteNodeLease("node-a", "inc-a")
	require.NoError(t, runtime.SimMembershipOnce(first, ctx))
	require.NoError(t, w.Clock.Advance(31*time.Second))
	require.NoError(t, runtime.SimMembershipOnce(first, ctx))
	_, phase, _ := w.Dir.CleanupState("node-a", "inc-a")
	require.Equal(t, cluster.CleanupPhasePresenceSwept, phase)

	// The first executor dies: its execution lock is dropped, the record
	// stays (the production counterpart is the 300s lock expiry).
	w.Dir.ReleaseCleanupLock("node-a", "inc-a")

	// The second executor's beat picks the record up and waits out the
	// resume window; its next beat (past the window) finishes.
	require.NoError(t, runtime.SimMembershipOnce(second, ctx))
	require.NoError(t, w.Clock.Advance(31*time.Second))
	require.NoError(t, runtime.SimMembershipOnce(second, ctx))

	lease, err := w.Dir.GetSessionLease(ctx, "sess-relay")
	require.NoError(t, err)
	require.Nil(t, lease, "the relay must release the dead incarnation's fencing")
	require.Empty(t, w.Dir.OwnerSessions("node-a", "inc-a"))
	sessions, err := w.Dir.ListUserSessions(ctx, "", "user-relay")
	require.NoError(t, err)
	require.Empty(t, sessions, "the relayed release syncs the user index")
	_, _, recordExists := w.Dir.CleanupState("node-a", "inc-a")
	require.False(t, recordExists, "the relay finalizes the cleanup record")
	require.Zero(t, w.Dir.SessionLeaseScanCount())
}

// TestSim_StableWindowBlocksOnLeave (design §7:738 — a 30s Redis outage
// simulated by the injectable error observation must produce zero OnLeave):
// while the directory error is younger than the node lease TTL, no cleanup
// record is written and no session touched; once the error ages past the
// window, the pending departure proceeds.
func TestSim_StableWindowBlocksOnLeave(t *testing.T) {
	w := sim.NewWorld()
	ctx := context.Background()

	_, err := w.AddClient(w.A, "sess-window", "user-window", "client-window")
	require.NoError(t, err)
	putSimNodeLease(t, w, "node-a", "inc-a")
	putSimNodeLease(t, w, "node-b", "inc-b")

	repairer := simCleanupRepairer(w, "node-b", "inc-b", 30*time.Second, 60*time.Second)
	require.NoError(t, runtime.SimMembershipOnce(repairer, ctx))
	require.NoError(t, w.Clock.Advance(time.Second))

	w.Dir.DeleteNodeLease("node-a", "inc-a")
	// A fresh directory error (1s old) blocks the OnLeave: zero cleanup.
	w.Dir.RecordRedisError(w.Clock.Now().Add(-time.Second))
	require.NoError(t, runtime.SimMembershipOnce(repairer, ctx))
	requireLease(t, w, "sess-window", "node-a", "inc-a", 1)
	_, _, recordExists := w.Dir.CleanupState("node-a", "inc-a")
	require.False(t, recordExists, "the stable window must block the T0 record")

	// The error ages past the node lease TTL (20s): the pending departure
	// proceeds on the next beat.
	w.Dir.RecordRedisError(w.Clock.Now().Add(-2 * runtime.DefaultNodeLeaseTTL))
	require.NoError(t, runtime.SimMembershipOnce(repairer, ctx))
	_, _, recordExists = w.Dir.CleanupState("node-a", "inc-a")
	require.True(t, recordExists, "an error older than the stable window must let T0 land")
	requireLease(t, w, "sess-window", "node-a", "inc-a", 1)
}

// TestSim_LostEvictSelfAuditFences (design §7:740): the takeover Evict is
// trimmed from the command-bus inbox, so A keeps serving a session the
// Directory already gave to B. The node self-audit (S1M-11 §3) is the bottom
// line: within one reconcile pass A's stale attachment is fenced (3502) and
// the new owner's lease stays intact.
func TestSim_LostEvictSelfAuditFences(t *testing.T) {
	w := sim.NewWorld()
	ctx := context.Background()

	aClient, err := w.AddClient(w.A, "sess-evict", "user-evict", "client-evict")
	require.NoError(t, err)

	w.Bus.DropNext() // the takeover Evict to A vanishes
	bClient, err := w.NewResumeClient(w.B)
	require.NoError(t, err)
	_, resumed, err := runtime.SimResumeRemoteSession(w.B, ctx, bClient, "sess-evict", "user-evict")
	require.NoError(t, err)
	require.True(t, resumed)
	requireLease(t, w, "sess-evict", "node-b", "inc-b", 2)
	require.Equal(t, session.SessionAttached, aClient.State(),
		"the Evict never arrived: A's stale attachment is still up")

	// A's self-audit: the session is in A's hub, missing from A's owner set,
	// and the lease names B — fence locally. The registration-age floor is
	// disabled for the scenario (the production default is 30s).
	repairer := runtime.NewClusterRepairer(w.A, w.Dir, nil, runtime.ClusterRepairerConfig{
		NodeID:          "node-a",
		IncarnationID:   "inc-a",
		Now:             w.Clock.Now,
		SelfAuditMinAge: -1,
	})
	require.NoError(t, runtime.SimSelfAuditOnce(repairer, ctx))

	require.Equal(t, session.SessionClosed, aClient.State(),
		"the self-audit must fence the stale attachment (3502)")
	require.Nil(t, w.A.Hub().LookupSession("sess-evict"), "the fenced session leaves A's hub")
	requireLease(t, w, "sess-evict", "node-b", "inc-b", 2)
	require.Empty(t, w.Dir.DeletedSessionLeases(),
		"the self-audit must never unbind the new owner's lease")

	// B attaches the resumed session: the single Attached copy.
	require.NoError(t, w.AttachResumed(w.B, bClient, "sess-evict", "user-evict", "client-evict"))
	require.Equal(t, 1, attachedCount(w, "sess-evict"))
}

// TestSim_SelfAuditReleasesOrphans (design §3.2 orphan branch): an owner-set
// member this node owns without a local hub session is an orphan — released
// owner-exactly; a member the hub holds is not, and a mid-import session
// (recently claimed) is skipped.
func TestSim_SelfAuditReleasesOrphans(t *testing.T) {
	w := sim.NewWorld()
	ctx := context.Background()

	// A live local session (its owner-set membership exists — the audit must
	// not touch it) and a directory-side orphan nobody serves locally.
	_, err := w.AddClient(w.A, "sess-live", "user-live", "client-live")
	require.NoError(t, err)
	orphanLease := &cluster.ClusterSessionLease{
		SessionID: "sess-orphan", NodeID: "node-a", IncarnationID: "inc-a",
		UserID: "user-orphan", Namespace: "", LeaseVersion: 1,
	}
	claimed, _, err := w.Dir.ClaimSessionState(ctx, orphanLease,
		&cluster.ClusterSessionSnapshot{SessionID: "sess-orphan"}, time.Hour)
	require.NoError(t, err)
	require.True(t, claimed)
	require.NoError(t, w.Dir.AddUserSession(ctx, "", "user-orphan", "sess-orphan", time.Hour))
	require.Contains(t, w.Dir.OwnerSessions("node-a", "inc-a"), "sess-orphan")

	// The audit must not touch the live session and must release the orphan.
	repairer := runtime.NewClusterRepairer(w.A, w.Dir, nil, runtime.ClusterRepairerConfig{
		NodeID:          "node-a",
		IncarnationID:   "inc-a",
		Now:             w.Clock.Now,
		SelfAuditMinAge: -1,
	})
	require.NoError(t, runtime.SimSelfAuditOnce(repairer, ctx))

	require.NotContains(t, w.Dir.OwnerSessions("node-a", "inc-a"), "sess-orphan",
		"the orphan's owner-set member must be released")
	lease, err := w.Dir.GetSessionLease(ctx, "sess-orphan")
	require.NoError(t, err)
	require.Nil(t, lease, "the orphan's lease must be released")
	sessions, err := w.Dir.ListUserSessions(ctx, "", "user-orphan")
	require.NoError(t, err)
	require.Empty(t, sessions, "the orphan's user index entry must go")
	require.Contains(t, w.Dir.OwnerSessions("node-a", "inc-a"), "sess-live",
		"the live local session must stay owned")
	liveLease, err := w.Dir.GetSessionLease(ctx, "sess-live")
	require.NoError(t, err)
	require.NotNil(t, liveLease, "the live local session's lease must stay intact")
}

// TestSim_CasNilOnlyOneWins (§5.6): two nodes race CAS(nil) for the same
// session on the shared Directory; exactly one claim succeeds and the loser
// cannot overwrite the winner's lease.
func TestSim_CasNilOnlyOneWins(t *testing.T) {
	w := sim.NewWorld()
	ctx := context.Background()

	claim := func(nodeID, incarnationID string) *cluster.ClusterSessionLease {
		return &cluster.ClusterSessionLease{
			SessionID:     "sess-1",
			NodeID:        nodeID,
			IncarnationID: incarnationID,
			LeaseVersion:  1,
		}
	}

	results := make([]bool, 2)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, owner := range [][2]string{{"node-a", "inc-a"}, {"node-b", "inc-b"}} {
		wg.Add(1)
		go func(i int, nodeID, incarnationID string) {
			defer wg.Done()
			<-start
			ok, err := w.Dir.CompareAndSwapSessionLease(ctx, nil, claim(nodeID, incarnationID), time.Hour)
			require.NoError(t, err)
			results[i] = ok
		}(i, owner[0], owner[1])
	}
	close(start)
	wg.Wait()

	require.True(t, results[0] != results[1], "exactly one CAS(nil) may win: %v", results)
	winner := "node-a"
	if results[1] {
		winner = "node-b"
	}
	lease, err := w.Dir.GetSessionLease(ctx, "sess-1")
	require.NoError(t, err)
	require.Equal(t, winner, lease.NodeID, "the loser must not overwrite the winner's lease")
	require.Equal(t, uint64(1), lease.LeaseVersion)
}

// TestSim_ClaimAndReleaseOwnerSets (S1M-10 §2/§5 caller cutover): AddClient
// registers through the one-round-trip claim (owner set + user index joined
// by the script, adopted epoch recorded on the session) and the close path
// releases through the owner-exact release (owner-set member, user-set
// member, lease, snapshot and offsets all go in one step).
func TestSim_ClaimAndReleaseOwnerSets(t *testing.T) {
	w := sim.NewWorld()
	ctx := context.Background()

	client, err := w.AddClient(w.A, "sess-cutover", "user-cutover", "client-cutover")
	require.NoError(t, err)
	requireLease(t, w, "sess-cutover", "node-a", "inc-a", 1)

	// The claim joined both sets and the client adopted the granted epoch.
	require.Contains(t, w.Dir.OwnerSessions("node-a", "inc-a"), "sess-cutover")
	sessions, err := w.Dir.ListUserSessions(ctx, "", "user-cutover")
	require.NoError(t, err)
	require.Contains(t, sessions, "sess-cutover")
	require.Equal(t, uint64(1), client.SnapshotIdentity().LeaseVersion)

	// A same-fence re-entry (the subscribe saga path) keeps the fencing.
	require.NoError(t, runtime.SimSyncClusterSessionState(w.A, ctx, client))
	requireLease(t, w, "sess-cutover", "node-a", "inc-a", 1)
	require.Contains(t, w.Dir.OwnerSessions("node-a", "inc-a"), "sess-cutover")

	// The close path releases everything in one owner-exact round trip.
	require.NoError(t, client.Close(protocol.Disconnect{}))
	require.Nil(t, w.A.Hub().LookupSession("sess-cutover"), "the hub entry must go")
	lease, err := w.Dir.GetSessionLease(ctx, "sess-cutover")
	require.NoError(t, err)
	require.Nil(t, lease, "the release deletes the lease")
	snapshot, err := w.Dir.GetSessionSnapshot(ctx, "sess-cutover")
	require.NoError(t, err)
	require.Nil(t, snapshot, "the release deletes the snapshot")
	require.Empty(t, w.Dir.OwnerSessions("node-a", "inc-a"), "the owner-set member must go")
	sessions, err = w.Dir.ListUserSessions(ctx, "", "user-cutover")
	require.NoError(t, err)
	require.Empty(t, sessions, "the user-set member must go")
}
