package runtime

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/session"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

func intPtr(v int) *int { return &v }

// countingResumeDirectory wraps the fake directory with a read counter for
// the fused resume pipeline, so the slot test can pin "no lease read".
type countingResumeDirectory struct {
	*fakeSessionDirectory
	resumeReads int
}

func (d *countingResumeDirectory) GetSessionResumeState(ctx context.Context, sessionID string) (*ClusterSessionLease, *ClusterSessionSnapshot, map[string]uint64, error) {
	d.resumeReads++
	return d.fakeSessionDirectory.GetSessionResumeState(ctx, sessionID)
}

// TestNode_AdmitConnection_TokenBucket pins the connect token bucket
// (server.limits.max_connects_per_second): over-rate connections are
// rejected with 1–5s guidance, and the bucket refills so later connections
// pass again.
func TestNode_AdmitConnection_TokenBucket(t *testing.T) {
	node := NewNode(&config.Server{Limits: config.Limits{MaxConnectsPerSecond: intPtr(1)}})

	ticket, retryAfter, admitted := node.admitConnection()
	require.True(t, admitted)
	assert.Zero(t, retryAfter)
	ticket.ReleaseAdmission()

	// The bucket holds one token: the immediate second connect is rejected.
	_, retryAfter, admitted = node.admitConnection()
	require.False(t, admitted)
	assert.GreaterOrEqual(t, retryAfter, time.Second)
	assert.LessOrEqual(t, retryAfter, 5*time.Second)

	// The bucket recovers: after the refill window a connect passes again.
	time.Sleep(1100 * time.Millisecond)
	_, _, admitted = node.admitConnection()
	require.True(t, admitted)
}

// TestNode_AdmitConnection_Ceilings pins the pending and total ceilings
// (max_pending_connections / max_connections) and the slot arithmetic: the
// pending slot ends at Connected, the total slot at teardown, and both
// rejections take the same Redirect guidance shape.
func TestNode_AdmitConnection_Ceilings(t *testing.T) {
	node := NewNode(&config.Server{Limits: config.Limits{
		MaxConnections:        1,
		MaxPendingConnections: intPtr(1),
	}})

	first, _, admitted := node.admitConnection()
	require.True(t, admitted)

	// Both ceilings are full with one un-Connected connection.
	_, retryAfter, admitted := node.admitConnection()
	require.False(t, admitted)
	assert.GreaterOrEqual(t, retryAfter, time.Second)
	assert.LessOrEqual(t, retryAfter, 5*time.Second)

	// Connected releases the pending slot, but the total slot still fences.
	first.ReleaseAdmissionPending()
	pending, total := node.admissionConnectionCounts()
	assert.Equal(t, 0, pending)
	assert.Equal(t, 1, total)
	_, _, admitted = node.admitConnection()
	require.False(t, admitted, "the total ceiling still holds")

	// Teardown releases everything.
	first.ReleaseAdmission()
	pending, total = node.admissionConnectionCounts()
	assert.Equal(t, 0, pending)
	assert.Equal(t, 0, total)
	_, _, admitted = node.admitConnection()
	require.True(t, admitted)
}

// TestNode_AdmitConnection_ZeroMeansUnlimited pins the three-key 0=unlimited
// semantics: explicit zeros disable every ceiling (the config Effective*
// resolution maps omitted keys to the active defaults, tested in
// internal/config; the runtime treats 0 as off).
func TestNode_AdmitConnection_ZeroMeansUnlimited(t *testing.T) {
	node := NewNode(&config.Server{Limits: config.Limits{
		MaxConnections:        0,
		MaxPendingConnections: intPtr(0),
		MaxConnectsPerSecond:  intPtr(0),
	}})
	for i := 0; i < 10; i++ {
		ticket, _, admitted := node.admitConnection()
		require.True(t, admitted)
		ticket.ReleaseAdmission()
	}
}

// TestNode_TakeoverRetryAfter pins the design §3.3:285 retry arithmetic:
// remaining < TTL/2 → remaining+1s, otherwise 2s; an expired lease clamps at
// +1s; an absent or ExpiresAt-less lease reads as alive (2s).
func TestNode_TakeoverRetryAfter(t *testing.T) {
	node := NewNode(nil)
	require.Equal(t, DefaultNodeLeaseTTL, node.nodeLeaseTTL)
	node.SetNodeLeaseTTL(20 * time.Second)

	now := time.Now()
	stale := &ClusterNodeLease{ExpiresAt: now.Add(3 * time.Second)}  // < TTL/2 (10s)
	fresh := &ClusterNodeLease{ExpiresAt: now.Add(15 * time.Second)} // ≥ TTL/2
	expired := &ClusterNodeLease{ExpiresAt: now.Add(-2 * time.Second)}

	got := node.takeoverRetryAfter(stale)
	assert.GreaterOrEqual(t, got, 4*time.Second-time.Millisecond*100, "remaining+1s (±clock slack)")
	assert.LessOrEqual(t, got, 4*time.Second+time.Millisecond*100)
	assert.Equal(t, 2*time.Second, node.takeoverRetryAfter(fresh))
	assert.Equal(t, time.Second, node.takeoverRetryAfter(expired), "expired clamps to the +1s floor")
	assert.Equal(t, 2*time.Second, node.takeoverRetryAfter(nil))
	assert.Equal(t, 2*time.Second, node.takeoverRetryAfter(&ClusterNodeLease{}), "no ExpiresAt reads as alive")
}

// resumeSlotTestNode wires the memory-cluster fixture the takeover tests use.
func resumeSlotTestNode(t *testing.T, directory SessionDirectory, bus ClusterCommandBus) (*Node, *session.Session) {
	t.Helper()
	runtime, err := NewCluster(ClusterOptions{Enabled: true, NodeID: "node-a", IncarnationID: "inc-a", Backend: "memory"}, ClusterDependencies{
		SessionDirectory: directory,
		CommandBus:       bus,
		QueryStore:       fakeQueryStore{},
	})
	require.NoError(t, err)
	node := NewNode(nil)
	node.SetCluster(runtime)
	client, _, err := NewClient(context.Background(), node, noopTransport{}, JSONMarshaler{})
	require.NoError(t, err)
	return node, client
}

// TestResumeRemoteSession_SlotExhausted_NoClusterSideEffects pins the S1M-14
// resume concurrency ceiling: an over-limit resume is refused immediately
// with the ServerBusy fast-fail (random 1–5s guidance) and touches no
// cluster state — no lease read, no CAS write, no takeover command. After a
// slot frees up the same resume succeeds.
func TestResumeRemoteSession_SlotExhausted_NoClusterSideEffects(t *testing.T) {
	directory := &countingResumeDirectory{fakeSessionDirectory: &fakeSessionDirectory{
		lease: &ClusterSessionLease{
			SessionID:     "sess-slot",
			NodeID:        "node-b",
			IncarnationID: "inc-b",
			LeaseVersion:  7,
			UserID:        "user-1",
		},
		snapshot: &ClusterSessionSnapshot{
			SessionID: "sess-slot",
			UserID:    "user-1",
			ClientID:  "client-1",
		},
	}}
	bus := &fakeClusterCommandBus{result: &ClusterCommandResult{Status: ClusterCommandStatusSucceeded}}
	node, client := resumeSlotTestNode(t, directory, bus)
	node.SetMaxConcurrentResumes(1)

	// Hold the only slot from outside: the resume must be refused at the
	// budget point, before any directory read.
	require.True(t, node.tryAcquireResumeSlot())

	_, resumed, err := node.resumeRemoteSession(context.Background(), client, "sess-slot", "user-1")
	var busy *session.ServerBusyError
	require.ErrorAs(t, err, &busy)
	require.False(t, resumed)
	assert.GreaterOrEqual(t, busy.RetryAfter, time.Second, "over-limit resumes take the random 1–5s guidance")
	assert.LessOrEqual(t, busy.RetryAfter, 5*time.Second)

	assert.Zero(t, directory.resumeReads, "a slot-refused resume must not read the lease (zero cluster side effects)")
	assert.Zero(t, directory.casCalls, "a slot-refused resume must not CAS the lease")
	assert.Empty(t, bus.commands, "a slot-refused resume must not send a takeover command")

	// The slot frees up: the same resume now succeeds and the takeover path
	// runs (one command, one CAS).
	node.releaseResumeSlot()
	snapshot, resumed, err := node.resumeRemoteSession(context.Background(), client, "sess-slot", "user-1")
	require.NoError(t, err)
	require.True(t, resumed)
	require.NotNil(t, snapshot)
	assert.Len(t, bus.commands, 1)
}

// TestResumeRemoteSession_FailurePathsReleaseSlot pins the release
// discipline: every failure return after the acquisition gives the slot
// back, so a failing resume never leaks node-level concurrency.
func TestResumeRemoteSession_FailurePathsReleaseSlot(t *testing.T) {
	directory := &fakeSessionDirectory{
		lease: &ClusterSessionLease{
			SessionID:     "sess-leak",
			NodeID:        "node-b",
			IncarnationID: "inc-b",
			LeaseVersion:  7,
			UserID:        "user-1",
		},
		snapshot: &ClusterSessionSnapshot{
			SessionID: "sess-leak",
			UserID:    "user-1",
			ClientID:  "client-1",
		},
		forceCasFail: true,
	}
	node, client := resumeSlotTestNode(t, directory, &fakeClusterCommandBus{})
	node.SetMaxConcurrentResumes(1)

	_, resumed, err := node.resumeRemoteSession(context.Background(), client, "sess-leak", "user-1")
	require.Error(t, err)
	require.False(t, resumed)
	require.ErrorIs(t, err, DisconnectStale, "a stale CAS keeps DisconnectStale, not a busy reject")

	// The slot came back: another resume can acquire it.
	require.True(t, node.tryAcquireResumeSlot())
	node.releaseResumeSlot()
}

// TestResumeRemoteSession_TakeoverFailureFastFail pins the return-shape
// transfer of the S1M-14 fast fail: an explicit takeover failure against a
// live old owner keeps the rollback rule but surfaces as ServerBusyError
// with the lease-derived retry guidance.
func TestResumeRemoteSession_TakeoverFailureFastFail(t *testing.T) {
	original := &ClusterSessionLease{
		SessionID:     "sess-fastfail",
		NodeID:        "node-b",
		IncarnationID: "inc-b",
		LeaseVersion:  7,
		UserID:        "user-1",
	}
	directory := &fakeSessionDirectory{
		lease: original,
		nodeLeases: map[string]*ClusterNodeLease{
			// The old owner's lease lapses in 4s — below TTL/2 (10s at the
			// injected 20s horizon): the guidance is remaining+1s ≈ 5s.
			"node-b:inc-b": {NodeID: "node-b", IncarnationID: "inc-b", ExpiresAt: time.Now().Add(4 * time.Second)},
		},
		snapshot: &ClusterSessionSnapshot{
			SessionID:     "sess-fastfail",
			UserID:        "user-1",
			ClientID:      "client-1",
			Subscriptions: []ClusterSubscriptionSnapshot{{Channel: "dev:news"}},
		},
	}
	bus := &fakeClusterCommandBus{result: &ClusterCommandResult{Status: ClusterCommandStatusFailed, ErrorMessage: "takeover rejected"}}
	node, client := resumeSlotTestNode(t, directory, bus)
	node.SetNodeLeaseTTL(20 * time.Second)

	_, resumed, err := node.resumeRemoteSession(context.Background(), client, "sess-fastfail", "user-1")
	var busy *session.ServerBusyError
	require.ErrorAs(t, err, &busy)
	require.False(t, resumed)
	require.ErrorContains(t, busy, "takeover rejected", "the underlying cause stays visible")
	assert.GreaterOrEqual(t, busy.RetryAfter, 5*time.Second-time.Millisecond*100)
	assert.LessOrEqual(t, busy.RetryAfter, 5*time.Second+time.Millisecond*100)

	// The rollback rule is unchanged: the lease went back to the original
	// owner with a fresh epoch.
	lease, err := directory.GetSessionLease(context.Background(), "sess-fastfail")
	require.NoError(t, err)
	require.Equal(t, "node-b", lease.NodeID)
	require.Equal(t, uint64(9), lease.LeaseVersion)

	// The failed resume did not leak its slot.
	require.True(t, node.tryAcquireResumeSlot())
	node.releaseResumeSlot()
}

// TestResumeRemoteSession_UnknownTakeoverFastFail pins the UNKNOWN branch:
// a takeover whose final state is unknown fast-fails with the same
// Redirect{SERVER_BUSY} shape and keeps the ErrSessionTakeoverUnknown chain
// intact for errors.Is callers.
func TestResumeRemoteSession_UnknownTakeoverFastFail(t *testing.T) {
	directory := &fakeSessionDirectory{
		lease: &ClusterSessionLease{
			SessionID:     "sess-unknown",
			NodeID:        "node-b",
			IncarnationID: "inc-b",
			LeaseVersion:  7,
			UserID:        "user-1",
		},
		nodeLeases: map[string]*ClusterNodeLease{
			"node-b:inc-b": {NodeID: "node-b", IncarnationID: "inc-b", ExpiresAt: time.Now().Add(15 * time.Second)},
		},
		snapshot: &ClusterSessionSnapshot{
			SessionID: "sess-unknown",
			UserID:    "user-1",
			ClientID:  "client-1",
		},
	}
	// A non-terminal result with no error reads as UNKNOWN while the old
	// node is alive.
	bus := &fakeClusterCommandBus{result: &ClusterCommandResult{Status: ClusterCommandStatusPending}}
	node, client := resumeSlotTestNode(t, directory, bus)

	_, resumed, err := node.resumeRemoteSession(context.Background(), client, "sess-unknown", "user-1")
	var busy *session.ServerBusyError
	require.ErrorAs(t, err, &busy)
	require.False(t, resumed)
	assert.ErrorIs(t, err, ErrSessionTakeoverUnknown, "the UNKNOWN semantics survive the return-shape change")
	assert.Equal(t, 2*time.Second, busy.RetryAfter, "a freshly renewed lease takes the fixed 2s guidance")

	// UNKNOWN never rolled the lease back — the takeover may have fenced the
	// old owner. The node-a claim stays.
	lease, err := directory.GetSessionLease(context.Background(), "sess-unknown")
	require.NoError(t, err)
	require.Equal(t, "node-a", lease.NodeID)
	require.Equal(t, uint64(8), lease.LeaseVersion)

	require.True(t, node.tryAcquireResumeSlot())
	node.releaseResumeSlot()
}

// TestRecoverSubscription_ReplayBudget pins the node-level shared replay
// budget: with cluster.resume_replay_rate below the batch size the replay
// stretches to the budget (each publication draws one token), delivers every
// publication, and leaves the recover contract untouched.
func TestRecoverSubscription_ReplayBudget(t *testing.T) {
	ctx := context.Background()
	node := NewNode(nil)
	const pubs = 6
	node.SetBroker(&fakeHistoryBroker{pubs: recoveryPubs("budget.ch", 1, pubs)})
	node.SetResumeReplayRate(1) // 1 token/s, burst 1: pubs-1 seconds of throttling
	require.NoError(t, node.Run(ctx))

	start := time.Now()
	msgs := connectOn(t, node, &capturingTransport{}, &clientpb.Connect{
		Version:  testProtocolVersion,
		ClientId: "client-1",
		Subscriptions: []*clientpb.Subscription{
			{Channel: "budget.ch", Recover: true, Fresh: true},
		},
	})
	elapsed := time.Since(start)

	replays := replayPublications(msgs)
	require.Len(t, replays, pubs, "the budget throttles, never drops")
	completes := recoverCompletes(msgs)
	require.Len(t, completes, 1)
	assert.False(t, completes[0].GetTruncated(), "the batch is below the per-request cap")
	// pubs-1 waits of ~1s each (the first token is the burst): a strict lower
	// bound proves the budget engaged; the loose upper bound keeps the test
	// deterministic on a loaded runner.
	assert.GreaterOrEqual(t, elapsed, time.Duration(pubs-1)*time.Second)
	assert.LessOrEqual(t, elapsed, time.Duration(pubs+3)*time.Second)
}

// TestRecoverSubscription_ReplayBudgetDisabled pins the off switch: a
// non-positive rate disables the budget entirely (the injection contract's
// documented disable value).
func TestRecoverSubscription_ReplayBudgetDisabled(t *testing.T) {
	ctx := context.Background()
	node := NewNode(nil)
	node.SetBroker(&fakeHistoryBroker{pubs: recoveryPubs("nobudget.ch", 1, 3)})
	node.SetResumeReplayRate(0)
	require.NoError(t, node.Run(ctx))

	require.Nil(t, node.resumeReplayLimiter, "rate 0 must disable the shared budget")

	msgs := connectOn(t, node, &capturingTransport{}, &clientpb.Connect{
		Version:  testProtocolVersion,
		ClientId: "client-1",
		Subscriptions: []*clientpb.Subscription{
			{Channel: "nobudget.ch", Recover: true, Fresh: true},
		},
	})
	assert.Len(t, replayPublications(msgs), 3)
}

// TestMaxConcurrentResumes_UnlimitedPinsDisable pins that a non-positive
// injection disables the ceiling (the direct-Node users' escape hatch; cmd
// wiring never passes 0 through — it applies the default).
func TestMaxConcurrentResumes_UnlimitedPinsDisable(t *testing.T) {
	node := NewNode(nil)
	require.NotNil(t, node.resumeSlots, "NewNode defaults the ceiling on")
	node.SetMaxConcurrentResumes(0)
	require.Nil(t, node.resumeSlots)
	for i := 0; i < 10; i++ {
		require.True(t, node.tryAcquireResumeSlot())
	}
}
