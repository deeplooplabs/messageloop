package runtime

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestExpandUserSessions_SkipsMismatchedLease verifies KD-13: cluster index
// entries are only hints. A session whose lease user no longer matches (or
// whose lease is gone) must not appear in the expansion and must not be
// acted upon.
func TestExpandUserSessions_SkipsMismatchedLease(t *testing.T) {
	ctx := context.Background()
	directory := &fakeSessionDirectory{
		userSessions: map[string][]string{
			"\x00U": {"sess-ok", "sess-poisoned", "sess-gone"},
		},
		leases: map[string]*ClusterSessionLease{
			"sess-ok":       {SessionID: "sess-ok", UserID: "U"},
			"sess-poisoned": {SessionID: "sess-poisoned", UserID: "X"},
			// sess-gone intentionally has no lease.
		},
	}
	runtime, err := NewCluster(ClusterOptions{Enabled: true, NodeID: "node-a", IncarnationID: "inc-a", Backend: "memory"}, ClusterDependencies{
		SessionDirectory: directory,
		CommandBus:       &fakeClusterCommandBus{},
		QueryStore:       fakeQueryStore{},
	})
	require.NoError(t, err)
	node := NewNode(nil)
	node.SetCluster(runtime)

	expanded := node.ExpandUserSessions(ctx, "", "U")
	assert.Equal(t, []string{"sess-ok"}, expanded,
		"mismatched and missing leases must be skipped, no full-cluster SCAN")

	// Expansion must not close or mutate anything: it only resolves IDs.
	assert.Empty(t, directory.removedUsers)
	assert.Len(t, directory.addedUsers, 0)
}

// TestExpandUserSessions_LocalOnlyWithoutCluster verifies that without a
// cluster the expansion relies solely on the local Hub.SessionsByUser and
// never touches a directory.
func TestExpandUserSessions_LocalOnlyWithoutCluster(t *testing.T) {
	ctx := context.Background()
	node := NewNode(nil)
	client := newTestClient(t, "sess-local", "U")
	require.NoError(t, node.AddClient(client))

	expanded := node.ExpandUserSessions(ctx, "", "U")
	assert.Equal(t, []string{"sess-local"}, expanded)

	// Local hub entries are still trusted: a client whose UserID() no longer
	// matches the request (stale shard entry) is filtered by the authoritative
	// client check.
	client.SetUserIDForTest("other")
	assert.Empty(t, node.ExpandUserSessions(ctx, "", "U"),
		"Client.UserID is authoritative even for local hub entries")

	assert.Empty(t, node.ExpandUserSessions(ctx, "", ""), "empty user ID must not scan anything")
}

// batchSessionDirectory wraps fakeSessionDirectory with the
// SessionLeaseBatchGetter extension (S1M-03) and records each batch call, so
// the expansion is proven to take the one-round-trip path and to keep the
// per-lease filter semantics (lease exists, UserID/Namespace match).
type batchSessionDirectory struct {
	*fakeSessionDirectory
	batchCalls [][]string
	// batchErr makes GetSessionLeases fail so the fallback path can be driven.
	batchErr error
}

func (d *batchSessionDirectory) GetSessionLeases(_ context.Context, sessionIDs []string) ([]*ClusterSessionLease, error) {
	d.mu.Lock()
	d.batchCalls = append(d.batchCalls, append([]string(nil), sessionIDs...))
	batchErr := d.batchErr
	d.mu.Unlock()
	if batchErr != nil {
		return nil, batchErr
	}
	leases := make([]*ClusterSessionLease, len(sessionIDs))
	for i, sid := range sessionIDs {
		lease, err := d.GetSessionLease(context.Background(), sid)
		if err != nil {
			continue
		}
		leases[i] = lease
	}
	return leases, nil
}

// TestExpandUserSessions_BatchLeaseLookup pins the S1M-03 batch expansion:
// the directory's GetSessionLeases is preferred, the result is filtered by
// exactly the per-lease semantics (missing lease, user mismatch, namespace
// mismatch are skipped), and one batch call covers the whole index.
func TestExpandUserSessions_BatchLeaseLookup(t *testing.T) {
	ctx := context.Background()
	directory := &batchSessionDirectory{fakeSessionDirectory: &fakeSessionDirectory{
		userSessions: map[string][]string{
			"\x00U": {"sess-ok", "sess-poisoned", "sess-ns", "sess-gone"},
		},
		leases: map[string]*ClusterSessionLease{
			"sess-ok":       {SessionID: "sess-ok", UserID: "U", Namespace: ""},
			"sess-poisoned": {SessionID: "sess-poisoned", UserID: "X", Namespace: ""},
			"sess-ns":       {SessionID: "sess-ns", UserID: "U", Namespace: "other"},
			// sess-gone intentionally has no lease.
		},
	}}
	runtime, err := NewCluster(ClusterOptions{Enabled: true, NodeID: "node-a", IncarnationID: "inc-a", Backend: "memory"}, ClusterDependencies{
		SessionDirectory: directory,
		CommandBus:       &fakeClusterCommandBus{},
		QueryStore:       fakeQueryStore{},
	})
	require.NoError(t, err)
	node := NewNode(nil)
	node.SetCluster(runtime)

	expanded := node.ExpandUserSessions(ctx, "", "U")
	assert.Equal(t, []string{"sess-ok"}, expanded,
		"only the lease that still carries the requested identity survives")

	require.Len(t, directory.batchCalls, 1, "the whole index must be resolved in one batch call")
	assert.ElementsMatch(t, []string{"sess-ok", "sess-poisoned", "sess-ns", "sess-gone"}, directory.batchCalls[0])

	// Batch failures degrade to the per-session reads without changing the
	// result.
	directory.batchErr = errors.New("mget unavailable")
	expanded = node.ExpandUserSessions(ctx, "", "U")
	assert.Equal(t, []string{"sess-ok"}, expanded, "the fallback must apply the same filter")
	require.Len(t, directory.batchCalls, 2, "each expansion attempts the batch path first")
}

// TestExpandUserSessions_FallsBackWithoutBatchGetter pins the interface
// assertion: a directory without SessionLeaseBatchGetter is expanded with the
// per-session reads (the plain fake implements only SessionDirectory).
func TestExpandUserSessions_FallsBackWithoutBatchGetter(t *testing.T) {
	ctx := context.Background()
	directory := &fakeSessionDirectory{
		userSessions: map[string][]string{
			"\x00U": {"sess-ok", "sess-poisoned"},
		},
		leases: map[string]*ClusterSessionLease{
			"sess-ok":       {SessionID: "sess-ok", UserID: "U"},
			"sess-poisoned": {SessionID: "sess-poisoned", UserID: "X"},
		},
	}
	runtime, err := NewCluster(ClusterOptions{Enabled: true, NodeID: "node-a", IncarnationID: "inc-a", Backend: "memory"}, ClusterDependencies{
		SessionDirectory: directory,
		CommandBus:       &fakeClusterCommandBus{},
		QueryStore:       fakeQueryStore{},
	})
	require.NoError(t, err)
	node := NewNode(nil)
	node.SetCluster(runtime)

	assert.Equal(t, []string{"sess-ok"}, node.ExpandUserSessions(ctx, "", "U"))
}

// auditOwnerDirectory backs the self-audit tests (S1M-11 §3): the fake
// directory extended with ONE owner session set mirror (ListOwnerSessions)
// and an owner-exact ReleaseSessionState over the fake's lease map.
type auditOwnerDirectory struct {
	*fakeSessionDirectory

	mu        sync.Mutex
	ownerSets map[string]map[string]struct{}
	released  []string
}

func newAuditOwnerDirectory() *auditOwnerDirectory {
	return &auditOwnerDirectory{ownerSets: make(map[string]map[string]struct{})}
}

func (d *auditOwnerDirectory) addToOwner(nodeID, incarnationID, sessionID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	set, ok := d.ownerSets[nodeID+":"+incarnationID]
	if !ok {
		set = make(map[string]struct{})
		d.ownerSets[nodeID+":"+incarnationID] = set
	}
	set[sessionID] = struct{}{}
}

func (d *auditOwnerDirectory) ListOwnerSessions(_ context.Context, nodeID, incarnationID string) ([]string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	set := d.ownerSets[nodeID+":"+incarnationID]
	ids := make([]string, 0, len(set))
	for sessionID := range set {
		ids = append(ids, sessionID)
	}
	return ids, nil
}

// ReleaseSessionState mirrors the Redis owner-exact release over the fake's
// lease map (SessionStateReleaser): absent lease or matching owner releases
// everything; a foreign owner releases nothing.
func (d *auditOwnerDirectory) ReleaseSessionState(_ context.Context, sessionID string, expectedOwner ClusterNodeProjection, _, _ string) (bool, error) {
	d.mu.Lock()
	lease := d.leases[sessionID]
	if lease != nil && (lease.NodeID != expectedOwner.NodeID || lease.IncarnationID != expectedOwner.IncarnationID) {
		d.mu.Unlock()
		return false, nil
	}
	delete(d.leases, sessionID)
	set := d.ownerSets[expectedOwner.NodeID+":"+expectedOwner.IncarnationID]
	delete(set, sessionID)
	if len(set) == 0 {
		delete(d.ownerSets, expectedOwner.NodeID+":"+expectedOwner.IncarnationID)
	}
	d.mu.Unlock()
	d.mu.Lock()
	d.released = append(d.released, sessionID)
	d.mu.Unlock()
	return true, nil
}

func (d *auditOwnerDirectory) ownerSetSize(nodeID, incarnationID string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.ownerSets[nodeID+":"+incarnationID])
}

// TestClusterSelfAudit_ReleasesOrphans verifies branch A (S1M-11 §3): an
// owner-set member without a local hub session is an orphan and is released
// through the owner-exact release; the gauge counts it, and a member whose
// lease names a foreign owner is left alone (a stale enumeration snapshot).
func TestClusterSelfAudit_ReleasesOrphans(t *testing.T) {
	ctx := context.Background()
	directory := newAuditOwnerDirectory()
	directory.fakeSessionDirectory = &fakeSessionDirectory{leases: map[string]*ClusterSessionLease{
		"sess-orphan": {SessionID: "sess-orphan", NodeID: "node-a", IncarnationID: "inc-a", UserID: "U1", Namespace: "dev"},
		// Foreign-owned: moved sets atomically with a takeover CAS; a stale
		// enumeration may still list it — the release must refuse.
		"sess-moved": {SessionID: "sess-moved", NodeID: "node-b", IncarnationID: "inc-b", UserID: "U2"},
	}}
	directory.addToOwner("node-a", "inc-a", "sess-orphan")
	directory.addToOwner("node-a", "inc-a", "sess-moved")

	node := clusterTestNode(t, directory)
	registry := prometheus.NewRegistry()
	node.SetMetrics(NewMetrics(registry))
	repairer := NewClusterRepairer(node, directory, nil, ClusterRepairerConfig{
		NodeID: "node-a", IncarnationID: "inc-a",
	}).(*clusterRepairer)

	require.NoError(t, repairer.selfAudit(ctx))

	assert.Equal(t, []string{"sess-orphan"}, directory.released,
		"the orphan must be released owner-exactly; the foreign-owned member must stay")
	assert.Equal(t, 1, directory.ownerSetSize("node-a", "inc-a"))
	lease, err := directory.GetSessionLease(ctx, "sess-moved")
	require.NoError(t, err)
	require.NotNil(t, lease, "the foreign-owned member's lease must stay intact")
	require.Equal(t, float64(1), testutil.ToFloat64(node.metrics.ClusterOrphanSessions),
		"the audit must gauge the orphan count of the round")

	// The orphan branch skips sessions this node recently claimed: the
	// ownership write may still be importing the session into the hub.
	node.markRecentClaim("sess-importing")
	directory.mu.Lock()
	directory.leases["sess-importing"] = &ClusterSessionLease{
		SessionID: "sess-importing", NodeID: "node-a", IncarnationID: "inc-a",
	}
	directory.mu.Unlock()
	directory.addToOwner("node-a", "inc-a", "sess-importing")
	require.NoError(t, repairer.selfAudit(ctx))
	assert.NotContains(t, directory.released, "sess-importing",
		"a recently claimed session is mid-import, never an orphan")
}

// TestClusterSelfAudit_ReRegistersMissingLeases verifies branch B1: a local
// attached session missing from the owner set whose lease is gone is
// re-registered through the claim path (lease + owner-set join restored).
func TestClusterSelfAudit_ReRegistersMissingLeases(t *testing.T) {
	ctx := context.Background()
	directory := newAuditOwnerDirectory()
	directory.fakeSessionDirectory = &fakeSessionDirectory{}
	node := clusterTestNode(t, directory)

	client, _, err := NewClient(ctx, node, noopTransport{}, JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs("sess-rereg", "user-rereg", "client-rereg")
	require.NoError(t, node.AddClient(client))
	// The claim wrote the lease (and joined the owner set); drop the lease to
	// simulate a release lost while the attachment stayed live.
	directory.mu.Lock()
	directory.lease = nil
	directory.mu.Unlock()

	repairer := NewClusterRepairer(node, directory, nil, ClusterRepairerConfig{
		NodeID: "node-a", IncarnationID: "inc-a",
		// Disable the registration-age floor so the fresh test session is
		// audited (the sim/production default of 30s would skip it).
		SelfAuditMinAge: -1,
	}).(*clusterRepairer)
	require.NoError(t, repairer.selfAudit(ctx))

	lease, err := directory.GetSessionLease(ctx, "sess-rereg")
	require.NoError(t, err)
	require.NotNil(t, lease, "the audit must re-register the lease through the claim path")
	assert.Equal(t, "node-a", lease.NodeID)
	assert.Equal(t, uint64(1), lease.LeaseVersion)
	assert.Equal(t, SessionAttached, client.State(), "the session must stay attached")
}

// TestClusterSelfAudit_FencesStaleAttachments verifies branch B2 — the lost
// Evict bottom line (design §3.2:224): a local attached session whose lease
// names another incarnation is fenced locally (3502) and removed from the
// hub; the new owner's lease is never touched.
func TestClusterSelfAudit_FencesStaleAttachments(t *testing.T) {
	ctx := context.Background()
	directory := newAuditOwnerDirectory()
	directory.fakeSessionDirectory = &fakeSessionDirectory{}
	node := clusterTestNode(t, directory)

	client, _, err := NewClient(ctx, node, noopTransport{}, JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs("sess-stolen", "user-stolen", "client-stolen")
	require.NoError(t, node.AddClient(client))
	// The session moved: another incarnation owns the lease, the local hub
	// still holds the attachment (the takeover Evict was lost).
	directory.mu.Lock()
	directory.leases = map[string]*ClusterSessionLease{
		"sess-stolen": {SessionID: "sess-stolen", NodeID: "node-b", IncarnationID: "inc-b", LeaseVersion: 7},
	}
	directory.mu.Unlock()

	repairer := NewClusterRepairer(node, directory, nil, ClusterRepairerConfig{
		NodeID:          "node-a",
		IncarnationID:   "inc-a",
		SelfAuditMinAge: -1,
	}).(*clusterRepairer)
	require.NoError(t, repairer.selfAudit(ctx))

	assert.Equal(t, SessionClosed, client.State(), "the stale attachment must be fenced closed (3502)")
	assert.Nil(t, node.Hub().LookupSession("sess-stolen"), "the fenced session must leave the hub")
	lease, err := directory.GetSessionLease(ctx, "sess-stolen")
	require.NoError(t, err)
	require.NotNil(t, lease)
	assert.Equal(t, "node-b", lease.NodeID, "the new owner's lease must stay intact")
	assert.Equal(t, uint64(7), lease.LeaseVersion)
}

// TestClusterSelfAudit_SkipsFreshRegistrations verifies branch C: a local
// session registered less than the floor ago and missing from the owner set
// is skipped (a registration may still be in flight) — no fence, no
// re-register.
func TestClusterSelfAudit_SkipsFreshRegistrations(t *testing.T) {
	ctx := context.Background()
	directory := newAuditOwnerDirectory()
	directory.fakeSessionDirectory = &fakeSessionDirectory{}
	node := clusterTestNode(t, directory)

	client, _, err := NewClient(ctx, node, noopTransport{}, JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs("sess-fresh", "user-fresh", "client-fresh")
	require.NoError(t, node.AddClient(client))
	directory.mu.Lock()
	directory.leases = map[string]*ClusterSessionLease{}
	directory.mu.Unlock()

	repairer := NewClusterRepairer(node, directory, nil, ClusterRepairerConfig{
		NodeID:        "node-a",
		IncarnationID: "inc-a",
		// Default floor (30s): the freshly registered session must be skipped.
	}).(*clusterRepairer)
	require.NoError(t, repairer.selfAudit(ctx))

	assert.Equal(t, SessionAttached, client.State())
	assert.Empty(t, directory.addedUsers, "no re-register side effect may run for a fresh registration")
	lease, err := directory.GetSessionLease(ctx, "sess-fresh")
	require.NoError(t, err)
	assert.Nil(t, lease, "the audit must not re-register a fresh registration")
}

// TestClusterSelfAudit_ForeignLeaseOnFreshAttachment: branch C's age floor
// also guards the fence branch — a fresh session whose lease already names a
// foreign incarnation (a claim refused, registration still settling) is
// skipped, not fenced.
func TestClusterSelfAudit_ForeignLeaseOnFreshAttachment(t *testing.T) {
	ctx := context.Background()
	directory := newAuditOwnerDirectory()
	directory.fakeSessionDirectory = &fakeSessionDirectory{}
	node := clusterTestNode(t, directory)

	client, _, err := NewClient(ctx, node, noopTransport{}, JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs("sess-foreign", "user-foreign", "client-foreign")
	require.NoError(t, node.AddClient(client))
	directory.mu.Lock()
	directory.leases = map[string]*ClusterSessionLease{
		"sess-foreign": {SessionID: "sess-foreign", NodeID: "node-b", IncarnationID: "inc-b", LeaseVersion: 3},
	}
	directory.mu.Unlock()

	repairer := NewClusterRepairer(node, directory, nil, ClusterRepairerConfig{
		NodeID:        "node-a",
		IncarnationID: "inc-a",
	}).(*clusterRepairer)
	require.NoError(t, repairer.selfAudit(ctx))

	assert.Equal(t, SessionAttached, client.State(),
		"the age floor must skip a fresh attachment even against a foreign lease")
}

// TestNewCluster_DerivesSelfAuditRepairer pins the repairer derivation rule
// after S1M-11: a directory that can enumerate one owner set (and a node is
// wired) gets the real repairer even without the full-lease/node-lease
// listers — the self-audit only ever enumerates single owner sets.
func TestNewCluster_DerivesSelfAuditRepairer(t *testing.T) {
	node := NewNode(nil)
	repairer := NewClusterRepairer(node, newAuditOwnerDirectory(), nil, ClusterRepairerConfig{
		NodeID: "node-a", IncarnationID: "inc-a",
	})
	require.IsType(t, &clusterRepairer{}, repairer,
		"an owner-set-listing directory must get the real repairer (self-audit capable)")
}

// gateNodeLeaseDirectory extends the batch fake with the node-lease lister
// the S1M-12 membership view needs, so a real repairer can prime its alive
// set from the fake's scripted nodeLeases map.
type gateNodeLeaseDirectory struct {
	*batchSessionDirectory
}

func (d *gateNodeLeaseDirectory) ListNodeLeases(context.Context) ([]*ClusterNodeLease, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	leases := make([]*ClusterNodeLease, 0, len(d.nodeLeases))
	for _, lease := range d.nodeLeases {
		if lease != nil {
			leases = append(leases, lease)
		}
	}
	return leases, nil
}

// TestExpandUserSessions_OwnerAliveGate pins the S1M-12 owner-liveness
// re-check of the user-index expansion: session leases carry no TTL (their
// liveness derives from the owning node incarnation), so an entry whose
// owner is dead per the membership view AND the conclusive node-lease GET is
// skipped; a view lag the GET vetoes keeps the entry; a view-alive owner is
// never confirmed. Both expansion paths (batch + fallback) apply the same
// filter.
func TestExpandUserSessions_OwnerAliveGate(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	directory := &gateNodeLeaseDirectory{batchSessionDirectory: &batchSessionDirectory{
		fakeSessionDirectory: &fakeSessionDirectory{
			// node-dead's lease is absent: the view AND the conclusive GET
			// both say dead. node-lag's lease exists but joins AFTER the
			// view is primed: view says dead, the GET vetoes.
			nodeLeases: map[string]*ClusterNodeLease{
				"node-live:inc-live": {NodeID: "node-live", IncarnationID: "inc-live", ExpiresAt: now.Add(time.Hour)},
			},
			userSessions: map[string][]string{
				"\x00U": {"sess-live", "sess-lag", "sess-dead", "sess-ownerless"},
			},
			leases: map[string]*ClusterSessionLease{
				"sess-live":      {SessionID: "sess-live", UserID: "U", NodeID: "node-live", IncarnationID: "inc-live"},
				"sess-lag":       {SessionID: "sess-lag", UserID: "U", NodeID: "node-lag", IncarnationID: "inc-lag"},
				"sess-dead":      {SessionID: "sess-dead", UserID: "U", NodeID: "node-dead", IncarnationID: "inc-dead"},
				"sess-ownerless": {SessionID: "sess-ownerless", UserID: "U"},
			},
		},
	}}

	// Prime the membership view BEFORE node-lag's lease appears: the view
	// then says node-lag is dead while the point read says alive.
	repairer := NewClusterRepairer(nil, directory, nil, ClusterRepairerConfig{
		NodeID: "gate-node", IncarnationID: "gate-inc",
	}).(*clusterRepairer)
	require.NoError(t, repairer.membershipOnce(ctx))
	directory.mu.Lock()
	directory.nodeLeases["node-lag:inc-lag"] = &ClusterNodeLease{
		NodeID: "node-lag", IncarnationID: "inc-lag", ExpiresAt: now.Add(time.Hour),
	}
	directory.mu.Unlock()

	runtime, err := NewCluster(ClusterOptions{Enabled: true, NodeID: "gate-node", IncarnationID: "gate-inc", Backend: "memory"}, ClusterDependencies{
		SessionDirectory: directory,
		CommandBus:       &fakeClusterCommandBus{},
		QueryStore:       fakeQueryStore{},
		Repairer:         repairer,
	})
	require.NoError(t, err)
	node := NewNode(nil)
	node.SetCluster(runtime)

	expanded := node.ExpandUserSessions(ctx, "", "U")
	assert.Equal(t, []string{"sess-lag", "sess-live", "sess-ownerless"}, expanded,
		"view-alive, GET-vetoed and ownerless entries stay; only the doubly-dead owner's entry is skipped")

	// The fallback path (per-session reads) applies the identical filter.
	directory.batchErr = errors.New("mget unavailable")
	expanded = node.ExpandUserSessions(ctx, "", "U")
	assert.Equal(t, []string{"sess-lag", "sess-live", "sess-ownerless"}, expanded,
		"the fallback must apply the same owner-liveness filter")
}
