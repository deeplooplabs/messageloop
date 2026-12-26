package runtime

import (
	"context"
	"errors"
	"testing"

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

// repairListerDirectory backs the repairer test with lease enumeration.
type repairListerDirectory struct {
	*fakeSessionDirectory
	leases []*ClusterSessionLease
}

func (d *repairListerDirectory) ListSessionLeases(context.Context) ([]*ClusterSessionLease, error) {
	return d.leases, nil
}

// TestClusterUserIndexRepairer_RebuildsMemberships verifies the repairer's
// user-index pass: it SCANs the lease prefix and re-adds memberships for
// non-empty users. S1M-10: session leases carry no TTL, so the old
// "skip expired leases" rule is gone — every non-anonymous lease is
// re-indexed (stale entries are filtered at expansion time).
func TestClusterUserIndexRepairer_RebuildsMemberships(t *testing.T) {
	ctx := context.Background()
	directory := &repairListerDirectory{
		fakeSessionDirectory: &fakeSessionDirectory{},
		leases: []*ClusterSessionLease{
			{SessionID: "sess-1", UserID: "U1"},
			{SessionID: "sess-anon", UserID: ""},
			{SessionID: "sess-2", UserID: "U3"},
		},
	}
	repairer := NewClusterRepairer(nil, directory, nil, ClusterRepairerConfig{})
	require.IsType(t, &clusterRepairer{}, repairer, "a lease-listing directory must not get the no-op repairer")

	// Drive the repair pass directly instead of waiting on the ticker.
	require.NoError(t, repairer.(*clusterRepairer).repairOnce(ctx))

	ids, err := directory.ListUserSessions(ctx, "", "U1")
	require.NoError(t, err)
	assert.Equal(t, []string{"sess-1"}, ids)
	ids, err = directory.ListUserSessions(ctx, "", "U3")
	require.NoError(t, err)
	assert.Equal(t, []string{"sess-2"}, ids, "every non-anonymous lease must be re-indexed (no TTL filter since S1M-10)")
	for _, entry := range directory.addedUsers {
		assert.NotEqual(t, "sess-anon", entry.sessionID, "anonymous leases must never enter the index")
	}

	// A directory without lease enumeration (and no node/store) gets a no-op
	// repairer.
	noop := NewClusterRepairer(nil, &fakeSessionDirectory{}, nil, ClusterRepairerConfig{})
	require.IsType(t, &noopClusterRepairer{}, noop)
}
