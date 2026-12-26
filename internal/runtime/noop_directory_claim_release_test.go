package runtime

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/cluster"
)

// TestNoopSessionDirectory_ClaimAndReleaseReturnValues pins the noop
// directory's S1M-09 extensions (SessionStateClaimer / SessionStateReleaser):
// with no remote directory behind the call a claim never succeeds and a
// release never reports a release, so the S1M-10 call sites keep their
// legacy paths on this backend.
func TestNoopSessionDirectory_ClaimAndReleaseReturnValues(t *testing.T) {
	var iface SessionDirectory = &noopSessionDirectory{}

	claimer, ok := iface.(cluster.SessionStateClaimer)
	require.True(t, ok, "noopSessionDirectory must implement SessionStateClaimer")
	claimed, leaseVersion, err := claimer.ClaimSessionState(context.Background(),
		&ClusterSessionLease{SessionID: "sess-noop", NodeID: "node-a", IncarnationID: "inc-a", LeaseVersion: 1},
		&ClusterSessionSnapshot{SessionID: "sess-noop"}, 0)
	require.NoError(t, err)
	require.False(t, claimed, "a claim on the noop directory must never succeed")
	require.Equal(t, uint64(0), leaseVersion)

	releaser, ok := iface.(cluster.SessionStateReleaser)
	require.True(t, ok, "noopSessionDirectory must implement SessionStateReleaser")
	released, err := releaser.ReleaseSessionState(context.Background(), "sess-noop",
		ClusterNodeProjection{NodeID: "node-a", IncarnationID: "inc-a"}, "", "")
	require.NoError(t, err)
	require.False(t, released, "a release on the noop directory must never succeed")
}

// TestNoopSessionDirectory_CleanupCoordinatorZeroValues pins the S1M-11 noop
// extensions (SessionStateCleaner / OwnerSessionLister /
// SessionStateBatchReleaser / OwnerSessionSetRefresher): zero values mean no
// cleanup can ever begin against a noop directory, no owner set exists, and
// every batch release reads as already-absent.
func TestNoopSessionDirectory_CleanupCoordinatorZeroValues(t *testing.T) {
	var directory SessionDirectory = &noopSessionDirectory{}

	cleaner, ok := directory.(SessionStateCleaner)
	require.True(t, ok, "the noop directory implements the cleaner for drop-in use")
	began, detectedAt, phase, err := cleaner.TryBeginSessionCleanup(context.Background(), "node-a", "inc-a")
	require.NoError(t, err)
	assert.False(t, began, "no cleanup can begin without a remote record")
	assert.True(t, detectedAt.IsZero())
	assert.Equal(t, 0, phase, "zero values")
	next, remaining, err := cleaner.AdvanceSessionCleanup(context.Background(), "node-a", "inc-a", time.Now(), CleanupPhaseReleased)
	require.NoError(t, err)
	assert.Equal(t, CleanupPhaseDone, next)
	assert.Equal(t, 0, remaining)

	lister, ok := directory.(OwnerSessionLister)
	require.True(t, ok)
	ids, err := lister.ListOwnerSessions(context.Background(), "node-a", "inc-a")
	require.NoError(t, err)
	assert.Empty(t, ids)

	batch, ok := directory.(SessionStateBatchReleaser)
	require.True(t, ok)
	released, err := batch.ReleaseSessionStates(context.Background(), []*ClusterSessionLease{
		{SessionID: "sess-1"}, {SessionID: "sess-2"},
	}, ClusterNodeProjection{NodeID: "node-a", IncarnationID: "inc-a"})
	require.NoError(t, err)
	assert.Equal(t, []bool{true, true}, released, "no remote state: every release reads as already-absent")

	refresher, ok := directory.(OwnerSessionSetRefresher)
	require.True(t, ok)
	assert.NoError(t, refresher.TouchOwnerSessions(context.Background(), "node-a", "inc-a", time.Hour))
}
