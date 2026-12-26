package runtime

import (
	"context"
	"testing"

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
