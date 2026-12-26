package sim

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/cluster"
)

// TestDirectory_WriteSessionOffsets exercises the sim mirror of the offsets
// HASH write face (S1M-13): non-zero entries are stored per channel, zero
// and empty channels are skipped, and repeated writes merge (HSET
// semantics). The TTL argument is accepted but ignored (the in-memory model
// has no expiry bookkeeping).
func TestDirectory_WriteSessionOffsets(t *testing.T) {
	dir := NewDirectory()
	ctx := context.Background()

	// Empty map: nothing stored.
	require.NoError(t, dir.WriteSessionOffsets(ctx, "sess-1", map[string]uint64{}, time.Hour))
	assert.Nil(t, dir.SessionOffsets("sess-1"))

	require.NoError(t, dir.WriteSessionOffsets(ctx, "sess-1", map[string]uint64{
		"chat.1": 42,
		"chat.2": 0,
		"":       9,
	}, time.Hour))
	assert.Equal(t, map[string]uint64{"chat.1": 42}, dir.SessionOffsets("sess-1"),
		"only non-zero, non-empty channels are mirrored")

	require.NoError(t, dir.WriteSessionOffsets(ctx, "sess-1", map[string]uint64{"chat.1": 50, "chat.3": 7}, time.Hour))
	assert.Equal(t, map[string]uint64{"chat.1": 50, "chat.3": 7}, dir.SessionOffsets("sess-1"))
}

// TestDirectory_GetSessionResumeState exercises the sim mirror of the fused
// resume read (S1M-13): lease + snapshot + offsets in one call with the same
// per-value nil semantics as the standalone getters.
func TestDirectory_GetSessionResumeState(t *testing.T) {
	dir := NewDirectory()
	ctx := context.Background()

	// Everything absent.
	lease, snapshot, offsets, err := dir.GetSessionResumeState(ctx, "sess-1")
	require.NoError(t, err)
	assert.Nil(t, lease)
	assert.Nil(t, snapshot)
	assert.Nil(t, offsets)

	// Seed the triple.
	require.NoError(t, dir.PutSessionSnapshot(ctx, &cluster.ClusterSessionSnapshot{
		SessionID:     "sess-1",
		Subscriptions: []cluster.ClusterSubscriptionSnapshot{{Channel: "chat.1"}},
	}, time.Hour))
	ok, err := dir.CompareAndSwapSessionLease(ctx, nil, testLease("sess-1", "node-a", "inc-a", 1), time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, dir.WriteSessionOffsets(ctx, "sess-1", map[string]uint64{"chat.1": 11}, time.Hour))

	lease, snapshot, offsets, err = dir.GetSessionResumeState(ctx, "sess-1")
	require.NoError(t, err)
	require.NotNil(t, lease)
	assert.Equal(t, uint64(1), lease.LeaseVersion)
	require.NotNil(t, snapshot)
	assert.Equal(t, "sess-1", snapshot.SessionID)
	assert.Equal(t, map[string]uint64{"chat.1": 11}, offsets)

	// Returned values are copies: mutating them must not touch the mirror.
	offsets["chat.1"] = 999
	assert.Equal(t, map[string]uint64{"chat.1": 11}, dir.SessionOffsets("sess-1"))
}
