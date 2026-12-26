package session

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newOccupancyGenTestSession builds a session for the occupancy-generation
// bookkeeping tests (S1M-03): the applied-gen table lives on the Session and
// its cleanup rides UntrackChannel and Close.
func newOccupancyGenTestSession(t *testing.T) *Session {
	t.Helper()
	sess, _, err := NewClient(context.Background(), newFakeRuntime(), &mockTransport{}, JSONMarshaler{})
	require.NoError(t, err)
	return sess
}

// TestSession_AdvanceOccupancyGenDedup pins the atomic check-and-advance: the
// first gen applies, any gen not newer than the last applied is refused, and
// channels keep independent sequences.
func TestSession_AdvanceOccupancyGenDedup(t *testing.T) {
	s := newOccupancyGenTestSession(t)

	assert.True(t, s.AdvanceOccupancyGen("ch", 5), "the first gen applies")
	assert.False(t, s.AdvanceOccupancyGen("ch", 4), "an older gen is refused")
	assert.False(t, s.AdvanceOccupancyGen("ch", 5), "a replayed gen is refused")
	assert.True(t, s.AdvanceOccupancyGen("ch", 6), "a newer gen applies")
	assert.True(t, s.AdvanceOccupancyGen("other", 1), "channels are independent")
	assert.False(t, s.AdvanceOccupancyGen("other", 1), "the second channel dedupes on its own sequence")
}

// TestSession_UntrackChannelDropsOccupancyGenEntry pins the exact-unsubscribe
// cleanup: UntrackChannel deletes only that channel's applied-gen entry, so a
// re-join starts without stale state while other channels keep theirs.
func TestSession_UntrackChannelDropsOccupancyGenEntry(t *testing.T) {
	s := newOccupancyGenTestSession(t)
	require.True(t, s.AdvanceOccupancyGen("ch", 5))
	require.True(t, s.AdvanceOccupancyGen("other", 7))

	s.UntrackChannel("ch")
	assert.NotContains(t, s.occupancyGen, "ch", "the channel entry must be gone")
	assert.Contains(t, s.occupancyGen, "other", "unrelated entries survive")

	assert.True(t, s.AdvanceOccupancyGen("ch", 4),
		"after the entry is dropped even an older gen applies again")
}

// TestSession_CloseDropsOccupancyGenTable pins the Close cleanup: the whole
// applied-gen table is dropped with the session, so wildcard-covered channels
// (which UntrackChannel cannot address) do not leak entries past the
// session's lifetime.
func TestSession_CloseDropsOccupancyGenTable(t *testing.T) {
	s := newOccupancyGenTestSession(t)
	require.True(t, s.AdvanceOccupancyGen("a", 5))
	require.True(t, s.AdvanceOccupancyGen("b", 6))
	require.NotNil(t, s.occupancyGen)

	require.NoError(t, s.Close(Disconnect{}))
	assert.Nil(t, s.occupancyGen, "Close must drop the whole table")
}
