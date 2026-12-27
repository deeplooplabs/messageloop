package occupancy

// PRR-09 memory-store data semantics: the record's data map is copied in
// and out (a caller-side mutation never reaches the store or another
// reader), UpdateData replaces whole and reports ErrNotPresent for members
// without a record, and a re-Add without data carries the stored data
// forward while a fresh join after Remove starts clean.

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMemoryPresenceStore_DataCopySemantics(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryPresenceStore()
	const ch = "data.copy.ch"

	in := map[string]string{"status": "typing"}
	require.NoError(t, store.Add(ctx, ch, &PresenceInfo{ClientID: "c1", UserID: "u1", Data: in}))

	// Copy-in: mutating the caller's map after Add must not reach the store.
	in["status"] = "mutated"
	got, err := store.Get(ctx, ch)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"status": "typing"}, got["c1"].Data,
		"the store must deep-copy the data map on Add")

	// Copy-out: mutating a returned record's map must not reach the store.
	got["c1"].Data["injected"] = "x"
	got2, err := store.Get(ctx, ch)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"status": "typing"}, got2["c1"].Data,
		"the store must hand out deep copies of the data map")

	// UpdateData replaces whole, never merges.
	require.NoError(t, store.UpdateData(ctx, ch, "c1", map[string]string{"v": "2"}))
	got3, err := store.Get(ctx, ch)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"v": "2"}, got3["c1"].Data)

	// UpdateData copies its input: a later caller mutation stays out.
	live := map[string]string{"k": "v"}
	require.NoError(t, store.UpdateData(ctx, ch, "c1", live))
	live["k"] = "changed"
	got4, err := store.Get(ctx, ch)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"k": "v"}, got4["c1"].Data)

	// A member without a record is ErrNotPresent.
	require.ErrorIs(t, store.UpdateData(ctx, ch, "ghost", nil), ErrNotPresent)
	require.ErrorIs(t, store.UpdateData(ctx, "other.ch", "c1", nil), ErrNotPresent)
}

func TestMemoryPresenceStore_ReAddCarriesDataForward(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryPresenceStore()
	const ch = "data.readd.ch"

	require.NoError(t, store.Add(ctx, ch, &PresenceInfo{ClientID: "c1", UserID: "u1"}))
	require.NoError(t, store.UpdateData(ctx, ch, "c1", map[string]string{"status": "afk"}))

	// Re-Add without data (the subscribe refresh / cluster restore shape)
	// keeps the member's data.
	require.NoError(t, store.Add(ctx, ch, &PresenceInfo{ClientID: "c1", UserID: "u1"}))
	got, err := store.Get(ctx, ch)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"status": "afk"}, got["c1"].Data,
		"a re-Add without data must carry the stored data forward")

	// A re-Add WITH data overwrites (the caller is explicit).
	require.NoError(t, store.Add(ctx, ch, &PresenceInfo{ClientID: "c1", UserID: "u1", Data: map[string]string{"n": "1"}}))
	got, err = store.Get(ctx, ch)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"n": "1"}, got["c1"].Data)

	// A fresh join after Remove starts clean: the record was deleted.
	require.NoError(t, store.Remove(ctx, ch, "c1"))
	require.NoError(t, store.Add(ctx, ch, &PresenceInfo{ClientID: "c1", UserID: "u1"}))
	got, err = store.Get(ctx, ch)
	require.NoError(t, err)
	require.Empty(t, got["c1"].Data, "a fresh join after Remove has no data")
}
