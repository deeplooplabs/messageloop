package runtime

import (
	"context"
	"os"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// TestOccupancy_GenZeroOrNilEventDropped pins B2 §4/§5.2: gen==0 and nil
// Event are invalid occupancy events and must be dropped on the receiver
// without delivery and without failing Join/Leave.
func TestOccupancy_GenZeroOrNilEventDropped(t *testing.T) {
	node := NewNode(nil)
	require.NoError(t, node.Run(context.Background()))
	const ch = "invalid.occ.ch"
	_, transport := connectAndSubscribe(t, node, "client-a", &clientpb.Subscription{Channel: ch})
	transport.messages = nil

	for _, evt := range []OccupancyEvent{
		{Gen: 0, Event: &clientpb.PresenceEvent{Action: PresenceActionJoin, Info: &sharedv2.PresenceInfo{SessionId: "s"}}},
		{Gen: 1, Event: nil},
		{Gen: 0, Event: nil},
		{Gen: 1, Event: &clientpb.PresenceEvent{Action: PresenceActionJoin, Info: &sharedv2.PresenceInfo{SessionId: ""}}},
	} {
		require.NoError(t, node.onOccupancy(ch, evt),
			"an invalid or session-less occupancy must be dropped, never delivered")
	}
	require.Empty(t, presenceEventsOf(t, transport),
		"gen==0, nil-event and empty-session occupancy events must not reach clients")
}

// TestOccupancy_ErrLateOccupancyIsASentinel pins the exported sentinel used
// to count late events on the receiver. Since S1M-03 the applied-gen state
// lives on the subject session, so the subject is attached as a real local
// session for the dedup path to have state to compare against.
func TestOccupancy_ErrLateOccupancyIsASentinel(t *testing.T) {
	node := NewNode(nil)

	const ch = "late.sentinel.ch"
	subject := newTestClient(t, "sess-late", "U")
	require.NoError(t, node.AddClient(subject))

	base := OccupancyEvent{
		Event: &clientpb.PresenceEvent{Channel: ch, Action: PresenceActionJoin,
			Info: &sharedv2.PresenceInfo{SessionId: "sess-late"}},
	}
	require.NoError(t, node.onOccupancy(ch, OccupancyEvent{Event: base.Event, Gen: 11}))
	err := node.onOccupancy(ch, OccupancyEvent{Event: base.Event, Gen: 10})
	require.ErrorIs(t, err, ErrLateOccupancy)
}

// TestOccupancy_LateEventCountsGenDiscard verifies D3: a late occupancy event
// (an equal or older generation already applied for the session) increments
// occupancy_gen_discard_total instead of the retired presence_failures late
// op. The subject session is local since S1M-03 (state lives on the session).
func TestOccupancy_LateEventCountsGenDiscard(t *testing.T) {
	node := NewNode(nil)
	metrics := NewMetrics(prometheus.NewRegistry())
	node.SetMetrics(metrics)

	const ch = "late.metric.ch"
	subject := newTestClient(t, "sess-late", "U")
	require.NoError(t, node.AddClient(subject))

	base := OccupancyEvent{
		Event: &clientpb.PresenceEvent{Channel: ch, Action: PresenceActionJoin,
			Info: &sharedv2.PresenceInfo{SessionId: "sess-late"}},
	}
	require.NoError(t, node.onOccupancy(ch, OccupancyEvent{Event: base.Event, Gen: 11}))
	require.Equal(t, float64(0), testutil.ToFloat64(metrics.OccupancyGenDiscards))
	err := node.onOccupancy(ch, OccupancyEvent{Event: base.Event, Gen: 10})
	require.ErrorIs(t, err, ErrLateOccupancy)
	require.Equal(t, float64(1), testutil.ToFloat64(metrics.OccupancyGenDiscards))
}

// TestOccupancy_RemoteSubjectIsAppliedWithoutDedup pins the S1M-03 boundary:
// an event about a session this node does not host has no applied-gen state
// to compare against and is always applied (clients dedupe by gen, design
// §3.4) — the node must not fabricate node-level state for remote subjects.
func TestOccupancy_RemoteSubjectIsAppliedWithoutDedup(t *testing.T) {
	node := NewNode(nil)
	metrics := NewMetrics(prometheus.NewRegistry())
	node.SetMetrics(metrics)

	const ch = "remote.subject.ch"
	base := OccupancyEvent{
		Event: &clientpb.PresenceEvent{Channel: ch, Action: PresenceActionJoin,
			Info: &sharedv2.PresenceInfo{SessionId: "sess-elsewhere"}},
	}
	require.NoError(t, node.onOccupancy(ch, OccupancyEvent{Event: base.Event, Gen: 11}))
	require.NoError(t, node.onOccupancy(ch, OccupancyEvent{Event: base.Event, Gen: 10}),
		"a remote subject has no session state, so the late event cannot be deduped")
	require.Equal(t, float64(0), testutil.ToFloat64(metrics.OccupancyGenDiscards))
}

// TestOccupancy_UnsubscribeClearsSessionGenEntry pins the S1M-03 cleanup:
// UntrackChannel (exact subscription removal) deletes the channel's
// applied-gen entry, so a re-join starts with no stale state and the entry
// cannot accumulate over the session's lifetime.
func TestOccupancy_UnsubscribeClearsSessionGenEntry(t *testing.T) {
	node := NewNode(nil)

	const ch = "untrack.cleanup.ch"
	subject := newTestClient(t, "sess-untrack", "U")
	require.NoError(t, node.AddClient(subject))

	base := OccupancyEvent{
		Event: &clientpb.PresenceEvent{Channel: ch, Action: PresenceActionJoin,
			Info: &sharedv2.PresenceInfo{SessionId: "sess-untrack"}},
	}
	require.NoError(t, node.onOccupancy(ch, OccupancyEvent{Event: base.Event, Gen: 11}))
	require.ErrorIs(t, node.onOccupancy(ch, OccupancyEvent{Event: base.Event, Gen: 10}), ErrLateOccupancy)

	// Exact unsubscribe removes the channel entry: the same older gen applies
	// again because there is no last-applied state left for the channel.
	subject.UntrackChannel(ch)
	require.NoError(t, node.onOccupancy(ch, OccupancyEvent{Event: base.Event, Gen: 10}),
		"the entry must be gone after UntrackChannel")

	// Other channels are untouched by the removal.
	const other = "untrack.cleanup.other"
	require.NoError(t, node.onOccupancy(other, OccupancyEvent{Event: base.Event, Gen: 3}))
	require.ErrorIs(t, node.onOccupancy(other, OccupancyEvent{Event: base.Event, Gen: 2}), ErrLateOccupancy)
	require.ErrorIs(t, node.onOccupancy(ch, OccupancyEvent{Event: base.Event, Gen: 9}), ErrLateOccupancy,
		"the re-applied gen 10 must still guard the channel")
}

// TestOccupancy_CloseClearsSessionGenTable pins the S1M-03 cleanup: Close
// drops the whole applied-gen table. A session that emitted on several
// channels leaves no state behind on the node.
func TestOccupancy_CloseClearsSessionGenTable(t *testing.T) {
	node := NewNode(nil)

	subject := newTestClient(t, "sess-closegen", "U")
	require.NoError(t, node.AddClient(subject))

	evtFor := func(ch string, gen uint64) OccupancyEvent {
		return OccupancyEvent{
			Event: &clientpb.PresenceEvent{Channel: ch, Action: PresenceActionJoin,
				Info: &sharedv2.PresenceInfo{SessionId: "sess-closegen"}},
			Gen: gen,
		}
	}
	require.NoError(t, node.onOccupancy("close.table.a", evtFor("close.table.a", 5)))
	require.NoError(t, node.onOccupancy("close.table.b", evtFor("close.table.b", 6)))
	require.ErrorIs(t, node.onOccupancy("close.table.a", evtFor("close.table.a", 4)), ErrLateOccupancy)

	require.NoError(t, subject.Close(Disconnect{}))

	// The session package pins the table drop directly (internal/session
	// occupancy_gen_test.go); through the receiver path the closed session is
	// also unregistered from the hub, so every event applies as if never
	// seen — no state survives the session in any form.
	require.NoError(t, node.onOccupancy("close.table.a", evtFor("close.table.a", 1)),
		"the applied-gen table must not survive Close")
	require.NoError(t, node.onOccupancy("close.table.b", evtFor("close.table.b", 1)),
		"the applied-gen table must not survive Close")
}

// TestOccupancy_NoForbiddenProductionRemnants pins B2 §8.1 at source level:
// Hub has no Node back-reference, broadcastPublication and the live path no
// longer recognize an "ml.type" presence frame, and node.go has no
// presenceClusterEmit / emitPresence remnant.
func TestOccupancy_NoForbiddenProductionRemnants(t *testing.T) {
	hubSrc := readSource(t, "../session/hub.go")
	require.NotContains(t, hubSrc, "node *Node", "Hub must not hold a Node back-reference")
	require.NotContains(t, hubSrc, "ml.type", "broadcastPublication must not recognize an ml.type frame")
	require.NotContains(t, hubSrc, "PresenceMetaType", "the ml.type constants must be gone")

	nodeSrc := readSource(t, "node.go")
	require.NotContains(t, nodeSrc, "presenceClusterEmit", "no cluster_emit helper may remain")
	require.NotContains(t, nodeSrc, "func (n *Node) emitPresence", "emitPresence must be gone")

	eventSrc := readSource(t, "../occupancy/presence_event.go")
	require.NotContains(t, eventSrc, "ml.type", "the live path must not attach ml.type")
	require.NotContains(t, eventSrc, "presencePublication", "the transient presence frame helper must be gone")
}

func readSource(t *testing.T, file string) string {
	t.Helper()
	data, err := os.ReadFile(file)
	require.NoError(t, err)
	return string(data)
}
