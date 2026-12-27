package runtime

// PRR-09 runtime-face tests: the UPDATE occupancy event carries the new
// member data and a fresh gen (the same progression as join/leave), the
// JSON wire renders the action as the enum name, the snapshot reports the
// data (the self-heal face a gen-lagging client re-pulls), the subject never
// receives its own update, and the batcher batches UPDATE like join/leave.

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

func presenceUpdateRequest(id, ch string, data map[string]string) *clientpb.InboundMessage {
	return &clientpb.InboundMessage{Id: id, Envelope: &clientpb.InboundMessage_PresenceUpdate{
		PresenceUpdate: &clientpb.PresenceUpdate{Channel: ch, Data: data},
	}}
}

// rawJSONOf returns every captured frame's raw JSON text.
func rawJSONOf(t *testing.T, transport *capturingTransport) string {
	t.Helper()
	var sb strings.Builder
	for i := 0; i < transport.getMessageCount(); i++ {
		sb.Write(transport.getMessage(i))
		sb.WriteByte('\n')
	}
	return sb.String()
}

// TestPresence_UpdateEventCarriesDataAndGen drives the full accepted path:
// B updates its member data on an exact channel, A receives one UPDATE event
// with the new data and a gen greater than B's join gen, B receives nothing
// (subject exclusion), the JSON wire renders the enum names, and the
// snapshot A re-pulls carries the new data (the self-heal face).
func TestPresence_UpdateEventCarriesDataAndGen(t *testing.T) {
	ctx := context.Background()
	node := NewNode(nil)
	require.NoError(t, node.Run(ctx))

	const ch = "chat.room1"
	clientA, transportA := connectAndSubscribe(t, node, "client-a", &clientpb.Subscription{Channel: ch})
	transportA.resetMessages()
	clientB, transportB := connectAndSubscribe(t, node, "client-b", &clientpb.Subscription{Channel: ch})

	events := waitForPresenceEventFor(t, transportA, clientB.SessionID())
	require.Len(t, events, 1, "A must have received exactly B's join before the update")
	joinGen := events[0].GetGen()
	require.Greater(t, joinGen, uint64(0))
	// The join frame already proves the enum name on the JSON wire.
	require.Contains(t, rawJSONOf(t, transportA), `"action":"JOIN"`,
		"the join frame must carry the enum name")
	transportA.resetMessages()

	// B updates its member data without leaving.
	data := map[string]string{"status": "typing"}
	require.NoError(t, clientB.HandleMessage(ctx, presenceUpdateRequest("upd-1", ch, data)))

	var updateEvent *clientpb.PresenceEvent
	require.Eventually(t, func() bool {
		for _, evt := range presenceEventsOf(t, transportA) {
			if evt.GetInfo().GetSessionId() == clientB.SessionID() {
				updateEvent = evt
				return true
			}
		}
		return false
	}, 2*time.Second, 2*time.Millisecond, "A must receive B's UPDATE event")

	require.Equal(t, PresenceActionUpdate, updateEvent.GetAction())
	require.Equal(t, ch, updateEvent.GetChannel())
	require.Equal(t, clientB.SessionID(), updateEvent.GetInfo().GetSessionId())
	require.Equal(t, "client-b", updateEvent.GetInfo().GetClientId())
	require.Equal(t, data, updateEvent.GetInfo().GetData(), "the UPDATE event carries the new data")
	require.Greater(t, updateEvent.GetGen(), joinGen,
		"UPDATE walks the same gen progression: every member state change advances gen")

	// The subject never receives its own update (join/leave exclusion, unchanged).
	require.Empty(t, presenceEventsOf(t, transportB), "the updater must not receive its own UPDATE")

	// The JSON wire renders the enum name (protojson rule, P1-2); the join
	// name was pinned before the reset above.
	require.Contains(t, rawJSONOf(t, transportA), `"action":"UPDATE"`,
		"the update frame must carry the enum name")

	// The snapshot A re-pulls carries the new data: a client that missed the
	// event (or received it late and dropped it) heals through the snapshot.
	require.NoError(t, clientA.HandleMessage(ctx, &clientpb.InboundMessage{
		Id:       "query-a",
		Envelope: &clientpb.InboundMessage_PresenceQuery{PresenceQuery: &clientpb.PresenceQuery{Channel: ch}},
	}))
	var outA clientpb.OutboundMessage
	require.NoError(t, JSONMarshaler{}.Unmarshal(transportA.getLastMessage(), &outA))
	snap := outA.GetPresenceSnapshot()
	require.NotNil(t, snap)
	bySession := make(map[string]*sharedv2.PresenceInfo, len(snap.GetClients()))
	for _, info := range snap.GetClients() {
		bySession[info.GetSessionId()] = info
	}
	require.Contains(t, bySession, clientB.SessionID())
	require.Equal(t, data, bySession[clientB.SessionID()].GetData(),
		"the snapshot must report the updated data")

	// The leave completes the enum's three-value wire face: B closes, A
	// receives the leave with the same enum-name rendering.
	require.NoError(t, clientB.Close(Disconnect{}))
	require.Eventually(t, func() bool {
		for _, evt := range presenceEventsOf(t, transportA) {
			if evt.GetAction() == PresenceActionLeave && evt.GetInfo().GetSessionId() == clientB.SessionID() {
				return true
			}
		}
		return false
	}, 2*time.Second, 2*time.Millisecond, "A must receive B's leave")
	require.Contains(t, rawJSONOf(t, transportA), `"action":"LEAVE"`,
		"the leave frame must carry the enum name")
}

// TestPresence_UpdateGenOrderingAndLateDrop pins the receiver-side face:
// UPDATE dedupes by the same per-(channel, session) applied-gen state as
// join/leave, so a replayed/lower-gen update is counted and dropped and the
// client heals through the next snapshot instead.
func TestPresence_UpdateGenOrderingAndLateDrop(t *testing.T) {
	ctx := context.Background()

	// Emit side: the update's gen strictly outnumbers the join it follows.
	broker := &countingBroker{}
	node := NewNode(nil)
	node.SetBroker(broker)
	require.NoError(t, node.Run(ctx))
	const ch = "gen.update.ch"
	clientB, _ := connectAndSubscribe(t, node, "client-b", &clientpb.Subscription{Channel: ch})
	require.NoError(t, clientB.HandleMessage(ctx, presenceUpdateRequest("upd-1", ch, map[string]string{"v": "2"})))
	joinGen := lastGenOf(broker.occupancyEmits(), ch, PresenceActionJoin)
	updateGen := lastGenOf(broker.occupancyEmits(), ch, PresenceActionUpdate)
	require.Greater(t, joinGen, uint64(0), "the join must carry a non-zero gen")
	require.Greater(t, updateGen, joinGen, "the UPDATE must take a fresh gen after the join")

	// Receiver side: the same applied-gen table gates UPDATE.
	recv := NewNode(nil)
	require.NoError(t, recv.Run(ctx))
	subject := newTestClient(t, "sess-z", "U")
	require.NoError(t, recv.AddClient(subject))
	_, transportA := connectAndSubscribe(t, recv, "client-a", &clientpb.Subscription{Channel: ch})
	transportA.resetMessages()

	evt := func(gen uint64, action clientpb.PresenceAction, data map[string]string) OccupancyEvent {
		return OccupancyEvent{
			Event: &clientpb.PresenceEvent{Channel: ch, Action: action,
				Info: &sharedv2.PresenceInfo{SessionId: "sess-z", Data: data}},
			Gen: gen,
		}
	}

	require.NoError(t, recv.onOccupancy(ch, evt(5, PresenceActionJoin, nil)))
	require.NoError(t, recv.onOccupancy(ch, evt(6, PresenceActionUpdate, map[string]string{"v": "2"})))
	require.ErrorIs(t, recv.onOccupancy(ch, evt(3, PresenceActionJoin, nil)), ErrLateOccupancy,
		"a replayed join is still dropped")
	require.ErrorIs(t, recv.onOccupancy(ch, evt(5, PresenceActionUpdate, nil)), ErrLateOccupancy,
		"a replayed update must drop on the same applied-gen state")

	// Exactly join + update land on the wire, in gen order; the delivered
	// update carries the data.
	require.Eventually(t, func() bool {
		return len(presenceEventsOf(t, transportA)) == 2
	}, 2*time.Second, time.Millisecond, "the late events must not be delivered")
	events := presenceEventsOf(t, transportA)
	require.Equal(t, PresenceActionJoin, events[0].GetAction())
	require.Equal(t, PresenceActionUpdate, events[1].GetAction())
	require.Equal(t, map[string]string{"v": "2"}, events[1].GetInfo().GetData())
}

// TestPresence_UpdateUntrackedRejections drives the runtime-side validation
// through a real node: a policy without presence and an ephemeral
// subscription are both rejected with BAD_REQUEST and metadata.channel, and
// nothing reaches the store or the bus.
func TestPresence_UpdateUntrackedRejections(t *testing.T) {
	ctx := context.Background()
	broker := &countingBroker{}
	node := NewNode(nil)
	node.SetBroker(broker)
	require.NoError(t, node.Run(ctx))

	// Ephemeral membership: tracked for delivery, never for presence.
	const ch = "eph.update.ch"
	clientE, transportE := connectAndSubscribe(t, node, "client-e", &clientpb.Subscription{Channel: ch, Ephemeral: true})
	require.NoError(t, clientE.HandleMessage(ctx, presenceUpdateRequest("upd-e", ch, map[string]string{"k": "v"})))
	var outE clientpb.OutboundMessage
	require.NoError(t, JSONMarshaler{}.Unmarshal(transportE.getLastMessage(), &outE))
	errEnv := outE.GetError()
	require.NotNil(t, errEnv, "an ephemeral member's update must be rejected")
	assert.Equal(t, "BAD_REQUEST", errEnv.GetCode())
	assert.Equal(t, "request_error", errEnv.GetType())
	require.NotNil(t, errEnv.GetMetadata(), "the rejection must name its channel in metadata")
	assert.Equal(t, ch, errEnv.GetMetadata().GetFields()["channel"].GetStringValue())
	require.Zero(t, lastGenOf(broker.occupancyEmits(), ch, PresenceActionUpdate),
		"no UPDATE occupancy may be emitted for an untracked update")

	// An unregistered channel (no subscription at all): same rejection.
	clientF, transportF := connectAndSubscribe(t, node, "client-f", &clientpb.Subscription{Channel: "other.ch"})
	require.NoError(t, clientF.HandleMessage(ctx, presenceUpdateRequest("upd-f", "never.subbed.ch", nil)))
	var outF clientpb.OutboundMessage
	require.NoError(t, JSONMarshaler{}.Unmarshal(transportF.getLastMessage(), &outF))
	require.NotNil(t, outF.GetError(), "an update for a channel the session does not hold must be rejected")
	require.Zero(t, lastGenOf(broker.occupancyEmits(), "never.subbed.ch", PresenceActionUpdate),
		"still no UPDATE occupancy for the unheld channel")
	require.Zero(t, lastGenOf(broker.occupancyEmits(), ch, PresenceActionUpdate),
		"the ephemeral channel still emitted no UPDATE")
}
