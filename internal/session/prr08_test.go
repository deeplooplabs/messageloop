package session

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// prr08Connect builds the Connect for the PRR-08 tests. The fake runtime runs
// anonymous (require_auth=false), so the connect needs only a version and the
// initial subscriptions.
func prr08Connect(subs []*clientpb.Subscription) *clientpb.InboundMessage {
	return &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:       "2.0.0",
			ClientId:      "client-1",
			Subscriptions: subs,
		}},
	}
}

// prr08Frames decodes every captured wire frame as JSON into a generic map
// (for wire-key assertions) and as a proto OutboundMessage (for typed
// assertions).
func prr08Frames(t *testing.T, transport *mockTransport) []map[string]any {
	t.Helper()
	frames := make([]map[string]any, transport.getMessageCount())
	for i := range frames {
		require.NoError(t, json.Unmarshal(transport.getMessage(i), &frames[i]),
			"frame %d must be valid JSON", i)
	}
	return frames
}

// TestSession_Connected_CarriesEphemeralDropsCaps pins the PRR-08 wire
// contract of the Connected frame: the subscription echo carries the true
// ephemeral flag of each stored subscription (P1-4), the accepted_caps field
// is gone from the wire format (D3-A), and the catch-up presence snapshot
// rides the renamed presence_snapshot key (P2-3).
func TestSession_Connected_CarriesEphemeralDropsCaps(t *testing.T) {
	ctx := context.Background()
	rt := newFakeRuntime()
	transport := &mockTransport{}
	sess, closeFn, err := NewClient(ctx, rt, transport, JSONMarshaler{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })

	require.NoError(t, sess.HandleMessage(ctx, prr08Connect([]*clientpb.Subscription{
		{Channel: "chat.a"},
		{Channel: "chat.eph", Ephemeral: true},
	})))

	rawFrames := prr08Frames(t, transport)

	// Frame 0 is the Connected frame.
	connected := rawFrames[0]["connected"].(map[string]any)
	require.NotNil(t, connected, "the first frame must be the Connected envelope")

	// D3-A: caps are deleted from the wire format, not merely unset — the
	// JSON frame carries no accepted_caps key at all.
	assert.NotContains(t, rawFrames[0], "accepted_caps")
	_, hasKey := connected["accepted_caps"]
	assert.False(t, hasKey, "Connected must not carry an accepted_caps key")

	subs := connected["subscriptions"].([]any)
	require.Len(t, subs, 2)
	sub0 := subs[0].(map[string]any)
	sub1 := subs[1].(map[string]any)
	assert.Equal(t, "chat.a", sub0["channel"])
	// protojson omits the false default, so the flag's presence with a true
	// value is the wire-level distinction; the typed view below pins false.
	assert.Equal(t, "chat.eph", sub1["channel"])
	assert.Equal(t, true, sub1["ephemeral"], "the stored ephemeral subscription must echo ephemeral=true (P1-4)")

	// The typed view agrees with the JSON view.
	var typed clientpb.OutboundMessage
	require.NoError(t, JSONMarshaler{}.Unmarshal(transport.getMessage(0), &typed))
	typedSubs := typed.GetConnected().GetSubscriptions()
	require.Len(t, typedSubs, 2)
	assert.True(t, typedSubs[1].GetEphemeral())

	// P2-3: the presence snapshot pushed after Connected travels on the
	// renamed presence_snapshot key; the old presence key is gone.
	require.Greater(t, len(rawFrames), 1, "the tracked channel must push a presence snapshot after Connected")
	assert.NotContains(t, rawFrames[0], "presence")
	_, ok := rawFrames[1]["presence_snapshot"]
	require.True(t, ok, "frame 1 must be a presence_snapshot envelope, got %v", rawFrames[1])
	assert.NotContains(t, rawFrames[1], "presence", "the old presence key must not appear")
}

// TestSession_Resume_ConnectedCarriesEphemeral pins the P1-4 resume half: a
// local takeover replays Connected.subscriptions with the true ephemeral flag
// of the stored subscriptions, so the SDK's authoritative write-back does not
// turn ephemeral subscriptions non-ephemeral.
func TestSession_Resume_ConnectedCarriesEphemeral(t *testing.T) {
	ctx := context.Background()
	rt := newFakeRuntime()
	rt.requireAuth = true
	rt.serverNamespace = "ns"
	rt.authProxy = &countingAuthProxy{user: "user-1", ns: "ns"}

	transportA := &mockTransport{}
	sessA, closeFnA, err := NewClient(ctx, rt, transportA, JSONMarshaler{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFnA() })

	connect := &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:  "2.0.0",
			Token:    "tok",
			ClientId: "client-1",
			Subscriptions: []*clientpb.Subscription{
				{Channel: "ns:chat"},
				{Channel: "ns:eph", Ephemeral: true},
			},
		}},
	}
	require.NoError(t, sessA.HandleMessage(ctx, connect))
	require.True(t, sessA.HasSubscription("ns:chat"))
	require.True(t, sessA.HasSubscription("ns:eph"))

	// A second connection resumes session A: handleConnect runs the local
	// takeover and the resumed session replays Connected on its new transport.
	transportB := &mockTransport{}
	shellB, closeFnB, err := NewClient(ctx, rt, transportB, JSONMarshaler{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFnB() })

	resume := &clientpb.InboundMessage{
		Id: "connect-2",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:   "2.0.0",
			Token:     "tok",
			ClientId:  "client-1",
			SessionId: sessA.SessionID(),
		}},
	}
	require.NoError(t, shellB.HandleMessage(ctx, resume))

	rawFrames := prr08Frames(t, transportB)
	connected := rawFrames[0]["connected"].(map[string]any)
	require.NotNil(t, connected, "the first frame of the resumed session must be Connected")
	assert.NotContains(t, rawFrames[0], "accepted_caps")

	subs := connected["subscriptions"].([]any)
	require.Len(t, subs, 2)
	byChannel := map[string]bool{}
	for _, s := range subs {
		entry := s.(map[string]any)
		// protojson omits the false default: a missing key reads as false.
		eph, _ := entry["ephemeral"].(bool)
		byChannel[entry["channel"].(string)] = eph
	}
	assert.Equal(t, false, byChannel["ns:chat"])
	assert.Equal(t, true, byChannel["ns:eph"],
		"the resumed Connected echo must carry the stored ephemeral truth (P1-4)")
}

// TestSession_Unsubscribe_ChannelListPartialFailure pins the PRR-08
// unsubscribe contract: the request is a bare channel list; a channel the
// session does not hold is reported as its own top-level error envelope
// naming the channel in Error.metadata; the ack lists only the channels that
// were really unsubscribed.
func TestSession_Unsubscribe_ChannelListPartialFailure(t *testing.T) {
	ctx := context.Background()
	rt := newFakeRuntime()
	transport := &mockTransport{}
	sess, closeFn, err := NewClient(ctx, rt, transport, JSONMarshaler{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })

	require.NoError(t, sess.HandleMessage(ctx, prr08Connect([]*clientpb.Subscription{
		{Channel: "chat.held"},
	})))
	framesBefore := transport.getMessageCount()

	require.NoError(t, sess.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "unsub-1",
		Envelope: &clientpb.InboundMessage_Unsubscribe{Unsubscribe: &clientpb.Unsubscribe{
			Channels: []string{"chat.held", "chat.missing"},
		}},
	}))

	rawFrames := prr08Frames(t, transport)
	require.Len(t, rawFrames, framesBefore+2, "one per-channel error plus the ack")

	errEnv := rawFrames[framesBefore]["error"].(map[string]any)
	require.NotNil(t, errEnv, "the first reply must be the per-channel error envelope")
	assert.Equal(t, "BAD_REQUEST", errEnv["code"])
	assert.Equal(t, "request_error", errEnv["type"])
	// google.protobuf.Struct renders as a plain JSON object in protojson.
	metadata := errEnv["metadata"].(map[string]any)
	assert.Equal(t, "chat.missing", metadata["channel"], "the failing channel must travel in metadata.channel")

	ack := rawFrames[framesBefore+1]["unsubscribe_ack"].(map[string]any)
	require.NotNil(t, ack, "the request itself must still be acked")
	channels := ack["channels"].([]any)
	require.Len(t, channels, 1)
	assert.Equal(t, "chat.held", channels[0], "the ack echoes exactly the channels that were unsubscribed")

	assert.False(t, sess.HasSubscription("chat.held"))
	assert.Zero(t, rt.hub.NumSubscribers("chat.held"), "the held channel must be removed from the hub")
	assert.False(t, sess.HasSubscription("chat.missing"))
}

// TestSession_Unsubscribe_DuplicateAndUnknown pins the edges: a channel
// repeated in one request is one unsubscribe (the duplicate must not produce
// a spurious failure), and an unknown channel fails per channel with an
// otherwise-empty ack.
func TestSession_Unsubscribe_DuplicateAndUnknown(t *testing.T) {
	ctx := context.Background()
	rt := newFakeRuntime()
	transport := &mockTransport{}
	sess, closeFn, err := NewClient(ctx, rt, transport, JSONMarshaler{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })

	require.NoError(t, sess.HandleMessage(ctx, prr08Connect([]*clientpb.Subscription{
		{Channel: "chat.dup"},
	})))
	framesBefore := transport.getMessageCount()

	require.NoError(t, sess.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "unsub-dup",
		Envelope: &clientpb.InboundMessage_Unsubscribe{Unsubscribe: &clientpb.Unsubscribe{
			Channels: []string{"chat.dup", "chat.dup", "chat.gone"},
		}},
	}))

	rawFrames := prr08Frames(t, transport)
	require.Len(t, rawFrames, framesBefore+2, "one per-channel error (chat.gone) plus the ack")

	errEnv := rawFrames[framesBefore]["error"].(map[string]any)
	require.NotNil(t, errEnv)
	// google.protobuf.Struct renders as a plain JSON object in protojson.
	metadata := errEnv["metadata"].(map[string]any)
	assert.Equal(t, "chat.gone", metadata["channel"],
		"exactly one failure is reported even though the request named two failing-looking entries")

	ack := rawFrames[framesBefore+1]["unsubscribe_ack"].(map[string]any)
	require.NotNil(t, ack)
	channels := ack["channels"].([]any)
	require.Len(t, channels, 1)
	assert.Equal(t, "chat.dup", channels[0], "the duplicate entry unsubscribes once and is acked once")
	assert.False(t, sess.HasSubscription("chat.dup"))
}
