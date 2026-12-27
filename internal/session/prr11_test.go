package session

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// decodePrr11Outbound decodes one JSON frame from the scripted transport.
func decodePrr11Outbound(t *testing.T, data []byte) *clientpb.OutboundMessage {
	t.Helper()
	var out clientpb.OutboundMessage
	require.NoError(t, JSONMarshaler{}.Unmarshal(data, &out))
	return &out
}

// prr11Frames decodes every frame the transport captured so far.
func prr11Frames(t *testing.T, transport *mockTransport) []*clientpb.OutboundMessage {
	t.Helper()
	frames := make([]*clientpb.OutboundMessage, transport.getMessageCount())
	for i := range frames {
		frames[i] = decodePrr11Outbound(t, transport.getMessage(i))
	}
	return frames
}

// TestSession_Subscribe_RewindSinceTimeMutuallyExclusive pins the PRR-11
// request validation: rewind and since_time on one subscription have no
// defined meaning together, so the channel is rejected with a per-channel
// BAD_REQUEST naming the channel in metadata, the connection stays up, the
// channel never registers, and the healthy channels of the same request are
// unaffected.
func TestSession_Subscribe_RewindSinceTimeMutuallyExclusive(t *testing.T) {
	ctx := context.Background()
	node := newFakeRuntime()
	transport := &mockTransport{}
	sess, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	sess.ForceTestIDs("sess-prr11", "user-1", "client-1")
	require.NoError(t, node.AddClient(sess))

	err = sess.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "sub-1",
		Envelope: &clientpb.InboundMessage_Subscribe{
			Subscribe: &clientpb.Subscribe{
				Subscriptions: []*clientpb.Subscription{
					{Channel: "ns:both", Rewind: 20, SinceTime: 1700000000000},
					{Channel: "ns:ok"},
				},
			},
		},
	})
	require.NoError(t, err)

	frames := prr11Frames(t, transport)
	var badRequest *sharedv2.Error
	ackChannels := 0
	for _, f := range frames {
		if e := f.GetError(); e != nil {
			badRequest = e
		}
		if a := f.GetSubscribeAck(); a != nil {
			ackChannels += len(a.GetSubscriptions())
		}
	}
	require.NotNil(t, badRequest, "the rewind×since_time combination must be rejected")
	assert.Equal(t, "BAD_REQUEST", badRequest.Code)
	assert.Equal(t, "request_error", badRequest.Type)
	require.NotNil(t, badRequest.Metadata, "the rejection must name its channel (D16)")
	assert.Equal(t, "ns:both", badRequest.Metadata.Fields["channel"].GetStringValue())
	assert.False(t, sess.HasSubscription("ns:both"), "the rejected channel must not register")
	assert.True(t, sess.HasSubscription("ns:ok"), "the healthy channel of the same request must register")
	assert.Equal(t, 1, ackChannels, "only the healthy channel enters the ack")
}

// TestSession_Connect_RewindSinceTimeMutuallyExclusive pins the same rule on
// the Connect path: the connect-time subscription list goes through the same
// checkReplayRequest gate.
func TestSession_Connect_RewindSinceTimeMutuallyExclusive(t *testing.T) {
	ctx := context.Background()
	node := newFakeRuntime()
	transport := &mockTransport{}
	sess, closeFn, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })

	err = sess.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{
				Version:  "2.0.0",
				ClientId: "client-1",
				Subscriptions: []*clientpb.Subscription{
					{Channel: "ns:both", Rewind: 5, SinceTime: 1700000000000},
				},
			},
		},
	})
	require.NoError(t, err, "the connect itself succeeds; the channel is skipped")

	frames := prr11Frames(t, transport)
	var badRequest *sharedv2.Error
	connected := false
	for _, f := range frames {
		if e := f.GetError(); e != nil {
			badRequest = e
		}
		if f.GetConnected() != nil {
			connected = true
		}
	}
	require.NotNil(t, badRequest, "the connect-time rewind×since_time must be rejected")
	assert.Equal(t, "BAD_REQUEST", badRequest.Code)
	require.NotNil(t, badRequest.Metadata)
	assert.Equal(t, "ns:both", badRequest.Metadata.Fields["channel"].GetStringValue())
	assert.True(t, connected, "the connection itself must stay up")
	assert.False(t, sess.HasSubscription("ns:both"))
}

// TestSession_SubRefresh_RevocationNotifiesAclRevoked pins the PRR-11
// revocation notification: channels a SubRefresh re-validation revokes are
// reported to the session in one Unsubscribed envelope with reason
// ACL_REVOKED and a server-generated envelope ID, before the ack.
func TestSession_SubRefresh_RevocationNotifiesAclRevoked(t *testing.T) {
	ctx := context.Background()
	node := newFakeRuntime()
	node.subscribeProxy = &denySubscribeACLProxy{calls: &node.subscribeACLCalls}

	transport := &mockTransport{}
	sess, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	sess.ForceTestIDs("sess-prr11r", "user-1", "client-1")
	require.NoError(t, node.AddClient(sess))

	const held = "ns:held"
	require.NoError(t, node.AddSubscription(ctx, held, Subscriber{Session: sess}))

	require.NoError(t, sess.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "refresh-1",
		Envelope: &clientpb.InboundMessage_SubRefresh{
			SubRefresh: &clientpb.SubRefresh{Items: []*clientpb.SubRefreshItem{{Channel: held}}},
		},
	}))

	frames := prr11Frames(t, transport)
	var acked, notified bool
	var ackRevoked []string
	var notifyID string
	var reasons []string
	for _, f := range frames {
		if a := f.GetSubRefreshAck(); a != nil {
			acked = true
			ackRevoked = a.GetRevoked()
		}
		if u := f.GetUnsubscribed(); u != nil {
			notified = true
			notifyID = f.Id
			assert.Equal(t, []string{held}, u.GetChannels())
			reasons = append(reasons, u.GetReason().String())
		}
	}
	require.True(t, notified, "the revocation must reach the session as an Unsubscribed envelope")
	require.True(t, acked, "the refresh is still acked")
	assert.Equal(t, []string{held}, ackRevoked, "the ack's revoked list names the denied channel (PRR-12)")
	assert.Equal(t, []string{"SUBSCRIPTION_REASON_ACL_REVOKED"}, reasons)
	assert.NotEmpty(t, notifyID, "a server-initiated envelope carries a server-generated UUID")
	assert.NotEqual(t, "refresh-1", notifyID, "the notification has no request side — it must not echo the request id")
	assert.False(t, sess.HasSubscription(held))
}

// TestSession_ClientSubscribe_NoSubscribedEnvelope pins the PRR-11 boundary:
// a client-initiated subscribe and unsubscribe keep their ack semantics and
// never produce the server-initiated Subscribed / Unsubscribed envelopes.
func TestSession_ClientSubscribe_NoSubscribedEnvelope(t *testing.T) {
	ctx := context.Background()
	node := newFakeRuntime()
	transport := &mockTransport{}
	sess, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	sess.ForceTestIDs("sess-prr11q", "user-1", "client-1")
	require.NoError(t, node.AddClient(sess))

	require.NoError(t, sess.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "sub-1",
		Envelope: &clientpb.InboundMessage_Subscribe{
			Subscribe: &clientpb.Subscribe{
				Subscriptions: []*clientpb.Subscription{{Channel: "ns:quiet"}},
			},
		},
	}))
	require.NoError(t, sess.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "unsub-1",
		Envelope: &clientpb.InboundMessage_Unsubscribe{
			Unsubscribe: &clientpb.Unsubscribe{Channels: []string{"ns:quiet"}},
		},
	}))

	for _, f := range prr11Frames(t, transport) {
		assert.Nil(t, f.GetSubscribed(), "a client-initiated subscribe must not emit Subscribed")
		assert.Nil(t, f.GetUnsubscribed(), "a client-initiated unsubscribe must not emit Unsubscribed")
	}
}
