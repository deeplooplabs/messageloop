package runtime

// PRR-10 runtime-face tests: replay carries the stored publish time and the
// publisher identity (never the replay send time, never a backfilled
// identity), and live client publishes (persistent and transient) deliver
// both server-stamped fields on the wire.

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/stream"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// storedBefore is a publish time far enough in the past that a replay
// stamping the send time instead of the stored time cannot pass by accident.
var storedBefore = time.Now().Add(-24 * time.Hour).UnixMilli()

// TestRecovery_ReplaysOriginalPublishTimeAndIdentity is the P1-9 core
// assertion: replayed messages carry the original server-stamped publish
// time persisted with history and the identity stamped at publish; entries
// written before the fields existed (zero time, nil identity) stay empty —
// no backfill.
func TestRecovery_ReplaysOriginalPublishTimeAndIdentity(t *testing.T) {
	ctx := context.Background()
	node := NewNode(nil)
	node.SetBroker(&fakeEpochHistoryBroker{epoch: "v2", pubs: []*Publication{
		{
			Channel: "replay.ch", Offset: 1, Payload: []byte("with-identity"),
			Time:       storedBefore,
			ClientInfo: &stream.ClientInfo{UserID: "user-1", ClientID: "client-1", SessionID: "session-1"},
		},
		{
			Channel: "replay.ch", Offset: 2, Payload: []byte("legacy"),
			// Pre-PRR-10 entry: no time, no identity stored.
			Time: 0,
		},
	}})
	require.NoError(t, node.Run(ctx))

	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id:       "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{Version: testProtocolVersion, ClientId: "client-1"}},
	}))

	_, msgs := subscribeAckMsgs(t, client, transport, "sub-1", []*clientpb.Subscription{
		{Channel: "replay.ch", Recover: true, Cursor: cursorOf("v2", 0), Fresh: true},
	})

	replays := replayPublications(msgs)
	require.Len(t, replays, 2, "both history entries must replay")
	require.Len(t, replays[0].GetMessages(), 1)
	require.Len(t, replays[1].GetMessages(), 1)

	first := replays[0].GetMessages()[0]
	assert.Equal(t, storedBefore, first.GetPublishTime(),
		"replay must carry the stored publish time, not the replay send time")
	assert.Less(t, first.GetPublishTime(), time.Now().Add(-time.Hour).UnixMilli(),
		"the replayed publish_time must be the original time, never a fresh stamp")
	require.NotNil(t, first.GetClientInfo(), "replay must carry the stored publisher identity")
	assert.Equal(t, "user-1", first.GetClientInfo().GetUserId())
	assert.Equal(t, "client-1", first.GetClientInfo().GetClientId())
	assert.Equal(t, "session-1", first.GetClientInfo().GetSessionId())
	assert.True(t, first.GetReplay())

	second := replays[1].GetMessages()[0]
	assert.Equal(t, int64(0), second.GetPublishTime(), "pre-PRR-10 entries are not backfilled")
	assert.Nil(t, second.GetClientInfo(), "pre-PRR-10 entries carry no identity")
}

// publicationEnvelopesOf returns every publication batch on a transport.
func publicationEnvelopesOf(t *testing.T, transport *capturingTransport) []*clientpb.MessageBatch {
	t.Helper()
	var out []*clientpb.MessageBatch
	for i := 0; i < transport.getMessageCount(); i++ {
		var msg clientpb.OutboundMessage
		require.NoError(t, JSONMarshaler{}.Unmarshal(transport.getMessage(i), &msg))
		if pub := msg.GetPublication(); pub != nil {
			out = append(out, pub)
		}
	}
	return out
}

// firstPublishedMessage waits until transport captured at least one
// publication message and returns the first one.
func firstPublishedMessage(t *testing.T, transport *capturingTransport) *clientpb.Message {
	t.Helper()
	require.Eventually(t, func() bool {
		for _, batch := range publicationEnvelopesOf(t, transport) {
			if len(batch.GetMessages()) > 0 {
				return true
			}
		}
		return false
	}, 2*time.Second, 2*time.Millisecond, "subscriber must receive the publication")
	for _, batch := range publicationEnvelopesOf(t, transport) {
		if len(batch.GetMessages()) > 0 {
			return batch.GetMessages()[0]
		}
	}
	t.Fatal("unreachable")
	return nil
}

// TestClientPublish_DeliversPublishTimeAndIdentity drives the live path on
// the default memory broker: a client publish (persistent and transient)
// delivers messages carrying a non-zero publish_time and the publishing
// session's identity triple.
func TestClientPublish_DeliversPublishTimeAndIdentity(t *testing.T) {
	ctx := context.Background()
	node := NewNode(nil)
	require.NoError(t, node.Run(ctx))

	const ch = "chat.prr10"
	subscriber, transportSub := connectAndSubscribe(t, node, "client-sub", &clientpb.Subscription{Channel: ch})
	_ = subscriber
	transportSub.resetMessages()

	publisher, transportPub := connectAndSubscribe(t, node, "client-pub", &clientpb.Subscription{Channel: ch})
	publisher.ForceTestIDs(publisher.SessionID(), "user-pub", "client-pub")
	transportPub.resetMessages()

	before := time.Now().UnixMilli()
	publish := &clientpb.InboundMessage{Id: "pub-1", Envelope: &clientpb.InboundMessage_Publish{
		Publish: &clientpb.Publish{
			Channel: ch,
			Payload: &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "persistent"}},
		},
	}}
	require.NoError(t, publisher.HandleMessage(ctx, publish))

	msg := firstPublishedMessage(t, transportSub)
	after := time.Now().UnixMilli()
	assert.GreaterOrEqual(t, msg.GetPublishTime(), before, "publish_time must be the server stamp time")
	assert.LessOrEqual(t, msg.GetPublishTime(), after)
	require.NotNil(t, msg.GetClientInfo(), "client publishes must carry the publisher identity")
	assert.Equal(t, "user-pub", msg.GetClientInfo().GetUserId())
	assert.Equal(t, "client-pub", msg.GetClientInfo().GetClientId())
	assert.Equal(t, publisher.SessionID(), msg.GetClientInfo().GetSessionId())
	assert.False(t, msg.GetReplay())

	// Transient publish: no offset, but both fields stay on the wire.
	transportSub.resetMessages()
	transient := &clientpb.InboundMessage{Id: "pub-2", Envelope: &clientpb.InboundMessage_Publish{
		Publish: &clientpb.Publish{
			Channel:   ch,
			Payload:   &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "transient"}},
			Transient: true,
		},
	}}
	require.NoError(t, publisher.HandleMessage(ctx, transient))

	tmsg := firstPublishedMessage(t, transportSub)
	assert.Greater(t, tmsg.GetPublishTime(), int64(0), "transient messages carry publish_time")
	require.NotNil(t, tmsg.GetClientInfo(), "transient messages carry the publisher identity")
	assert.Equal(t, "user-pub", tmsg.GetClientInfo().GetUserId())
	assert.Equal(t, "client-pub", tmsg.GetClientInfo().GetClientId())
	assert.Equal(t, publisher.SessionID(), tmsg.GetClientInfo().GetSessionId())
}
