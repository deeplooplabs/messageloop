package session

// PRR-10 tests: the server-stamped publisher identity and publish time.
// The publish path stamps the session identity onto the Publication, and
// the fan-out assembly maps Publication.Time/ClientInfo into every client
// Message of a batch (each message carrying its own values).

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

// publishRequest builds one Publish inbound envelope.
func publishRequest(id, channel string, transient bool) *clientpb.InboundMessage {
	return &clientpb.InboundMessage{Id: id, Envelope: &clientpb.InboundMessage_Publish{
		Publish: &clientpb.Publish{
			Channel:   channel,
			Payload:   &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "hello"}},
			Transient: transient,
		},
	}}
}

// TestSession_PublishStampsPublisherIdentity drives handlePublish on an
// authenticated session: the publication reaching the broker carries the
// session identity triple as the server-stamped client_info, on both the
// persistent and the transient (client-declared) path. The Publish request
// has no self-claimed identity fields, so the identity is purely the
// server's snapshot.
func TestSession_PublishStampsPublisherIdentity(t *testing.T) {
	assert := assert.New(t)
	rt := newFakeRuntime()
	transport := &mockTransport{}

	c, _, err := NewClient(context.Background(), rt, transport, JSONMarshaler{})
	require.NoError(t, err)
	c.ForceTestIDs("sess-pub", "user-1", "client-1")
	c.SetNamespaceForTest("acme")
	require.NoError(t, rt.hub.Add(c))

	require.NoError(t, c.HandleMessage(context.Background(), publishRequest("m1", "acme:chat", false)))
	require.NoError(t, c.HandleMessage(context.Background(), publishRequest("m2", "acme:chat", true)))

	pubs := rt.publishedPublications()
	require.Len(t, pubs, 2, "both publishes must reach the broker")
	for i, pub := range pubs {
		require.NotNil(t, pub.ClientInfo, "publication %d must carry the publisher identity", i)
		assert.Equal("user-1", pub.ClientInfo.UserID, "publication %d user", i)
		assert.Equal("client-1", pub.ClientInfo.ClientID, "publication %d client", i)
		assert.Equal("sess-pub", pub.ClientInfo.SessionID, "publication %d session", i)
	}
}

// TestHub_BroadcastPublicationsStampsPublishTimeAndClientInfo covers the
// batched fan-out assembly: every message of one batch frame carries its own
// publication's publish_time (= the stored Time) and client_info, and a
// server-side publication without identity leaves client_info absent.
func TestHub_BroadcastPublicationsStampsPublishTimeAndClientInfo(t *testing.T) {
	assert := assert.New(t)
	h := newHub(0, 0)

	transport := &mockTransport{}
	subscriber := newTestClientWithTransport(t, "session-sub", "user-sub", transport)
	_, _ = h.AddSub("test-channel", Subscriber{Session: subscriber, Ephemeral: false})

	past := time.Now().Add(-time.Minute).UnixMilli()
	pubs := []*Publication{
		{
			Channel:    "test-channel",
			Offset:     1,
			Payload:    []byte("first"),
			Time:       past,
			ClientInfo: &stream.ClientInfo{UserID: "user-a", ClientID: "client-a", SessionID: "session-a"},
		},
		{
			Channel:    "test-channel",
			Offset:     2,
			Payload:    []byte("second"),
			Time:       past + 5,
			ClientInfo: &stream.ClientInfo{UserID: "user-b", ClientID: "client-b", SessionID: "session-b"},
		},
		{
			// Server-side publication (Server API / presence): no identity.
			Channel: "test-channel",
			Offset:  3,
			Payload: []byte("third"),
			Time:    past + 10,
		},
	}

	require.NoError(t, h.BroadcastPublications("test-channel", pubs))
	waitForTransportMessages(t, 1, transport)
	require.Equal(t, 1, transport.getMessageCount(), "the batch rides one frame")

	var out clientpb.OutboundMessage
	require.NoError(t, JSONMarshaler{}.Unmarshal(transport.getMessage(0), &out))
	batch := out.GetPublication()
	require.NotNil(t, batch, "the frame must be a publication batch")
	require.Len(t, batch.GetMessages(), 3)

	first := batch.GetMessages()[0]
	assert.Equal(past, first.GetPublishTime(), "message 1 publish_time")
	require.NotNil(t, first.GetClientInfo(), "message 1 client_info")
	assert.Equal("user-a", first.GetClientInfo().GetUserId())
	assert.Equal("client-a", first.GetClientInfo().GetClientId())
	assert.Equal("session-a", first.GetClientInfo().GetSessionId())

	second := batch.GetMessages()[1]
	assert.Equal(past+5, second.GetPublishTime(), "message 2 publish_time")
	require.NotNil(t, second.GetClientInfo(), "message 2 client_info")
	assert.Equal("user-b", second.GetClientInfo().GetUserId())
	assert.Equal("session-b", second.GetClientInfo().GetSessionId())

	third := batch.GetMessages()[2]
	assert.Equal(past+10, third.GetPublishTime(), "message 3 publish_time")
	assert.Nil(third.GetClientInfo(), "server-side publications carry no client_info")
}

// TestHub_BroadcastPublicationTransientCarriesStamp pins the transient
// single-publication form: a transient publication (offset 0) still delivers
// publish_time and client_info on the wire.
func TestHub_BroadcastPublicationTransientCarriesStamp(t *testing.T) {
	assert := assert.New(t)
	h := newHub(0, 0)

	transport := &mockTransport{}
	subscriber := newTestClientWithTransport(t, "session-sub-t", "user-sub", transport)
	_, _ = h.AddSub("live.channel", Subscriber{Session: subscriber, Ephemeral: false})

	when := time.Now().Add(-time.Second).UnixMilli()
	require.NoError(t, h.BroadcastPublication("live.channel", &Publication{
		Channel:    "live.channel",
		Offset:     0, // transient: no offset
		Payload:    []byte("tick"),
		Time:       when,
		ClientInfo: &stream.ClientInfo{UserID: "user-t", ClientID: "client-t", SessionID: "session-t"},
	}))

	waitForTransportMessages(t, 1, transport)
	var out clientpb.OutboundMessage
	require.NoError(t, JSONMarshaler{}.Unmarshal(transport.getMessage(0), &out))
	batch := out.GetPublication()
	require.NotNil(t, batch)
	require.Len(t, batch.GetMessages(), 1)
	msg := batch.GetMessages()[0]
	assert.Equal(when, msg.GetPublishTime(), "transient messages carry the publish time")
	require.NotNil(t, msg.GetClientInfo())
	assert.Equal("user-t", msg.GetClientInfo().GetUserId())
	assert.Equal("session-t", msg.GetClientInfo().GetSessionId())
}
