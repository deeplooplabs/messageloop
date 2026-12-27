package serverapi

// PRR-10 tests: Server API publications stamp publish_time and leave
// client_info empty (the caller is an API key/admin, not a client session) —
// on both the channel fan-out and the direct session delivery.

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/deeplooplabs/messageloop/internal/runtime"
	"github.com/deeplooplabs/messageloop/protocol"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	serverv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/server/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// decodedPublicationsOf decodes every publication batch captured on the
// transport, in write order.
func decodedPublicationsOf(t *testing.T, transport *captureTransport) []*clientpb.MessageBatch {
	t.Helper()
	transport.mu.Lock()
	defer transport.mu.Unlock()
	var out []*clientpb.MessageBatch
	for _, raw := range transport.messages {
		var msg clientpb.OutboundMessage
		require.NoError(t, shared.JSONMarshaler{}.Unmarshal(append([]byte(nil), raw...), &msg))
		if pub := msg.GetPublication(); pub != nil {
			out = append(out, pub)
		}
	}
	return out
}

// TestAPI_Publish_StampsPublishTimeWithoutClientInfo covers both Server API
// delivery shapes: the channel fan-out and the direct session delivery carry
// a non-zero publish_time and no client_info.
func TestAPI_Publish_StampsPublishTimeWithoutClientInfo(t *testing.T) {
	node := runtime.NewNode(nil)
	bg := context.Background()
	require.NoError(t, node.Run(bg))
	handler := NewAPIServiceHandler(node)
	ctx := apiTestContext(node)

	transport := &captureTransport{}
	client := newUserTestClient(t, node, transport, "sess-api-target", "user-api")
	// Subscribe the client to the fan-out channel too.
	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "sub-1",
		Envelope: &clientpb.InboundMessage_Subscribe{Subscribe: &clientpb.Subscribe{
			Subscriptions: []*clientpb.Subscription{{Channel: "dev:api.ch"}},
		}},
	}))

	s, _ := structpb.NewStruct(map[string]interface{}{"msg": "admin"})
	before := time.Now().UnixMilli()
	resp, err := handler.Publish(ctx, &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id: "admin-pub-1",
				Destination: &serverv2.Publication_Destination{
					Channels: []string{"dev:api.ch"},
					Sessions: []string{client.SessionID()},
				},
				Payload: &sharedv2.Payload{Data: &sharedv2.Payload_Json{Json: s}},
				Options: &serverv2.Publication_Options{AddHistory: true},
			},
		},
	})
	after := time.Now().UnixMilli()
	require.NoError(t, err)
	require.Len(t, resp.Results, 1)
	for _, target := range resp.Results[0].Targets {
		require.Nil(t, target.Error, "both targets must succeed")
	}

	// The channel fan-out frame: publish_time stamped, client_info absent.
	assert.Eventually(t, func() bool {
		for _, batch := range decodedPublicationsOf(t, transport) {
			for _, m := range batch.GetMessages() {
				if m.GetChannel() == "dev:api.ch" {
					return true
				}
			}
		}
		return false
	}, 2*time.Second, 2*time.Millisecond, "the channel target must fan out")

	var fanout *clientpb.Message
	for _, batch := range decodedPublicationsOf(t, transport) {
		for _, m := range batch.GetMessages() {
			if m.GetChannel() == "dev:api.ch" {
				fanout = m
			}
		}
	}
	require.NotNil(t, fanout)
	assert.GreaterOrEqual(t, fanout.GetPublishTime(), before)
	assert.LessOrEqual(t, fanout.GetPublishTime(), after)
	assert.Nil(t, fanout.GetClientInfo(), "Server API publications carry no client_info")

	// The direct session delivery: publish_time stamped, client_info absent,
	// channel empty (session-directed shape).
	var direct *clientpb.Message
	for _, batch := range decodedPublicationsOf(t, transport) {
		for _, m := range batch.GetMessages() {
			if m.GetChannel() == "" {
				direct = m
			}
		}
	}
	require.NotNil(t, direct, "the session target must deliver directly")
	assert.Equal(t, "admin-pub-1", direct.GetId())
	assert.GreaterOrEqual(t, direct.GetPublishTime(), before)
	assert.LessOrEqual(t, direct.GetPublishTime(), after)
	assert.Nil(t, direct.GetClientInfo(), "session-directed Server API deliveries carry no client_info")
}

// TestAPI_Publish_PublishTimeSurvivesHistoryRead pins the storage face: an
// add_history Server API publication reads back from history with its
// original publish time (and an empty client info face, which the Server API
// history surface does not expose).
func TestAPI_Publish_PublishTimeSurvivesHistoryRead(t *testing.T) {
	node := runtime.NewNode(nil)
	require.NoError(t, node.Run(context.Background()))
	handler := NewAPIServiceHandler(node)
	ctx := apiTestContext(node)

	before := time.Now().UnixMilli()
	resp, err := handler.Publish(ctx, &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id:          "admin-hist-1",
				Destination: &serverv2.Publication_Destination{Channels: []string{"dev:hist.ch"}},
				Payload:     &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "x"}},
				Options:     &serverv2.Publication_Options{AddHistory: true},
			},
		},
	})
	after := time.Now().UnixMilli()
	require.NoError(t, err)
	require.Nil(t, resp.Results[0].Targets[0].Error)

	page, err := node.Broker().History("dev:hist.ch", 0, 10)
	require.NoError(t, err)
	require.Len(t, page.Pubs(), 1)
	stored := page.Pubs()[0]
	assert.GreaterOrEqual(t, stored.Time, before)
	assert.LessOrEqual(t, stored.Time, after)
	assert.Nil(t, stored.ClientInfo, "Server API publications store no publisher identity")
}
