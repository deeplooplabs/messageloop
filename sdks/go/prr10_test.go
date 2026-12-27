package messageloopgo

// PRR-10 Go SDK tests: the server-stamped publish_time and client_info
// surface on received messages — live and replay share the consumer path,
// and messages without the stamps (server-side publications) carry the zero
// values.

import (
	"context"
	"testing"
	"time"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// TestSDK_MessagePublishTimeAndClientInfo drives a publication batch through
// the client's consumer path: live and replayed messages carry the stamped
// publish time and publisher identity; a message without them carries the
// zero values (never fabricated).
func TestSDK_MessagePublishTimeAndClientInfo(t *testing.T) {
	trans := newFakeTransport()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := newClient(ctx, cancel, trans, defaultOptions())
	c.connected.Store(true)

	original := time.Now().Add(-time.Hour).UnixMilli()
	got := make(chan []*Message, 2)
	c.OnMessage(func(msgs []*Message) { got <- msgs })

	c.handlePublication(&clientpb.MessageBatch{Messages: []*clientpb.Message{
		{
			Id:          "ch-1",
			Channel:     "ch",
			Payload:     &sharedpb.Payload{Data: &sharedpb.Payload_Text{Text: "live"}},
			PublishTime: original,
			ClientInfo:  &clientpb.ClientInfo{UserId: "u1", ClientId: "c1", SessionId: "s1"},
		},
		{
			// Server-side publication: no stamps.
			Id:      "ch-2",
			Channel: "ch",
			Payload: &sharedpb.Payload{Data: &sharedpb.Payload_Text{Text: "server"}},
		},
	}})

	batch := <-got
	if len(batch) != 2 {
		t.Fatalf("message count = %d, want 2", len(batch))
	}
	live := batch[0]
	if live.PublishTime != original {
		t.Fatalf("live PublishTime = %d, want %d", live.PublishTime, original)
	}
	if live.ClientInfo == nil || live.ClientInfo.UserID != "u1" || live.ClientInfo.ClientID != "c1" || live.ClientInfo.SessionID != "s1" {
		t.Fatalf("live ClientInfo = %+v, want {u1 c1 s1}", live.ClientInfo)
	}
	server := batch[1]
	if server.PublishTime != 0 {
		t.Fatalf("server PublishTime = %d, want 0", server.PublishTime)
	}
	if server.ClientInfo != nil {
		t.Fatalf("server ClientInfo = %+v, want nil", server.ClientInfo)
	}
}

// TestSDK_ReplayCarriesOriginalPublishTime pins the replay face: a replayed
// message exposes the original publish time (persisted with history), not
// the replay delivery time.
func TestSDK_ReplayCarriesOriginalPublishTime(t *testing.T) {
	trans := newFakeTransport()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := newClient(ctx, cancel, trans, defaultOptions())
	c.connected.Store(true)

	original := time.Now().Add(-24 * time.Hour).UnixMilli()
	got := make(chan []*Message, 1)
	c.OnMessage(func(msgs []*Message) { got <- msgs })

	c.handlePublication(&clientpb.MessageBatch{Messages: []*clientpb.Message{
		{
			Id:          "ch-9",
			Channel:     "ch",
			Position:    Position("v2", 9),
			Payload:     &sharedpb.Payload{Data: &sharedpb.Payload_Text{Text: "replayed"}},
			PublishTime: original,
			ClientInfo:  &clientpb.ClientInfo{UserId: "u-old", ClientId: "c-old", SessionId: "s-old"},
			Replay:      true,
		},
	}})

	batch := <-got
	if len(batch) != 1 {
		t.Fatalf("message count = %d, want 1", len(batch))
	}
	m := batch[0]
	if m.PublishTime != original {
		t.Fatalf("replay PublishTime = %d, want the original %d", m.PublishTime, original)
	}
	if m.ClientInfo == nil || m.ClientInfo.UserID != "u-old" || m.ClientInfo.SessionID != "s-old" {
		t.Fatalf("replay ClientInfo = %+v, want the stored identity", m.ClientInfo)
	}
}
