package messageloopgo

// PRR-12 Go SDK tests: the SubRefresh wire format carries channel/token
// items, the ack resolves the waiting caller with the revoked list, and a
// backend failure travels as a top-level PROXY_ERROR frame (on OnError)
// while the subscription bookkeeping and the call outcome keep the channel.

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/structpb"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// awaitSubRefreshSent polls the fake transport until a SubRefresh envelope
// has been sent and returns it.
func awaitSubRefreshSent(t *testing.T, trans *fakeTransport) *clientpb.InboundMessage {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if last := trans.lastSent(); last != nil && last.GetSubRefresh() != nil {
			return last
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("SubRefresh envelope never reached the transport")
	return nil
}

// TestSDK_SubRefresh_WireFormatAndAck pins the PRR-12 request shape and the
// ack semantics: the items reach the wire with channel and token, the ack
// resolves the caller with the server's revoked list, and an unrelated ack
// id is dropped instead of resolving the wrong call.
func TestSDK_SubRefresh_WireFormatAndAck(t *testing.T) {
	trans := newFakeTransport()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := newClient(ctx, cancel, trans, defaultOptions())
	c.connected.Store(true)
	go c.receiveLoop(trans, 0)

	ackCh := make(chan *SubRefreshAck, 1)
	errCh := make(chan error, 1)
	go func() {
		ack, err := c.SubRefresh(ctx, []SubRefreshItem{
			{Channel: "chat.room1", Token: "tok-2"},
			{Channel: "chat.room2"},
		})
		ackCh <- ack
		errCh <- err
	}()

	sent := awaitSubRefreshSent(t, trans)
	items := sent.GetSubRefresh().GetItems()
	if len(items) != 2 {
		t.Fatalf("wire items = %v, want 2", items)
	}
	if items[0].GetChannel() != "chat.room1" || items[0].GetToken() != "tok-2" {
		t.Fatalf("item 0 = %+v, want channel=chat.room1 token=tok-2", items[0])
	}
	if items[1].GetChannel() != "chat.room2" || items[1].GetToken() != "" {
		t.Fatalf("item 1 = %+v, want channel=chat.room2 empty token", items[1])
	}

	// A stale ack (no pending match) must not resolve the call.
	c.handleMessage(&clientpb.OutboundMessage{
		Id:       "some-other-request",
		Envelope: &clientpb.OutboundMessage_SubRefreshAck{SubRefreshAck: &clientpb.SubRefreshAck{Revoked: []string{"bogus"}}},
	}, 0)
	select {
	case ack := <-ackCh:
		t.Fatalf("a stale ack resolved the call: %+v", ack)
	case <-time.After(100 * time.Millisecond):
	}

	// The matching ack resolves the caller with the revoked list.
	c.handleMessage(&clientpb.OutboundMessage{
		Id: sent.GetId(),
		Envelope: &clientpb.OutboundMessage_SubRefreshAck{SubRefreshAck: &clientpb.SubRefreshAck{
			Revoked: []string{"chat.room2"},
		}},
	}, 0)
	select {
	case ack := <-ackCh:
		if ack == nil || len(ack.Revoked) != 1 || ack.Revoked[0] != "chat.room2" {
			t.Fatalf("ack = %+v, want revoked=[chat.room2]", ack)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SubRefresh did not resolve on the matching ack")
	}
	if err := <-errCh; err != nil {
		t.Fatalf("SubRefresh failed: %v", err)
	}
}

// TestSDK_SubRefresh_BackendFailureKeepsSubscription pins the PRR-12
// three-way outcome on the SDK side: a backend failure reaches the client as
// a top-level PROXY_ERROR frame (surfaced on OnError), the waiting call still
// resolves on the ack with the channel absent from revoked, and the local
// subscription bookkeeping keeps the channel.
func TestSDK_SubRefresh_BackendFailureKeepsSubscription(t *testing.T) {
	trans := newFakeTransport()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := newClient(ctx, cancel, trans, defaultOptions())
	c.connected.Store(true)
	go c.receiveLoop(trans, 0)

	// Seed the subscription whose refresh will fail on the backend.
	c.subMu.Lock()
	c.subscriptions["chat.room1"] = &subscriptionState{token: "tok-1"}
	c.subMu.Unlock()

	errs := make(chan error, 4)
	c.OnError(func(err error) { errs <- err })

	ackCh := make(chan *SubRefreshAck, 1)
	errCh := make(chan error, 1)
	go func() {
		ack, err := c.SubRefresh(ctx, []SubRefreshItem{{Channel: "chat.room1", Token: "tok-2"}})
		ackCh <- ack
		errCh <- err
	}()

	sent := awaitSubRefreshSent(t, trans)

	// The server answers the failed re-validation with a fixed-message
	// PROXY_ERROR frame naming the channel, then acks with an empty revoked.
	meta, err := structpb.NewStruct(map[string]interface{}{"channel": "chat.room1"})
	if err != nil {
		t.Fatalf("metadata build failed: %v", err)
	}
	c.handleMessage(&clientpb.OutboundMessage{
		Id: sent.GetId(),
		Envelope: &clientpb.OutboundMessage_Error{Error: &sharedv2.Error{
			Code:     "PROXY_ERROR",
			Type:     "proxy_error",
			Message:  "subscription refresh backend failed",
			Metadata: meta,
		}},
	}, 0)
	c.handleMessage(&clientpb.OutboundMessage{
		Id:       sent.GetId(),
		Envelope: &clientpb.OutboundMessage_SubRefreshAck{SubRefreshAck: &clientpb.SubRefreshAck{}},
	}, 0)

	select {
	case ack := <-ackCh:
		if ack == nil || len(ack.Revoked) != 0 {
			t.Fatalf("ack = %+v, want empty revoked: a backend failure must not revoke", ack)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SubRefresh did not resolve on the ack after the backend failure")
	}
	if err := <-errCh; err != nil {
		t.Fatalf("SubRefresh must not fail on a per-item backend failure: %v", err)
	}

	select {
	case got := <-errs:
		if de, ok := got.(*DisconnectError); ok {
			t.Fatalf("the PROXY_ERROR frame must not surface as a disconnect: %v", de)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the PROXY_ERROR frame never surfaced on OnError")
	}

	// The subscription survived the backend failure.
	c.subMu.RLock()
	_, held := c.subscriptions["chat.room1"]
	c.subMu.RUnlock()
	if !held {
		t.Fatal("the channel must stay in the local bookkeeping after a backend failure")
	}
}
