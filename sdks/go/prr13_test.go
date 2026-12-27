package messageloopgo

import (
	"context"
	"testing"
	"time"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// TestClientPublishWithOptions verifies the PRR-13 publish options flow into
// the outbound Publish message on both the fire-and-forget and the ack path,
// and that a publish without options leaves the fields at their defaults
// (empty idempotency key, false exclude_self).
func TestClientPublishWithOptions(t *testing.T) {
	trans := newFakeTransport()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := newClient(ctx, cancel, trans, defaultOptions())
	c.connected.Store(true)

	msg := NewMessageWithData("ch", NewTextData("hi"))
	if err := c.PublishWith("ch", msg, WithExcludeSelf(), WithIdempotencyKey("idem-1")); err != nil {
		t.Fatalf("PublishWith failed: %v", err)
	}
	pub := trans.lastSent().GetPublish()
	if pub == nil {
		t.Fatal("no Publish message sent")
	}
	if !pub.GetExcludeSelf() {
		t.Fatal("exclude_self was not set on the wire message")
	}
	if pub.GetIdempotencyKey() != "idem-1" {
		t.Fatalf("idempotency_key = %q, want idem-1", pub.GetIdempotencyKey())
	}

	// The ack path carries the same options.
	go c.receiveLoop(trans, 0)
	done := make(chan ackOutcome, 1)
	go func() {
		off, err := c.PublishWithAck(context.Background(), "ch", msg, WithIdempotencyKey("idem-2"), WithExcludeSelf())
		done <- ackOutcome{offset: off, err: err}
	}()

	// Wait until the ack-path publish reached the transport, then resolve it.
	var wire *clientpb.Publish
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if sent := trans.lastSent(); sent != nil {
			if p := sent.GetPublish(); p != nil && p.GetIdempotencyKey() == "idem-2" {
				wire = p
				if id := sent.GetId(); id != "" {
					trans.push(&clientpb.OutboundMessage{
						Id: id,
						Envelope: &clientpb.OutboundMessage_PublishAck{
							PublishAck: &clientpb.PublishAck{Id: id},
						},
					})
				}
				break
			}
		}
		time.Sleep(time.Millisecond)
	}
	if wire == nil {
		t.Fatal("ack-path publish was not sent")
	}
	if !wire.GetExcludeSelf() {
		t.Fatal("ack-path publish did not carry exclude_self")
	}
	select {
	case res := <-done:
		if res.err != nil {
			t.Fatalf("PublishWithAck failed: %v", res.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("PublishWithAck timed out waiting for the ack")
	}

	// A publish without options keeps the fields at their defaults.
	if err := c.Publish("ch", msg); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	pub = trans.lastSent().GetPublish()
	if pub.GetExcludeSelf() {
		t.Fatal("plain Publish carried exclude_self")
	}
	if pub.GetIdempotencyKey() != "" {
		t.Fatalf("plain Publish carried idempotency_key %q", pub.GetIdempotencyKey())
	}
}
