package messageloopgo

// PRR-11 Go SDK tests: the rewind / since_time subscription options carry
// the wire fields (and imply recover), and the server-initiated
// subscribed / unsubscribed envelopes surface through OnSubscribedChange
// while the local subscription bookkeeping stays in sync.

import (
	"context"
	"testing"
	"time"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// TestSDK_SubscribeOptions_RewindAndSinceTime pins the option surface and its
// wire format: WithRewind / WithSinceTime set the PRR-11 fields and imply
// recover=true, exactly like WithFresh does.
func TestSDK_SubscribeOptions_RewindAndSinceTime(t *testing.T) {
	sub := &clientpb.Subscription{}
	WithRewind(20)(sub)
	if !sub.Recover {
		t.Fatal("WithRewind must imply recover=true (WithFresh contract)")
	}
	if sub.Rewind != 20 {
		t.Fatalf("Rewind = %d, want 20", sub.Rewind)
	}
	if sub.SinceTime != 0 || sub.Fresh {
		t.Fatalf("WithRewind must not touch since_time/fresh: %+v", sub)
	}

	sub2 := &clientpb.Subscription{}
	WithSinceTime(1700000000000)(sub2)
	if !sub2.Recover {
		t.Fatal("WithSinceTime must imply recover=true")
	}
	if sub2.SinceTime != 1700000000000 {
		t.Fatalf("SinceTime = %d, want 1700000000000", sub2.SinceTime)
	}
	if sub2.Rewind != 0 {
		t.Fatalf("WithSinceTime must not touch rewind: %+v", sub2)
	}

	// The full wire round trip through SubscribeWith: the subscription the
	// server receives carries the rewind field.
	trans := newFakeTransport()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := newClient(ctx, cancel, trans, defaultOptions())
	c.connected.Store(true)
	go c.receiveLoop(trans, 0)

	sent := awaitSubscribeAck(t, trans, func() error {
		return c.SubscribeWith("chat.room1", WithRewind(20))
	})
	wire := sent.GetSubscribe().GetSubscriptions()
	if len(wire) != 1 || wire[0].GetRewind() != 20 || !wire[0].GetRecover() {
		t.Fatalf("wire subscription = %+v, want recover=true rewind=20", wire)
	}
}

// TestSDK_OnSubscribedChange dispatches both server-initiated envelopes to
// the handler and keeps the local subscription bookkeeping in sync: additions
// enter it (a later reconnect resubscribes to them), removals leave it with
// their recovery offsets dropped.
func TestSDK_OnSubscribedChange(t *testing.T) {
	trans := newFakeTransport()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := newClient(ctx, cancel, trans, defaultOptions())
	c.connected.Store(true)
	go c.receiveLoop(trans, 0)

	changes := make(chan SubscriptionChange, 4)
	c.OnSubscribedChange(func(change SubscriptionChange) { changes <- change })

	// Seed state the unsubscribe path must forget.
	c.subMu.Lock()
	c.subscriptions["drop.me"] = &subscriptionState{}
	c.subMu.Unlock()
	c.offsetMu.Lock()
	c.channelOffsets["drop.me"] = 42
	c.offsetMu.Unlock()

	// Server API added two subscriptions.
	c.handleMessage(&clientpb.OutboundMessage{
		Id: "srv-1",
		Envelope: &clientpb.OutboundMessage_Subscribed{Subscribed: &clientpb.Subscribed{
			Subscriptions: []*clientpb.Subscription{
				{Channel: "added.a", Ephemeral: true},
				{Channel: "added.b"},
			},
			Reason: clientpb.SubscriptionReason_SUBSCRIPTION_REASON_SERVER_API,
		}},
	}, 1)

	select {
	case change := <-changes:
		if !change.Subscribed {
			t.Fatal("the Subscribed envelope must surface as an addition")
		}
		if change.Reason != clientpb.SubscriptionReason_SUBSCRIPTION_REASON_SERVER_API {
			t.Fatalf("reason = %v, want SERVER_API", change.Reason)
		}
		if len(change.Subscriptions) != 2 || change.Subscriptions[0].Channel != "added.a" || !change.Subscriptions[0].Ephemeral || change.Channels != nil {
			t.Fatalf("addition change = %+v", change)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnSubscribedChange not called for the Subscribed envelope")
	}
	c.subMu.Lock()
	_, hasA := c.subscriptions["added.a"]
	c.subMu.Unlock()
	if !hasA {
		t.Fatal("the added subscription must enter the local bookkeeping (reconnect resubscribe)")
	}

	// ACL revocation removed one subscription.
	c.handleMessage(&clientpb.OutboundMessage{
		Id: "srv-2",
		Envelope: &clientpb.OutboundMessage_Unsubscribed{Unsubscribed: &clientpb.Unsubscribed{
			Channels: []string{"drop.me"},
			Reason:   clientpb.SubscriptionReason_SUBSCRIPTION_REASON_ACL_REVOKED,
		}},
	}, 1)

	select {
	case change := <-changes:
		if change.Subscribed {
			t.Fatal("the Unsubscribed envelope must surface as a removal")
		}
		if change.Reason != clientpb.SubscriptionReason_SUBSCRIPTION_REASON_ACL_REVOKED {
			t.Fatalf("reason = %v, want ACL_REVOKED", change.Reason)
		}
		if len(change.Channels) != 1 || change.Channels[0] != "drop.me" || change.Subscriptions != nil {
			t.Fatalf("removal change = %+v", change)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnSubscribedChange not called for the Unsubscribed envelope")
	}
	c.subMu.Lock()
	_, hasDrop := c.subscriptions["drop.me"]
	c.subMu.Unlock()
	c.offsetMu.Lock()
	_, offLeft := c.channelOffsets["drop.me"]
	c.offsetMu.Unlock()
	if hasDrop || offLeft {
		t.Fatal("the removed channel must leave the bookkeeping with its recovery offset dropped")
	}
}

// TestSDK_NoSubscribedChangeForClientAcks pins the boundary: the client's own
// SubscribeAck / UnsubscribeAck never surface through OnSubscribedChange.
func TestSDK_NoSubscribedChangeForClientAcks(t *testing.T) {
	trans := newFakeTransport()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := newClient(ctx, cancel, trans, defaultOptions())
	c.connected.Store(true)
	go c.receiveLoop(trans, 0)

	called := make(chan SubscriptionChange, 1)
	c.OnSubscribedChange(func(change SubscriptionChange) { called <- change })

	awaitSubscribeAck(t, trans, func() error { return c.Subscribe("chat.room1") })
	awaitUnsubscribeAck(t, trans, func() error { return c.Unsubscribe("chat.room1") })

	select {
	case change := <-called:
		t.Fatalf("a client-initiated ack surfaced through OnSubscribedChange: %+v", change)
	case <-time.After(150 * time.Millisecond):
	}
}
