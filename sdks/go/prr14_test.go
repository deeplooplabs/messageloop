package messageloopgo

import (
	"context"
	"testing"
	"time"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// TestClientConnectedResumedSurfaced verifies PRR-14: Connected.resumed is
// carried out to OnConnectedEvent in both states — false for a fresh
// session, true for a resumed one — while the legacy OnConnected /
// OnReconnected handlers keep their original signatures and still fire.
func TestClientConnectedResumedSurfaced(t *testing.T) {
	trans := newFakeTransport()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := newClient(ctx, cancel, trans, defaultOptions())

	eventCh := make(chan ConnectedEvent, 4)
	c.OnConnectedEvent(func(ev ConnectedEvent) { eventCh <- ev })
	legacyCh := make(chan string, 4)
	c.OnConnected(func(sessionID string) { legacyCh <- sessionID })

	// Fresh session: Connected carries resumed=false (proto default).
	c.handleMessage(&clientpb.OutboundMessage{
		Envelope: &clientpb.OutboundMessage_Connected{
			Connected: &clientpb.Connected{SessionId: "s-fresh"},
		},
	}, 0)

	select {
	case ev := <-eventCh:
		if ev.SessionID != "s-fresh" || ev.Resumed {
			t.Fatalf("OnConnectedEvent = %+v, want {s-fresh false}", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnConnectedEvent was not called for the fresh Connected")
	}
	select {
	case id := <-legacyCh:
		if id != "s-fresh" {
			t.Fatalf("OnConnected = %q, want s-fresh", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnConnected was not called for the fresh Connected")
	}

	// Resumed session: Connected.resumed=true surfaces on the event (the
	// reconnected handler fires because the SDK marks itself reconnecting
	// before a resume Connect).
	c.reconnecting.Store(true)
	c.handleMessage(&clientpb.OutboundMessage{
		Envelope: &clientpb.OutboundMessage_Connected{
			Connected: &clientpb.Connected{SessionId: "s-resumed", Resumed: true},
		},
	}, 0)

	select {
	case ev := <-eventCh:
		if ev.SessionID != "s-resumed" || !ev.Resumed {
			t.Fatalf("OnConnectedEvent = %+v, want {s-resumed true}", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnConnectedEvent was not called for the resumed Connected")
	}
	select {
	case id := <-legacyCh:
		if id != "s-resumed" {
			t.Fatalf("OnConnected = %q, want s-resumed", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnConnected was not called for the resumed Connected")
	}
}

// prr14Publication builds a Publication (MessageBatch) wire frame carrying
// the given messages.
func prr14Publication(msgs ...*clientpb.Message) *clientpb.OutboundMessage {
	return &clientpb.OutboundMessage{
		Envelope: &clientpb.OutboundMessage_Publication{
			Publication: &clientpb.MessageBatch{Messages: msgs},
		},
	}
}

// prr14Positioned builds one positioned publication message.
func prr14Positioned(t *testing.T, epoch, channel string, offset uint64, text string) *clientpb.Message {
	return &clientpb.Message{
		Id:      text,
		Channel: channel,
		Replay:  false,
		Position: &sharedpb.Position{
			StreamEpoch: epoch,
			Offset:      &offset,
		},
		Payload: newTestTextPayload(t, text),
	}
}

// TestClientDedupeByPosition verifies PRR-14: with DedupeByPosition enabled,
// a batched frame is deduplicated entry by entry, a repeated (epoch, channel,
// offset) triple is delivered only once (live and replay), a new epoch
// delivers again, and transient messages without a position are never
// deduplicated.
func TestClientDedupeByPosition(t *testing.T) {
	trans := newFakeTransport()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	opts := defaultOptions()
	opts.DedupeByPosition = true
	c := newClient(ctx, cancel, trans, opts)

	got := make(chan []*Message, 16)
	c.OnMessage(func(msgs []*Message) { got <- msgs })

	// One batched frame carrying [offset 1, offset 1, offset 2]: the duplicate
	// entry is dropped inside the batch, the others delivered in order.
	c.handleMessage(prr14Publication(
		prr14Positioned(t, "ep1", "chat.d", 1, "m1"),
		prr14Positioned(t, "ep1", "chat.d", 1, "m1-dup"),
		prr14Positioned(t, "ep1", "chat.d", 2, "m2"),
	), 0)
	select {
	case msgs := <-got:
		if len(msgs) != 2 || msgs[0].String() != "m1" || msgs[1].String() != "m2" {
			t.Fatalf("batch dedupe delivered %v, want [m1 m2]", messageTexts(msgs))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnMessage was not called for the first batch")
	}

	// The same triple again — live this time — is suppressed.
	c.handleMessage(prr14Publication(prr14Positioned(t, "ep1", "chat.d", 1, "m1-retry")), 0)

	// ...and as a replay too.
	c.handleMessage(prr14Publication(func() *clientpb.Message {
		m := prr14Positioned(t, "ep1", "chat.d", 1, "m1-replay")
		m.Replay = true
		return m
	}()), 0)

	// A different channel with the same offset is a different key.
	c.handleMessage(prr14Publication(prr14Positioned(t, "ep1", "chat.other", 1, "o1")), 0)
	select {
	case msgs := <-got:
		if len(msgs) != 1 || msgs[0].String() != "o1" {
			t.Fatalf("other channel delivered %v, want [o1]", messageTexts(msgs))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnMessage was not called for the other channel")
	}

	// A new stream epoch resets the watermark: offset 1 in ep2 is delivered.
	c.handleMessage(prr14Publication(prr14Positioned(t, "ep2", "chat.d", 1, "m1-ep2")), 0)
	select {
	case msgs := <-got:
		if len(msgs) != 1 || msgs[0].String() != "m1-ep2" {
			t.Fatalf("new epoch delivered %v, want [m1-ep2]", messageTexts(msgs))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnMessage was not called after the epoch reset")
	}

	// Transient messages carry no position and are never deduplicated: two
	// identical position-less messages are both delivered.
	c.handleMessage(prr14Publication(
		&clientpb.Message{Id: "t1", Channel: "chat.d", Payload: newTestTextPayload(t, "t")},
		&clientpb.Message{Id: "t2", Channel: "chat.d", Payload: newTestTextPayload(t, "t")},
	), 0)
	select {
	case msgs := <-got:
		if len(msgs) != 2 {
			t.Fatalf("transient messages delivered %v, want both", messageTexts(msgs))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnMessage was not called for the transient messages")
	}

	// Nothing else may arrive: the two suppressed duplicates stay suppressed.
	select {
	case msgs := <-got:
		t.Fatalf("duplicate offset delivered again: %v", messageTexts(msgs))
	case <-time.After(150 * time.Millisecond):
	}
}

// TestClientDedupeDisabledByDefault verifies PRR-14: without the option the
// delivery behavior is unchanged — duplicates are delivered every time.
func TestClientDedupeDisabledByDefault(t *testing.T) {
	trans := newFakeTransport()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if defaultOptions().DedupeByPosition {
		t.Fatal("DedupeByPosition must default to false")
	}

	c := newClient(ctx, cancel, trans, defaultOptions())

	got := make(chan []*Message, 16)
	c.OnMessage(func(msgs []*Message) { got <- msgs })

	c.handleMessage(prr14Publication(
		prr14Positioned(t, "ep1", "chat.d", 1, "a"),
		prr14Positioned(t, "ep1", "chat.d", 1, "a-dup"),
	), 0)
	if msgs := <-got; len(msgs) != 2 {
		t.Fatalf("default delivery %v, want both duplicates", messageTexts(msgs))
	}
	c.handleMessage(prr14Publication(prr14Positioned(t, "ep1", "chat.d", 1, "a-again")), 0)
	select {
	case msgs := <-got:
		if len(msgs) != 1 || msgs[0].String() != "a-again" {
			t.Fatalf("default redelivery %v, want [a-again]", messageTexts(msgs))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnMessage was not called for the redelivered offset")
	}
}

// messageTexts extracts the payload text of each message for assertions.
func messageTexts(msgs []*Message) []string {
	out := make([]string, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, m.String())
	}
	return out
}
