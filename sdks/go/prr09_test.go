package messageloopgo

// PRR-09 Go SDK tests: the presence_update round trip (request envelope,
// same-id snapshot reply, soft-error denial) and the UPDATE action / data
// mapping on the event face.

import (
	"context"
	"strings"
	"testing"
	"time"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// TestSDK_UpdatePresence verifies the presence_update round trip: the
// envelope carries the channel and the data map whole, the same-id snapshot
// reply resolves the call and also fires OnPresenceSnapshot.
func TestSDK_UpdatePresence(t *testing.T) {
	trans := newFakeTransport()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := newClient(ctx, cancel, trans, defaultOptions())
	c.connected.Store(true)

	go c.receiveLoop(trans, 0)

	snaps := make(chan PresenceSnapshot, 1)
	c.OnPresenceSnapshot(func(snap PresenceSnapshot) { snaps <- snap })

	type result struct {
		snap *PresenceSnapshot
		err  error
	}
	done := make(chan result, 1)
	go func() {
		snap, err := c.UpdatePresence(context.Background(), "room.x", map[string]string{"status": "busy"})
		done <- result{snap: snap, err: err}
	}()

	sent := waitSent(t, trans, func(m *clientpb.InboundMessage) bool { return m.GetPresenceUpdate() != nil })
	if sent.GetPresenceUpdate().GetChannel() != "room.x" {
		t.Fatalf("update channel = %q, want room.x", sent.GetPresenceUpdate().GetChannel())
	}
	got := sent.GetPresenceUpdate().GetData()
	if len(got) != 1 || got["status"] != "busy" {
		t.Fatalf("update data = %+v, want {status:busy}", got)
	}

	trans.push(&clientpb.OutboundMessage{
		Id: sent.GetId(),
		Envelope: &clientpb.OutboundMessage_PresenceSnapshot{
			PresenceSnapshot: &clientpb.PresenceSnapshot{
				Channel:   "room.x",
				Occupancy: 1,
				Clients: []*sharedpb.PresenceInfo{
					{SessionId: "s-self", UserId: "u1", ClientId: "c1", ConnectedAt: 9,
						Data: map[string]string{"status": "busy"}},
				},
			},
		},
	})

	select {
	case res := <-done:
		if res.err != nil {
			t.Fatalf("UpdatePresence failed: %v", res.err)
		}
		if res.snap == nil || res.snap.Channel != "room.x" || res.snap.Occupancy != 1 {
			t.Fatalf("snapshot = %+v, want room.x occupancy 1", res.snap)
		}
		if len(res.snap.Clients) != 1 || res.snap.Clients[0].SessionID != "s-self" {
			t.Fatalf("clients = %+v, want [s-self]", res.snap.Clients)
		}
		if got := res.snap.Clients[0].Data; len(got) != 1 || got["status"] != "busy" {
			t.Fatalf("snapshot data = %+v, want {status:busy}", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("UpdatePresence hung")
	}

	select {
	case snap := <-snaps:
		if snap.Clients[0].Data["status"] != "busy" {
			t.Fatalf("OnPresenceSnapshot data = %+v, want {status:busy}", snap.Clients[0].Data)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnPresenceSnapshot was not called for the update reply")
	}
}

// TestSDK_UpdatePresenceDenied verifies a same-id top-level soft error fails
// the UpdatePresence call instead of hanging.
func TestSDK_UpdatePresenceDenied(t *testing.T) {
	trans := newFakeTransport()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := newClient(ctx, cancel, trans, defaultOptions())
	c.connected.Store(true)

	go c.receiveLoop(trans, 0)

	done := make(chan error, 1)
	go func() {
		_, err := c.UpdatePresence(context.Background(), "room.x", nil)
		done <- err
	}()

	sent := waitSent(t, trans, func(m *clientpb.InboundMessage) bool { return m.GetPresenceUpdate() != nil })

	trans.push(&clientpb.OutboundMessage{
		Id: sent.GetId(),
		Envelope: &clientpb.OutboundMessage_Error{
			Error: &sharedpb.Error{
				Code:    "BAD_REQUEST",
				Type:    "request_error",
				Message: "presence update denied: channel not tracked for presence",
			},
		},
	})

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("UpdatePresence succeeded, want error")
		}
		if !strings.Contains(err.Error(), "BAD_REQUEST") {
			t.Fatalf("UpdatePresence error = %v, want BAD_REQUEST", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("UpdatePresence hung")
	}
}

// TestSDK_PresenceUpdateEventMapping verifies an UPDATE presence event frame
// maps to the SDK type with the enum action and the copied data map.
func TestSDK_PresenceUpdateEventMapping(t *testing.T) {
	trans := newFakeTransport()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := newClient(ctx, cancel, trans, defaultOptions())

	got := make(chan PresenceEvent, 1)
	c.OnPresence(func(ev PresenceEvent) { got <- ev })

	c.handleMessage(&clientpb.OutboundMessage{
		Envelope: &clientpb.OutboundMessage_PresenceEvent{
			PresenceEvent: &clientpb.PresenceEvent{
				Channel: "room.x",
				Action:  PresenceActionUpdate,
				Info: &sharedpb.PresenceInfo{
					SessionId:   "s1",
					UserId:      "u1",
					ClientId:    "c1",
					ConnectedAt: 1234,
					Data:        map[string]string{"status": "typing"},
				},
			},
		},
	}, 0)

	select {
	case ev := <-got:
		if ev.Action != PresenceActionUpdate {
			t.Fatalf("action = %v, want UPDATE", ev.Action)
		}
		if ev.Info.Data["status"] != "typing" {
			t.Fatalf("data = %+v, want {status:typing}", ev.Info.Data)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnPresence was not called")
	}
}
