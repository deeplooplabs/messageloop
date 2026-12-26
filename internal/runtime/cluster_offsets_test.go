package runtime

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/config"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// --- B4: ClusterSessionSnapshot.ChannelOffsets ---

// --- B4: per-session per-channel last-delivered offset bookkeeping ---

// TestHub_Broadcast_RecordsDeliveredOffset verifies that the broadcast path
// records the last successfully delivered offset per exact subscription.
func TestHub_Broadcast_RecordsDeliveredOffset(t *testing.T) {
	ctx := context.Background()
	node := NewNode(nil)
	_ = node.Run(ctx)

	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs("sess-off", "user-off", "client-off")
	require.NoError(t, node.AddClient(client))
	require.NoError(t, node.AddSubscription(ctx, "off.ch", NewSubscriber(client, false)))

	offset, err := node.Publish("off.ch", publishPub([]byte("m1"), false))
	require.NoError(t, err)
	require.Equal(t, uint64(1), offset)
	// Delivery (and with it the offset bookkeeping) is asynchronous.
	require.Eventually(t, func() bool {
		sub, ok := node.hub.LookupSubscriber("off.ch", client)
		return ok && sub.DeliveredOffset == 1
	}, 2*time.Second, time.Millisecond, "broadcast must record the delivered offset")

	offset, err = node.Publish("off.ch", publishPub([]byte("m2"), false))
	require.NoError(t, err)
	require.Equal(t, uint64(2), offset)
	require.Eventually(t, func() bool {
		sub, ok := node.hub.LookupSubscriber("off.ch", client)
		return ok && sub.DeliveredOffset == 2
	}, 2*time.Second, time.Millisecond, "offsets must keep advancing")

	// Transient publications (offset 0) never update the bookkeeping.
	require.NoError(t, node.PublishTransient("off.ch", publishPub([]byte("evt"), false)))
	sub, ok := node.hub.LookupSubscriber("off.ch", client)
	require.True(t, ok)
	require.Equal(t, uint64(2), sub.DeliveredOffset, "transient publications must not move the offset")
}

// TestHub_Broadcast_WildcardDeliveryDoesNotRecordOffset verifies that
// wildcard pattern subscriptions are never offset-tracked: only exact
// channels carry resume offsets.
func TestHub_Broadcast_WildcardDeliveryDoesNotRecordOffset(t *testing.T) {
	ctx := context.Background()
	node := NewNode(nil)
	_ = node.Run(ctx)

	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs("sess-wc", "user-wc", "client-wc")
	require.NoError(t, node.AddClient(client))
	require.NoError(t, node.AddSubscription(ctx, "wc.*", NewSubscriber(client, false)))

	offset, err := node.Publish("wc.room", publishPub([]byte("m1"), false))
	require.NoError(t, err)
	require.Equal(t, uint64(1), offset)

	sub, ok := node.hub.LookupSubscriber("wc.*", client)
	require.True(t, ok)
	require.Zero(t, sub.DeliveredOffset, "wildcard patterns must not record delivered offsets")
}

// TestNode_RemoveSubscription_ClearsDeliveredOffset verifies the cleanup
// symmetry: unsubscribing removes the offset record, and re-subscribing
// starts fresh (no stale offset survives).
func TestNode_RemoveSubscription_ClearsDeliveredOffset(t *testing.T) {
	ctx := context.Background()
	node := NewNode(nil)
	_ = node.Run(ctx)

	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs("sess-clean", "user-clean", "client-clean")
	require.NoError(t, node.AddClient(client))
	require.NoError(t, node.AddSubscription(ctx, "clean.ch", NewSubscriber(client, false)))

	_, err = node.Publish("clean.ch", publishPub([]byte("m1"), false))
	require.NoError(t, err)
	// Delivery (and with it the offset bookkeeping) is asynchronous.
	require.Eventually(t, func() bool {
		sub, ok := node.hub.LookupSubscriber("clean.ch", client)
		return ok && sub.DeliveredOffset == 1
	}, 2*time.Second, time.Millisecond)

	require.NoError(t, node.RemoveSubscription("clean.ch", client))
	_, ok := node.hub.LookupSubscriber("clean.ch", client)
	require.False(t, ok, "unsubscribe must remove the subscription record")

	require.NoError(t, node.AddSubscription(ctx, "clean.ch", NewSubscriber(client, false)))
	sub, ok := node.hub.LookupSubscriber("clean.ch", client)
	require.True(t, ok)
	require.Zero(t, sub.DeliveredOffset, "re-subscription must not inherit the old offset")
}

// TestNode_Close_ClearsDeliveredOffset verifies that closing a session
// removes the subscription (and with it the offset bookkeeping).
func TestNode_Close_ClearsDeliveredOffset(t *testing.T) {
	ctx := context.Background()
	node := NewNode(nil)
	_ = node.Run(ctx)

	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs("sess-close", "user-close", "client-close")
	require.NoError(t, node.AddClient(client))
	require.NoError(t, node.AddSubscription(ctx, "close.ch", NewSubscriber(client, false)))

	_, err = node.Publish("close.ch", publishPub([]byte("m1"), false))
	require.NoError(t, err)

	require.NoError(t, client.Close(Disconnect{}))
	_, ok := node.hub.LookupSubscriber("close.ch", client)
	require.False(t, ok, "close must remove the subscription and its offset record")

	snapshot := node.clusterSessionSnapshot(client)
	require.NotContains(t, snapshot.ChannelOffsets, "close.ch")
}

// TestNode_EvictSessionForTakeover_RollbackClearsDeliveredOffsets verifies
// the takeover-eviction rollback symmetry: a rolled-back subscription starts
// with a fresh offset record, mirroring the ephemeral-flag re-read pattern.
func TestNode_EvictSessionForTakeover_RollbackClearsDeliveredOffsets(t *testing.T) {
	ctx := context.Background()
	node := NewNode(nil)
	_ = node.Run(ctx) // wire the memory broker handler for real deliveries

	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs("sess-evict-off", "user-evict", "client-evict")
	require.NoError(t, node.AddClient(client))
	require.NoError(t, node.AddSubscription(ctx, "evict.off", NewSubscriber(client, false)))

	_, err = node.Publish("evict.off", publishPub([]byte("m1"), false))
	require.NoError(t, err)
	// Delivery (and with it the offset bookkeeping) is asynchronous.
	require.Eventually(t, func() bool {
		sub, ok := node.hub.LookupSubscriber("evict.off", client)
		return ok && sub.DeliveredOffset == 1
	}, 2*time.Second, time.Millisecond)

	// Swap in a broker that fails Unsubscribe so the fence rolls back.
	node.SetBroker(&evictTestBroker{failUnsubCh: "evict.off", subscribed: make(map[string]bool)})
	err = client.Fence(DisconnectStale)
	require.Error(t, err)

	sub, ok := node.hub.LookupSubscriber("evict.off", client)
	require.True(t, ok, "eviction rollback must restore the subscription")
	require.Zero(t, sub.DeliveredOffset, "rollback must clear the delivered offset bookkeeping")
}

// TestNode_ClusterSessionSnapshot_IncludesChannelOffsets verifies that the
// snapshot carries the per-channel last-delivered offset recorded by the hub
// broadcast path, so a cross-node resume can recover from
// ChannelOffsets[ch]+1 instead of trusting the client-reported offset.
func TestNode_ClusterSessionSnapshot_IncludesChannelOffsets(t *testing.T) {
	node := NewNode(nil)
	_ = node.Run(context.Background())

	client, _, err := NewClient(context.Background(), node, noopTransport{}, JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs("sess-off-snap", "user-off", "client-off")
	require.NoError(t, node.AddClient(client))
	require.NoError(t, node.AddSubscription(context.Background(), "snap.ch", NewSubscriber(client, false)))

	offset, err := node.Publish("snap.ch", publishPub([]byte("m1"), false))
	require.NoError(t, err)
	require.Equal(t, uint64(1), offset)

	// Delivery (and with it the offset bookkeeping) is asynchronous.
	require.Eventually(t, func() bool {
		snapshot := node.clusterSessionSnapshot(client)
		return snapshot.ChannelOffsets["snap.ch"] == 1
	}, 2*time.Second, time.Millisecond, "snapshot must carry per-channel delivered offsets")
}

// TestClusterSessionSnapshot_ChannelOffsets_RoundTrip verifies that
// ChannelOffsets survives the JSON snapshot round trip used by the session
// directory (Redis).
func TestClusterSessionSnapshot_ChannelOffsets_RoundTrip(t *testing.T) {
	snapshot := &ClusterSessionSnapshot{
		SessionID:     "sess-rt",
		UserID:        "user-1",
		ClientID:      "client-1",
		Protocol:      "ws",
		Subscriptions: []ClusterSubscriptionSnapshot{{Channel: "news"}},
		ChannelOffsets: map[string]uint64{
			"news":   42,
			"sports": 7,
		},
		BrokerEpoch: "epoch-1",
	}
	data, err := json.Marshal(snapshot)
	require.NoError(t, err)

	var decoded ClusterSessionSnapshot
	require.NoError(t, json.Unmarshal(data, &decoded))
	require.Equal(t, snapshot.ChannelOffsets, decoded.ChannelOffsets, "channel offsets must survive the JSON round trip")
}

// makeOffsetPubs builds history publications with offsets first..last.
func makeOffsetPubs(first, last uint64) []*Publication {
	pubs := make([]*Publication, 0, last-first+1)
	for i := first; i <= last; i++ {
		pubs = append(pubs, &Publication{Offset: i, Payload: []byte("m")})
	}
	return pubs
}

// remoteResumeTestNode wires a node that can remote-resume "sess-off-resume"
// with the given snapshot and broker history.
func remoteResumeTestNode(t *testing.T, snapshot *ClusterSessionSnapshot, history []*Publication, epoch string) *Node {
	t.Helper()
	node, _ := remoteResumeTestNodeWithOffsets(t, snapshot, nil, history, epoch)
	return node
}

// remoteResumeTestNodeWithOffsets is remoteResumeTestNode with a seeded
// offsets HASH (S1M-13): the fake directory serves the offsets as the H
// values of the fused resume read.
func remoteResumeTestNodeWithOffsets(t *testing.T, snapshot *ClusterSessionSnapshot, offsets map[string]uint64, history []*Publication, epoch string) (*Node, *fakeSessionDirectory) {
	t.Helper()
	directory := &fakeSessionDirectory{
		lease: &ClusterSessionLease{
			SessionID:     "sess-off-resume",
			NodeID:        "node-b",
			IncarnationID: "inc-b",
			LeaseVersion:  3,
		},
		snapshot:       snapshot,
		sessionOffsets: map[string]map[string]uint64{"sess-off-resume": offsets},
	}
	bus := &fakeClusterCommandBus{result: &ClusterCommandResult{Status: ClusterCommandStatusSucceeded}}
	runtime, err := NewCluster(ClusterOptions{Enabled: true, NodeID: "node-a", IncarnationID: "inc-a", Backend: "memory"}, ClusterDependencies{
		SessionDirectory: directory,
		CommandBus:       bus,
		QueryStore:       fakeQueryStore{},
	})
	require.NoError(t, err)

	node := NewNode(&config.Server{RequireAuth: true, Namespace: "dev"})
	node.SetCluster(runtime)
	node.SetBroker(&fakeEpochHistoryBroker{epoch: epoch, pubs: history})
	authProxy := &connectAuthProxyStub{userID: "user-1"}
	require.NoError(t, node.AddProxy(authProxy, "", SystemMethodAuthenticate))
	return node, directory
}

// connectOffsets returns the offsets of the replayed publications of a remote
// resume Connect, read from the full replay stream.
func connectOffsets(t *testing.T, node *Node, transport *capturingTransport, clientOffset uint64, clientEpoch string) []uint64 {
	t.Helper()
	return connectOffsetsWithCursor(t, node, transport, cursorOf(clientEpoch, clientOffset))
}

// connectOffsetsWithCursor is connectOffsets with an explicit cursor
// position: nil builds a subscription WITHOUT a cursor — the S1M-13 case
// where C must count as absent (cursorOf(epoch, 0) is an explicitly-set
// zero, which max(S,H,C) legitimately treats as present).
func connectOffsetsWithCursor(t *testing.T, node *Node, transport *capturingTransport, cursor *sharedv2.Position) []uint64 {
	t.Helper()
	ctx := context.Background()
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)

	msg := &clientpb.InboundMessage{
		Id: "msg-1",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{
				Version:   testProtocolVersion,
				ClientId:  "client-1",
				Token:     "t",
				SessionId: "sess-off-resume",
				Subscriptions: []*clientpb.Subscription{
					{Channel: "dev:off.news", Recover: true, Cursor: cursor},
				},
			},
		},
	}
	require.NoError(t, client.HandleMessage(ctx, msg))
	return publicationOffsets(replayPublications(outboundMessages(t, transport)))
}

// TestClient_RemoteResume_ServerOffsetWinsOverClientOffset pins the S1M-13
// max(S,H,C) checkpoint semantics for the S-vs-C comparison: the checkpoint
// is the LARGEST existing value, so a client cursor behind the
// server-recorded offset recovers from the snapshot's value (the snapshot is
// a lower bound of what was actually delivered), while a cursor AHEAD of the
// snapshot replays from the cursor instead of re-delivering what the client
// already confirmed (design §3.2:259-261, §10:806).
func TestClient_RemoteResume_ServerOffsetWinsOverClientOffset(t *testing.T) {
	snapshot := &ClusterSessionSnapshot{
		SessionID:     "sess-off-resume",
		UserID:        "user-1",
		ClientID:      "client-1",
		Subscriptions: []ClusterSubscriptionSnapshot{{Channel: "dev:off.news"}},
		ChannelOffsets: map[string]uint64{
			"dev:off.news": 5,
		},
		BrokerEpoch: "v2",
	}
	node, _ := remoteResumeTestNodeWithOffsets(t, snapshot, nil, makeOffsetPubs(1, 10), "v2")
	offsets := connectOffsets(t, node, &capturingTransport{}, 2, "v2")
	assert.Equal(t, []uint64{6, 7, 8, 9, 10}, offsets,
		"max(5, 2) = 5: the server-recorded offset must win when the client cursor is behind")
}

// TestClient_RemoteResume_ClientCursorAheadReplaysFromCursor is the other
// half of the max(S,H,C) adaptation (§6): S and C both present with C > S —
// the resume replays from C+1 instead of re-sending everything the client
// already has.
func TestClient_RemoteResume_ClientCursorAheadReplaysFromCursor(t *testing.T) {
	snapshot := &ClusterSessionSnapshot{
		SessionID:     "sess-off-resume",
		UserID:        "user-1",
		ClientID:      "client-1",
		Subscriptions: []ClusterSubscriptionSnapshot{{Channel: "dev:off.news"}},
		ChannelOffsets: map[string]uint64{
			"dev:off.news": 5,
		},
		BrokerEpoch: "v2",
	}
	node, _ := remoteResumeTestNodeWithOffsets(t, snapshot, nil, makeOffsetPubs(1, 10), "v2")
	offsets := connectOffsets(t, node, &capturingTransport{}, 8, "v2")
	assert.Equal(t, []uint64{9, 10}, offsets,
		"max(5, 8) = 8: the client cursor ahead of the snapshot must win and replay from 9")
}

// TestClient_RemoteResume_FlushedOffsetUsedWhenSnapshotMissing is the H leg
// of max(S,H,C): a snapshot with no ChannelOffsets for the channel but a
// persisted offsets HASH entry recovers from H+1 (S1M-13, design §3.2:252).
func TestClient_RemoteResume_FlushedOffsetUsedWhenSnapshotMissing(t *testing.T) {
	snapshot := &ClusterSessionSnapshot{
		SessionID:     "sess-off-resume",
		UserID:        "user-1",
		ClientID:      "client-1",
		Subscriptions: []ClusterSubscriptionSnapshot{{Channel: "dev:off.news"}},
		BrokerEpoch:   "v2",
	}
	offsets := map[string]uint64{"dev:off.news": 6}
	node, _ := remoteResumeTestNodeWithOffsets(t, snapshot, offsets, makeOffsetPubs(1, 10), "v2")
	offsetsReplayed := connectOffsetsWithCursor(t, node, &capturingTransport{}, nil)
	assert.Equal(t, []uint64{7, 8, 9, 10}, offsetsReplayed,
		"the flushed offsets HASH value (6) must drive the checkpoint when the snapshot has none")
}

// TestClient_RemoteResume_FlushedOffsetLosesToLargerCursor — max() over all
// three: S missing, H = 4, C = 9 → checkpoint 9.
func TestClient_RemoteResume_FlushedOffsetLosesToLargerCursor(t *testing.T) {
	snapshot := &ClusterSessionSnapshot{
		SessionID:     "sess-off-resume",
		UserID:        "user-1",
		ClientID:      "client-1",
		Subscriptions: []ClusterSubscriptionSnapshot{{Channel: "dev:off.news"}},
		BrokerEpoch:   "v2",
	}
	offsets := map[string]uint64{"dev:off.news": 4}
	node, _ := remoteResumeTestNodeWithOffsets(t, snapshot, offsets, makeOffsetPubs(1, 10), "v2")
	offsetsReplayed := connectOffsets(t, node, &capturingTransport{}, 9, "v2")
	assert.Equal(t, []uint64{10}, offsetsReplayed,
		"max(H=4, C=9) = 9: the larger cursor wins over the flushed offset")
}

// TestClient_RemoteResume_SnapshotEpochMismatchForcesFullRecovery verifies
// that a snapshot whose BrokerEpoch differs from the current broker epoch
// invalidates the server-recorded offsets: recovery starts over.
func TestClient_RemoteResume_SnapshotEpochMismatchForcesFullRecovery(t *testing.T) {
	snapshot := &ClusterSessionSnapshot{
		SessionID:     "sess-off-resume",
		UserID:        "user-1",
		ClientID:      "client-1",
		Subscriptions: []ClusterSubscriptionSnapshot{{Channel: "dev:off.news"}},
		ChannelOffsets: map[string]uint64{
			"dev:off.news": 5,
		},
		BrokerEpoch: "v1", // broker restarted since the snapshot was taken
	}
	node := remoteResumeTestNode(t, snapshot, makeOffsetPubs(1, 10), "v2")
	offsets := connectOffsets(t, node, &capturingTransport{}, 2, "v2")
	assert.Equal(t, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, offsets,
		"a snapshot epoch mismatch must force full recovery")
}

// TestClient_RemoteResume_MissingCheckpointSkipped verifies the adapted
// resume rule (S1M-13 §6: "S、H、C 皆缺才 skip"): with no snapshot offset,
// no flushed offsets HASH entry AND no client cursor there is no recovery
// point — recovery is skipped entirely, nothing is replayed from the
// beginning.
func TestClient_RemoteResume_MissingCheckpointSkipped(t *testing.T) {
	snapshot := &ClusterSessionSnapshot{
		SessionID:     "sess-off-resume",
		UserID:        "user-1",
		ClientID:      "client-1",
		Subscriptions: []ClusterSubscriptionSnapshot{{Channel: "dev:off.news"}},
		BrokerEpoch:   "v2",
	}
	node, _ := remoteResumeTestNodeWithOffsets(t, snapshot, nil, makeOffsetPubs(1, 10), "v2")
	offsets := connectOffsetsWithCursor(t, node, &capturingTransport{}, nil)
	assert.Empty(t, offsets,
		"with S, H and C all absent the resume must skip recovery, not replay from the beginning")
}

// TestClient_RemoteResume_ClientCursorReplaysWhenSnapshotMissing is the
// §10:806 semantic change (the B1 §8 Snapshot-wins matrix entry, updated):
// a snapshot with no offset NO LONGER forces a skip when the client carries
// a cursor — the resume replays from the cursor's offset+1. The client
// claims its own cursor, so a stale cursor only over-delivers (deduped by
// the stable message ID), never under-delivers.
func TestClient_RemoteResume_ClientCursorReplaysWhenSnapshotMissing(t *testing.T) {
	snapshot := &ClusterSessionSnapshot{
		SessionID:     "sess-off-resume",
		UserID:        "user-1",
		ClientID:      "client-1",
		Subscriptions: []ClusterSubscriptionSnapshot{{Channel: "dev:off.news"}},
		BrokerEpoch:   "v2",
	}
	node, _ := remoteResumeTestNodeWithOffsets(t, snapshot, nil, makeOffsetPubs(1, 10), "v2")
	offsets := connectOffsets(t, node, &capturingTransport{}, 2, "v2")
	assert.Equal(t, []uint64{3, 4, 5, 6, 7, 8, 9, 10}, offsets,
		"a snapshot without an offset must no longer skip when the client carries a cursor: replay from C+1")
}
