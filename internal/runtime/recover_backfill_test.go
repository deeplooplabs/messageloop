package runtime

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/session"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// B1 §8.3 recovery/checkpoint rows against the S1M-17 hub merge: the replay
// frames themselves carry no backfill fields (they ride the blocking Send),
// so the hub checkpoint moves only through the explicit closing-point merge
// (finishRecovery) and the new-owner resume seed (recoveryCursor at the
// resumeCheckpoint consumption). These scenarios are pure in-memory (fake
// directory + memory-cluster backend + fake history broker): no Redis DB
// number is consumed — the same style as the remote-resume family in
// cluster_offsets_test.go.

// resumeConnectForBackfill drives one remote-resume Connect for the shared
// fixture session ("sess-off-resume") with a single recover subscription on
// dev:off.news, returning the client. The transport captures the full frame
// stream (bare Connected first, then the replay, then RecoverComplete).
func resumeConnectForBackfill(t *testing.T, node *Node, transport *capturingTransport, cursor *sharedv2.Position) *Session {
	t.Helper()
	ctx := context.Background()
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	msg := &clientpb.InboundMessage{
		Id: "msg-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:   testProtocolVersion,
			ClientId:  "client-1",
			Token:     "t",
			SessionId: "sess-off-resume",
			Subscriptions: []*clientpb.Subscription{
				{Channel: "dev:off.news", Recover: true, Cursor: cursor},
			},
		}},
	}
	require.NoError(t, client.HandleMessage(ctx, msg))
	return client
}

// resumeSnapshot builds the minimal remote-resume snapshot for the fixture
// session on dev:off.news with the given channel offset.
func resumeSnapshot(offset uint64) *ClusterSessionSnapshot {
	return &ClusterSessionSnapshot{
		SessionID: "sess-off-resume",
		UserID:    "user-1",
		ClientID:  "client-1",
		Subscriptions: []ClusterSubscriptionSnapshot{
			{Channel: "dev:off.news"},
		},
		ChannelOffsets: map[string]uint64{"dev:off.news": offset},
		BrokerEpoch:    "v2",
	}
}

// TestResumeReplay_MergesCheckpointIntoHub pins the B1 §8.3 "Replay updates
// hub" row: snapshot offset 5, replay 6..10 with no gap — the new owner's hub
// carries 10 (not the stale 5), and a snapshot taken after the replay
// contains 10.
func TestResumeReplay_MergesCheckpointIntoHub(t *testing.T) {
	node, _ := remoteResumeTestNodeWithOffsets(t, resumeSnapshot(5), nil, makeOffsetPubs(1, 10), "v2")
	transport := &capturingTransport{}
	client := resumeConnectForBackfill(t, node, transport, cursorOf("v2", 2))

	sub, ok := node.hub.LookupSubscriber("dev:off.news", client)
	require.True(t, ok)
	assert.Equal(t, uint64(10), sub.DeliveredOffset,
		"the replayed safe checkpoint (RecoverComplete.position) must merge into the hub")

	// The post-replay snapshot carries the merged checkpoint.
	snapshot := node.clusterSessionSnapshot(client)
	assert.Equal(t, uint64(10), snapshot.ChannelOffsets["dev:off.news"],
		"the post-replay snapshot must contain the merged checkpoint")
}

// TestResumeReplay_NextTakeoverCarriesCheckpoint pins the B1 §8.3 "Next
// takeover after replay" row: the post-replay checkpoint (10) feeds the next
// takeover's snapshot; the second resume starts from 10 — nothing is replayed
// again and the hub stays at 10 (no loss, no regression).
func TestResumeReplay_NextTakeoverCarriesCheckpoint(t *testing.T) {
	node, _ := remoteResumeTestNodeWithOffsets(t, resumeSnapshot(5), nil, makeOffsetPubs(1, 10), "v2")
	first := resumeConnectForBackfill(t, node, &capturingTransport{}, cursorOf("v2", 2))
	snapshot := node.clusterSessionSnapshot(first)
	require.Equal(t, uint64(10), snapshot.ChannelOffsets["dev:off.news"])

	// The next takeover serves this exact snapshot on a fresh node.
	node2, _ := remoteResumeTestNodeWithOffsets(t, snapshot, nil, makeOffsetPubs(1, 10), "v2")
	transport2 := &capturingTransport{}
	client2 := resumeConnectForBackfill(t, node2, transport2, nil)

	msgs := outboundMessages(t, transport2)
	assert.Empty(t, replayPublications(msgs),
		"nothing after checkpoint 10 may be replayed again")
	rc := findReplayComplete(msgs, "dev:off.news")
	require.NotNil(t, rc)
	off, set := posOffset(rc.GetPosition())
	assert.True(t, set)
	assert.Equal(t, uint64(10), off, "the echoed position must stay at the adopted checkpoint")
	sub, ok := node2.hub.LookupSubscriber("dev:off.news", client2)
	require.True(t, ok)
	assert.Equal(t, uint64(10), sub.DeliveredOffset)
}

// replayParkTransport lets the first okWrites frames through, parks the next
// write until release, then fails it — so the test can tear the attachment
// off (Detach) while a replay write is parked. A Detach while the write is
// parked means handleWriteError sees a superseded attachment and does not
// tear the session down, keeping the subscription (and its hub record)
// alive for the assertions.
type replayParkTransport struct {
	mu      sync.Mutex
	writes  int
	ok      int
	release chan struct{}
	once    sync.Once
}

func newReplayParkTransport(ok int) *replayParkTransport {
	return &replayParkTransport{
		ok:      ok,
		release: make(chan struct{}),
	}
}

func (t *replayParkTransport) Write([]byte) error {
	t.mu.Lock()
	t.writes++
	n := t.writes
	t.mu.Unlock()
	if n <= t.ok {
		return nil
	}
	<-t.release
	return errors.New("transport write failed")
}

func (t *replayParkTransport) WriteMany(data ...[]byte) error {
	for range data {
		if err := t.Write(nil); err != nil {
			return err
		}
	}
	return nil
}

func (t *replayParkTransport) Healthy() error { return nil }

func (t *replayParkTransport) Close(Disconnect) error {
	t.unblock()
	return nil
}

func (t *replayParkTransport) RemoteAddr() string { return "127.0.0.1:1" }

func (t *replayParkTransport) unblock() { t.once.Do(func() { close(t.release) }) }

func (t *replayParkTransport) writeCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.writes
}

// TestResumeReplay_PartialSendFailureCheckpointsAtLastWritten pins the B1
// §8.3 "Replay partial send failure" row: replay 6 succeeds, 7 fails — the
// merged checkpoint is 6 (the last written offset), never 7, and no frame
// past the failure reaches the wire.
func TestResumeReplay_PartialSendFailureCheckpointsAtLastWritten(t *testing.T) {
	node, _ := remoteResumeTestNodeWithOffsets(t, resumeSnapshot(5), nil, makeOffsetPubs(1, 10), "v2")
	// The connect stream is deterministic here: Connected, the presence
	// snapshot frame, replay 6, replay 7, ... — the transport lets the first
	// three writes through and parks the fourth (replay 7).
	transport := newReplayParkTransport(3)

	// The enqueue hook counts accepted enqueues. The replay sends are
	// sequential on the connect handler, so the fourth accepted enqueue
	// (Connected, Presence, replay 6, replay 7) proves replay 6's Send
	// already returned nil — the deterministic sync point before the Detach
	// below.
	enqueues := make(chan int, 16)
	count := 0
	var mu sync.Mutex
	session.SetBroadcastEnqueueHookForTest(func() {
		mu.Lock()
		count++
		c := count
		mu.Unlock()
		select {
		case enqueues <- c:
		default:
		}
	})
	defer session.SetBroadcastEnqueueHookForTest(nil)

	ctx := context.Background()
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	connected := make(chan error, 1)
	go func() {
		connected <- client.HandleMessage(ctx, &clientpb.InboundMessage{
			Id: "msg-1",
			Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
				Version:   testProtocolVersion,
				ClientId:  "client-1",
				Token:     "t",
				SessionId: "sess-off-resume",
				Subscriptions: []*clientpb.Subscription{
					{Channel: "dev:off.news", Recover: true},
				},
			}},
		})
	}()

	waitEnqueues := func(want int) {
		t.Helper()
		for {
			mu.Lock()
			c := count
			mu.Unlock()
			if c >= want {
				return
			}
			select {
			case <-enqueues:
			case <-time.After(2 * time.Second):
				t.Fatalf("only %d of %d enqueues accepted", c, want)
			}
		}
	}
	waitEnqueues(4)

	// Replay 6's Send returned (its write is on the wire) and replay 7 is
	// enqueued with its write parked. Tear the attachment off: replay 7's
	// Send fails fast without tearing the session or its subscription down.
	client.Detach(Disconnect{})
	transport.unblock()
	require.NoError(t, <-connected, "the connect must finish with the replay aborted at the failed send")

	// The merged checkpoint is the last written offset 6 — the replay frames
	// carry no backfill, so the merge happens exactly once at the closing
	// point with the RecoverComplete value.
	sub, ok := node.hub.LookupSubscriber("dev:off.news", client)
	require.True(t, ok, "the Detach keeps the subscription in the handover window")
	assert.Equal(t, uint64(6), sub.DeliveredOffset,
		"the partial replay must checkpoint at the last written offset, not past it")
	assert.LessOrEqual(t, transport.writeCount(), 4,
		"no frame past replay 6 may reach the wire")
}

// gappedHistoryBroker is the fake epoch broker whose History reports a gap
// over the pubs it serves — the B1 §8.3 "Replay gap partial" fixture.
type gappedHistoryBroker struct {
	fakeEpochHistoryBroker
	gapReason HistoryGapReason
}

func (b *gappedHistoryBroker) History(ch string, sinceOffset uint64, limit int) (*HistoryPage, error) {
	page, err := b.fakeEpochHistoryBroker.History(ch, sinceOffset, limit)
	if err != nil {
		return nil, err
	}
	page.Gap = true
	page.GapReason = b.gapReason
	return page, nil
}

// TestResumeReplay_GapPartialKeepsCheckpointAtHole pins the B1 §8.3 "Replay
// gap partial" row: cursor 5, History returns 7..10 with gap=true — the wire
// carries the replayed 7..10, but the echoed position and the hub checkpoint
// stay at the pre-replay checkpoint 5: a partial replay across an unproven
// hole must never advance the checkpoint past it.
func TestResumeReplay_GapPartialKeepsCheckpointAtHole(t *testing.T) {
	broker := &gappedHistoryBroker{
		fakeEpochHistoryBroker: fakeEpochHistoryBroker{
			epoch: "v2",
			pubs: []*Publication{
				{Channel: "dev:off.news", Offset: 7, Payload: []byte("m7")},
				{Channel: "dev:off.news", Offset: 8, Payload: []byte("m8")},
				{Channel: "dev:off.news", Offset: 9, Payload: []byte("m9")},
				{Channel: "dev:off.news", Offset: 10, Payload: []byte("m10")},
			},
		},
		gapReason: HistoryGapMiddle,
	}
	// Build the node the same way remoteResumeTestNodeWithOffsets does, with
	// the gap-reporting broker swapped in.
	directory := &fakeSessionDirectory{
		lease: &ClusterSessionLease{
			SessionID:     "sess-off-resume",
			NodeID:        "node-b",
			IncarnationID: "inc-b",
			LeaseVersion:  3,
		},
		snapshot: resumeSnapshot(5),
	}
	bus := &fakeClusterCommandBus{result: &ClusterCommandResult{Status: ClusterCommandStatusSucceeded}}
	cl, err := NewCluster(ClusterOptions{Enabled: true, NodeID: "node-a", IncarnationID: "inc-a", Backend: "memory"}, ClusterDependencies{
		SessionDirectory: directory,
		CommandBus:       bus,
		QueryStore:       fakeQueryStore{},
	})
	require.NoError(t, err)
	node := NewNode(&config.Server{RequireAuth: true, Namespace: "dev"})
	node.SetCluster(cl)
	node.SetBroker(broker)
	authProxy := &connectAuthProxyStub{userID: "user-1"}
	require.NoError(t, node.AddProxy(authProxy, "", SystemMethodAuthenticate))

	transport := &capturingTransport{}
	client := resumeConnectForBackfill(t, node, transport, nil)

	// The 7..10 frames went out on the wire...
	msgs := outboundMessages(t, transport)
	offsets := publicationOffsets(replayPublications(msgs))
	assert.Equal(t, []uint64{7, 8, 9, 10}, offsets, "the gapped range itself may replay")

	// ...but the echoed position and the hub checkpoint stay conservative.
	rc := findReplayComplete(msgs, "dev:off.news")
	require.NotNil(t, rc)
	assert.True(t, rc.GetGap())
	assert.Equal(t, sharedv2.GapReason_GAP_REASON_MIDDLE, rc.GetGapReason())
	off, set := posOffset(rc.GetPosition())
	assert.True(t, set)
	assert.Equal(t, uint64(5), off, "the echo must stay at the pre-replay checkpoint")
	sub, ok := node.hub.LookupSubscriber("dev:off.news", client)
	require.True(t, ok)
	assert.Equal(t, uint64(5), sub.DeliveredOffset,
		"the hub checkpoint must not jump across the unproven hole")
}

// TestResumeReplay_SnapshotAdoptionWithoutWrites pins the B1 §8.3 "Snapshot
// adoption" row: a remote resume whose channel has no replay (nothing after
// the checkpoint) and no live writes still seeds the new owner's hub with the
// adopted checkpoint — the resume recovery point becomes the local Max
// Written value immediately at adoption, before any write.
func TestResumeReplay_SnapshotAdoptionWithoutWrites(t *testing.T) {
	// History stops at 5: the resume replays nothing.
	node, _ := remoteResumeTestNodeWithOffsets(t, resumeSnapshot(5), nil, makeOffsetPubs(1, 5), "v2")
	transport := &capturingTransport{}
	client := resumeConnectForBackfill(t, node, transport, nil)

	msgs := outboundMessages(t, transport)
	assert.Empty(t, replayPublications(msgs), "nothing after checkpoint 5 exists to replay")

	// No live/replay write happened, yet the hub already carries the adopted
	// checkpoint (the resume seed at the resumeCheckpoint consumption).
	sub, ok := node.hub.LookupSubscriber("dev:off.news", client)
	require.True(t, ok)
	assert.Equal(t, uint64(5), sub.DeliveredOffset,
		"the resume must adopt the snapshot checkpoint into the hub before any write")

	// A snapshot taken right after the resume carries it, too.
	snapshot := node.clusterSessionSnapshot(client)
	assert.Equal(t, uint64(5), snapshot.ChannelOffsets["dev:off.news"])
}
