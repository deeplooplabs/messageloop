package session

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// --- B1 §7.2: MergeMaxWrittenOffset semantics (pure projection update) ---

// TestHub_MergeMaxWrittenOffset_Semantics pins the guards of the hub
// projection entry: offset 0 is a no-op, wildcard patterns are a no-op,
// a removed subscription is a no-op that never recreates the record, and
// the max-guard never lets the checkpoint regress.
func TestHub_MergeMaxWrittenOffset_Semantics(t *testing.T) {
	rt := newFakeRuntime()
	h := rt.hub
	client := newTestClientOnRuntime(t, rt, "sess-merge", "user-merge", &mockTransport{})
	_, err := h.AddSub("merge.ch", Subscriber{Session: client, Ephemeral: false})
	require.NoError(t, err)

	// Offset 0 never records (transient publications carry 0).
	h.MergeMaxWrittenOffset("merge.ch", client, 0)
	sub, ok := h.LookupSubscriber("merge.ch", client)
	require.True(t, ok)
	assert.Zero(t, sub.DeliveredOffset, "offset 0 must be a no-op")

	// A normal merge advances; a lower value never regresses (max-guard).
	h.MergeMaxWrittenOffset("merge.ch", client, 5)
	sub, _ = h.LookupSubscriber("merge.ch", client)
	assert.Equal(t, uint64(5), sub.DeliveredOffset)
	h.MergeMaxWrittenOffset("merge.ch", client, 3)
	sub, _ = h.LookupSubscriber("merge.ch", client)
	assert.Equal(t, uint64(5), sub.DeliveredOffset, "the max-guard must not regress the checkpoint")

	// Wildcard patterns are not channels: never recorded, even with a live
	// wildcard subscription.
	_, err = h.AddSub("merge.*", Subscriber{Session: client, Ephemeral: false})
	require.NoError(t, err)
	h.MergeMaxWrittenOffset("merge.*", client, 9)
	sub, ok = h.LookupSubscriber("merge.*", client)
	require.True(t, ok)
	assert.Zero(t, sub.DeliveredOffset, "wildcard patterns must stay untracked")

	// A removed subscription is a no-op — the record is not recreated.
	_, found := h.RemoveSub("merge.ch", client)
	require.True(t, found)
	h.MergeMaxWrittenOffset("merge.ch", client, 7)
	_, ok = h.LookupSubscriber("merge.ch", client)
	assert.False(t, ok, "a merge must not recreate a removed subscription")

	// A nil session is a defensive no-op.
	assert.NotPanics(t, func() { h.MergeMaxWrittenOffset("merge.ch", nil, 7) })
}

// --- B1 §8.1 backfill timing matrix, adapted to the S1M-17 non-blocking
// fan-out (the sync point moved from the broadcast return to the transport
// write record) ---

// subShardOffset reads the recorded checkpoint straight from the sub shard.
func subShardOffset(t *testing.T, h *Hub, ch string, c *Session) uint64 {
	t.Helper()
	shard := h.subShards[index(ch, numHubShards)]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	sub, ok := shard.subs[ch][c.SessionID()]
	require.True(t, ok, "subscription must exist")
	return sub.DeliveredOffset
}

// TestWriterBackfill_BatchMaxWritten pins the "Batch max written" row
// (B1 §8.1): offsets 1..3 ride ONE frame per subscriber, and the single
// writer-side merge records the batch maximum per exact subscriber.
func TestWriterBackfill_BatchMaxWritten(t *testing.T) {
	rt := newFakeRuntime()
	h := rt.hub
	tr1 := &mockTransport{}
	tr2 := &mockTransport{}
	client1 := newTestClientOnRuntime(t, rt, "sess-batch-1", "user-1", tr1)
	client2 := newTestClientOnRuntime(t, rt, "sess-batch-2", "user-2", tr2)
	_, _ = h.AddSub("batch.ch", Subscriber{Session: client1, Ephemeral: false})
	_, _ = h.AddSub("batch.ch", Subscriber{Session: client2, Ephemeral: false})

	pubs := []*Publication{
		{Channel: "batch.ch", Offset: 1, Payload: []byte("one")},
		{Channel: "batch.ch", Offset: 2, Payload: []byte("two")},
		{Channel: "batch.ch", Offset: 3, Payload: []byte("three")},
	}
	require.NoError(t, h.BroadcastPublications("batch.ch", pubs))

	waitForTransportMessages(t, 1, tr1, tr2)
	require.Eventually(t, func() bool {
		return subShardOffset(t, h, "batch.ch", client1) == 3 &&
			subShardOffset(t, h, "batch.ch", client2) == 3
	}, 2*time.Second, time.Millisecond,
		"each exact subscriber must record the batch maximum once the frame was written")
}

// failingTransport fails every Write with err until it is set to nil.
type failingTransport struct {
	mockTransport
	mu  sync.Mutex
	err error
}

func (f *failingTransport) Write(data []byte) error {
	f.mu.Lock()
	err := f.err
	f.mu.Unlock()
	if err != nil {
		return err
	}
	return f.mockTransport.Write(data)
}

func (f *failingTransport) setErr(err error) {
	f.mu.Lock()
	f.err = err
	f.mu.Unlock()
}

// TestWriterBackfill_WriteFailureNoAdvance pins the "Write failure" row
// (B1 §8.1): a failed write neither advances the checkpoint nor leaves a
// writer behind — the session closes, and no later frame can produce a new
// offset through the dead writer.
func TestWriterBackfill_WriteFailureNoAdvance(t *testing.T) {
	rt := newFakeRuntime()
	h := rt.hub
	tr := &failingTransport{}
	tr.setErr(errors.New("write failed"))
	client := newTestClientOnRuntime(t, rt, "sess-fail", "user-fail", tr)
	_, _ = h.AddSub("fail.ch", Subscriber{Session: client, Ephemeral: false})

	require.NoError(t, h.BroadcastPublication("fail.ch", newTestPublication("fail.ch", 5)))

	// The write failure closes the session (§7 write-error mapping)...
	require.Eventually(t, func() bool { return client.State() == SessionClosed },
		2*time.Second, time.Millisecond, "the failed write must close the session")
	// ...and the frame was never confirmed, so nothing was recorded.
	assert.Equal(t, uint64(0), subShardOffset(t, h, "fail.ch", client))

	// The writer is gone and the queue closed with it: further fan-outs are
	// rejected without producing new offsets.
	require.NoError(t, h.BroadcastPublication("fail.ch", newTestPublication("fail.ch", 6)))
	assert.Equal(t, uint64(0), subShardOffset(t, h, "fail.ch", client),
		"no write may advance the checkpoint after the writer died")
}

// TestWriterBackfill_QueueDropOnDetach pins the "Queue drop on detach" row
// (B1 §8.1): a frame still in the queue when Detach closes it fails with
// not-attached and never backfills — "detach 时在队的帧不回填", unchanged
// from the pre-S1M-17 semantics.
func TestWriterBackfill_QueueDropOnDetach(t *testing.T) {
	rt := newFakeRuntime()
	h := rt.hub
	slow := &blockingTransport{release: make(chan struct{})}
	client := newTestClientOnRuntime(t, rt, "sess-drop", "user-drop", slow)
	_, _ = h.AddSub("drop.ch", Subscriber{Session: client, Ephemeral: false})

	// Park the writer on a transient frame (offset 0 — no backfill), so the
	// next frame stays pending in the queue.
	require.NoError(t, h.BroadcastPublication("drop.ch", &Publication{Channel: "drop.ch", Offset: 0, Payload: []byte("evt")}))
	require.NoError(t, h.BroadcastPublication("drop.ch", newTestPublication("drop.ch", 5)))

	// Detach closes the queue: the pending offset-5 frame fails with
	// ErrSessionNotAttached and is dropped unrecorded.
	client.Detach(Disconnect{})
	assert.Equal(t, SessionDetached, client.State())
	assert.Equal(t, uint64(0), subShardOffset(t, h, "drop.ch", client),
		"the frame dropped by the detach must not be recorded")

	// Cleanup: release the parked write so the old writer exits.
	slow.unblock()
}

// TestWriterBackfill_DetachThenLaterWrite pins the "Detach then later write"
// row (B1 §8.1): after the dropped pending frame, a re-attach plus a live
// write advances the checkpoint PAST the failed frame's offset. The value is
// explicitly NOT a contiguous prefix — it is a per-channel max.
func TestWriterBackfill_DetachThenLaterWrite(t *testing.T) {
	rt := newFakeRuntime()
	h := rt.hub
	slow := &blockingTransport{release: make(chan struct{})}
	client := newTestClientOnRuntime(t, rt, "sess-later", "user-later", slow)
	_, _ = h.AddSub("later.ch", Subscriber{Session: client, Ephemeral: false})

	// Same setup as the drop test: parked writer (transient), pending
	// offset-5 frame, detach drops it.
	require.NoError(t, h.BroadcastPublication("later.ch", &Publication{Channel: "later.ch", Offset: 0, Payload: []byte("evt")}))
	require.NoError(t, h.BroadcastPublication("later.ch", newTestPublication("later.ch", 5)))
	client.Detach(Disconnect{})
	assert.Equal(t, uint64(0), subShardOffset(t, h, "later.ch", client))
	slow.unblock()

	// Local resume: attach a healthy transport and deliver offset 6 live.
	fresh := &mockTransport{}
	require.NoError(t, client.Attach(&Attachment{Transport: fresh, Marshaler: JSONMarshaler{}, Protocol: "ws"}))
	require.NoError(t, h.BroadcastPublication("later.ch", newTestPublication("later.ch", 6)))
	require.Eventually(t, func() bool {
		return subShardOffset(t, h, "later.ch", client) == 6
	}, 2*time.Second, time.Millisecond)
	assert.Equal(t, 1, fresh.getMessageCount())
	// Offset 5 was never delivered, yet the recorded checkpoint is 6: the
	// Max Written checkpoint is a per-channel max, not a contiguous cursor
	// (B1 §7.1).
}

// TestWriterBackfill_TransientExcluded pins the "Transient excluded" row
// (B1 §8.1): a transient publication (offset 0) carries no backfill fields,
// so the confirmed transient write never moves the checkpoint.
func TestWriterBackfill_TransientExcluded(t *testing.T) {
	rt := newFakeRuntime()
	h := rt.hub
	tr := &mockTransport{}
	client := newTestClientOnRuntime(t, rt, "sess-transient", "user-transient", tr)
	_, _ = h.AddSub("transient.ch", Subscriber{Session: client, Ephemeral: false})

	require.NoError(t, h.BroadcastPublication("transient.ch", newTestPublication("transient.ch", 5)))
	require.Eventually(t, func() bool {
		return subShardOffset(t, h, "transient.ch", client) == 5
	}, 2*time.Second, time.Millisecond)

	require.NoError(t, h.BroadcastPublication("transient.ch", &Publication{Channel: "transient.ch", Offset: 0, Payload: []byte("evt")}))
	waitForTransportMessages(t, 2, tr)
	assert.Equal(t, uint64(5), subShardOffset(t, h, "transient.ch", client),
		"the transient write must not move the checkpoint")
}

// TestWriterBackfill_WildcardExcluded pins the "Wildcard excluded" row
// (B1 §8.1): a session subscribed both exactly and via a wildcard receives
// the publication exactly once, and only the exact subscription's record
// advances; a wildcard-only subscriber is never recorded.
func TestWriterBackfill_WildcardExcluded(t *testing.T) {
	rt := newFakeRuntime()
	h := rt.hub
	trBoth := &mockTransport{}
	trWild := &mockTransport{}
	clientBoth := newTestClientOnRuntime(t, rt, "sess-both", "user-both", trBoth)
	clientWild := newTestClientOnRuntime(t, rt, "sess-wild", "user-wild", trWild)
	_, err := h.AddSub("wcx.ch", Subscriber{Session: clientBoth, Ephemeral: false})
	require.NoError(t, err)
	_, err = h.AddSub("wcx.*", Subscriber{Session: clientBoth, Ephemeral: false})
	require.NoError(t, err)
	_, err = h.AddSub("wcx.*", Subscriber{Session: clientWild, Ephemeral: false})
	require.NoError(t, err)

	require.NoError(t, h.BroadcastPublication("wcx.ch", newTestPublication("wcx.ch", 3)))

	waitForTransportMessages(t, 1, trBoth, trWild)
	assert.Equal(t, 1, trBoth.getMessageCount(), "exact + wildcard must deliver exactly once")
	assert.Equal(t, 1, trWild.getMessageCount())
	require.Eventually(t, func() bool {
		return subShardOffset(t, h, "wcx.ch", clientBoth) == 3
	}, 2*time.Second, time.Millisecond, "only the exact record advances")
	wild, ok := h.LookupSubscriber("wcx.*", clientWild)
	require.True(t, ok)
	assert.Zero(t, wild.DeliveredOffset, "wildcard subscriptions are never offset-tracked")
}

// --- non-blocking entry behaviors ---

// parkSignalTransport blocks every Write, signals when the first write
// started, and records Close reasons — so the test can park the writer
// deterministically before filling the send lane and assert the close code.
type parkSignalTransport struct {
	mu        sync.Mutex
	reasons   []Disconnect
	started   chan struct{}
	release   chan struct{}
	unblocked sync.Once
}

func newParkSignalTransport() *parkSignalTransport {
	return &parkSignalTransport{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
}

func (p *parkSignalTransport) Write([]byte) error {
	select {
	case p.started <- struct{}{}:
	default:
	}
	<-p.release
	return nil
}

func (p *parkSignalTransport) WriteMany(data ...[]byte) error {
	for range data {
		if err := p.Write(nil); err != nil {
			return err
		}
	}
	return nil
}

func (p *parkSignalTransport) Healthy() error { return nil }

func (p *parkSignalTransport) Close(d Disconnect) error {
	p.mu.Lock()
	p.reasons = append(p.reasons, d)
	p.mu.Unlock()
	p.unblock()
	return nil
}

func (p *parkSignalTransport) RemoteAddr() string { return "127.0.0.1:1" }

func (p *parkSignalTransport) unblock() { p.unblocked.Do(func() { close(p.release) }) }

func (p *parkSignalTransport) waitStarted(t *testing.T) {
	t.Helper()
	select {
	case <-p.started:
	case <-time.After(2 * time.Second):
		t.Fatal("the writer never started its first write")
	}
}

func (p *parkSignalTransport) record() []Disconnect {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]Disconnect(nil), p.reasons...)
}

// TestTryEnqueueBytes_LaneFullClosesSlowConsumer pins the queue-full policy
// through the non-blocking entry: a full Data lane fails the enqueue and
// closes the session with 3512 — the same behavior enqueueBytes always had.
func TestTryEnqueueBytes_LaneFullClosesSlowConsumer(t *testing.T) {
	transport := newParkSignalTransport()
	rt := newFakeRuntime()
	client, _, err := NewClient(context.Background(), rt, transport, JSONMarshaler{})
	require.NoError(t, err)
	require.NoError(t, client.Attach(&Attachment{Transport: transport, Marshaler: JSONMarshaler{}, Protocol: "ws"}))

	msg := MakeOutboundMessage(nil, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_Publication{
			Publication: &clientpb.MessageBatch{Messages: []*clientpb.Message{{Id: "m"}}},
		}
	})
	frameBytes, err := JSONMarshaler{}.Marshal(msg)
	require.NoError(t, err)

	// Park the writer on the first data frame deterministically, then fill
	// the Data lane: sendQueueDataDepth more frames fit, and the next enqueue
	// must fail fast and close with 3512.
	require.NoError(t, client.tryEnqueueBytes(frameBytes, false, JSONMarshaler{}, "", 0))
	transport.waitStarted(t)
	for i := 0; i < sendQueueDataDepth; i++ {
		require.NoError(t, client.tryEnqueueBytes(frameBytes, false, JSONMarshaler{}, "", 0))
	}
	err = client.tryEnqueueBytes(frameBytes, false, JSONMarshaler{}, "", 0)
	require.ErrorIs(t, err, ErrSendQueueFull)
	require.Eventually(t, func() bool {
		return client.State() == SessionClosed && len(transport.record()) > 0
	}, 5*time.Second, time.Millisecond)
	reasons := transport.record()
	require.NotEmpty(t, reasons)
	assert.Equal(t, DisconnectSlowConsumer.Code, reasons[0].Code, "lane full must close with 3512")

	transport.unblock()
}

// TestSendAsync_NonBlockingEntry covers the exported non-blocking entry used
// by the presence/GapNotice fan-outs: it enqueues without waiting for the
// write (transient signal frame — no backfill), and a Detached session fails
// fast with ErrSessionNotAttached.
func TestSendAsync_NonBlockingEntry(t *testing.T) {
	rt := newFakeRuntime()
	h := rt.hub
	tr := &mockTransport{}
	client := newTestClientOnRuntime(t, rt, "sess-async", "user-async", tr)
	_, _ = h.AddSub("async.ch", Subscriber{Session: client, Ephemeral: false})

	pong := MakeOutboundMessage(nil, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_Pong{Pong: &clientpb.Pong{}}
	})
	require.NoError(t, client.SendAsync(context.Background(), pong))
	require.Eventually(t, func() bool { return tr.getMessageCount() == 1 },
		2*time.Second, time.Millisecond, "the enqueued signal frame must reach the transport")
	assert.Equal(t, uint64(0), subShardOffset(t, h, "async.ch", client),
		"SendAsync frames carry no backfill")

	// Detached: the queue is closed, the entry fails fast.
	client.Detach(Disconnect{})
	err := client.SendAsync(context.Background(), pong)
	assert.ErrorIs(t, err, ErrSessionNotAttached)
}

// TestBroadcastEnqueueHook_FiresOnAccept pins the hook contract after S1M-17:
// it fires when the queue accepts the frame — even while the writer is
// blocked, i.e. strictly before any write confirmation.
func TestBroadcastEnqueueHook_FiresOnAccept(t *testing.T) {
	rt := newFakeRuntime()
	h := rt.hub
	slow := &blockingTransport{release: make(chan struct{})}
	client := newTestClientOnRuntime(t, rt, "sess-hook", "user-hook", slow)
	_, _ = h.AddSub("hook.ch", Subscriber{Session: client, Ephemeral: false})

	fired := make(chan struct{}, 1)
	SetBroadcastEnqueueHookForTest(func() { fired <- struct{}{} })
	defer SetBroadcastEnqueueHookForTest(nil)

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = h.BroadcastPublication("hook.ch", newTestPublication("hook.ch", 1))
	}()
	select {
	case <-fired:
		// The hook fired while the writer is still parked: accept-time, not
		// write-time.
	case <-time.After(2 * time.Second):
		t.Fatal("the enqueue hook never fired for an accepted broadcast frame")
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the broadcast never returned; it must not wait for the write")
	}
	slow.unblock()
}

// --- ordering invariants ---

// TestHub_BroadcastPublication_FanoutOrderPreserved pins the ordering
// invariant over a >8-subscriber fan-out (the former parallel-wave branch):
// every session's same-channel data frames arrive in enqueue order. The
// order never depended on the write confirmation — it rides the single FIFO
// queue (B1 §8.2 "Fanout parallel" / "Session writer FIFO").
func TestHub_BroadcastPublication_FanoutOrderPreserved(t *testing.T) {
	rt := newFakeRuntime()
	h := rt.hub
	const n = 12
	transports := make([]*mockTransport, n)
	clients := make([]*Session, n)
	for i := 0; i < n; i++ {
		transports[i] = &mockTransport{}
		clients[i] = newTestClientOnRuntime(t, rt, fmt.Sprintf("sess-ord-%d", i), fmt.Sprintf("user-%d", i), transports[i])
		_, err := h.AddSub("ord.ch", Subscriber{Session: clients[i], Ephemeral: false})
		require.NoError(t, err)
	}

	for offset := uint64(1); offset <= 5; offset++ {
		require.NoError(t, h.BroadcastPublication("ord.ch", newTestPublication("ord.ch", offset)))
	}

	waitForTransportMessages(t, 5, transports...)
	for i, tr := range transports {
		require.Equal(t, 5, tr.getMessageCount(), "client %d", i)
		for j, want := range []uint64{1, 2, 3, 4, 5} {
			var out clientpb.OutboundMessage
			require.NoError(t, JSONMarshaler{}.Unmarshal(tr.getMessage(j), &out))
			got := out.GetPublication().GetMessages()[0].GetPosition().GetOffset()
			assert.Equal(t, want, got, "client %d frame %d must keep enqueue order", i, j)
		}
	}
}

// --- O(1) batching threshold (S1M-17, design §3.4) ---

// TestHub_NumSubscribersForBatching pins the dynamic O(1) threshold count:
// without any wildcard subscription it equals the exact-map count (which
// equals the matching count — no pattern can cover the channel), with any
// wildcard subscription it switches to the matching count, and removing the
// wildcard switches it back.
func TestHub_NumSubscribersForBatching(t *testing.T) {
	h := newHub(0, 0)
	clients := make([]*Session, 3)
	for i := range clients {
		clients[i] = newTestClient(t, fmt.Sprintf("sess-th-%d", i), fmt.Sprintf("user-%d", i))
		_, err := h.AddSub("th.ch", Subscriber{Session: clients[i], Ephemeral: false})
		require.NoError(t, err)
	}

	// No wildcard anywhere: the O(1) path is legitimate and identical to the
	// real fan-out set.
	assert.Equal(t, 3, h.NumSubscribersForBatching("th.ch"))
	assert.Equal(t, h.NumSubscribers("th.ch"), h.NumSubscribersForBatching("th.ch"))
	assert.Equal(t, h.NumMatchingSubscribers("th.ch"), h.NumSubscribersForBatching("th.ch"))

	// A wildcard subscriber (covering th.ch, not exact) joins: the count must
	// switch to the matching path dynamically.
	wc := newTestClient(t, "sess-th-wc", "user-th-wc")
	_, err := h.AddSub("th.*", Subscriber{Session: wc, Ephemeral: false})
	require.NoError(t, err)
	assert.Equal(t, 4, h.NumSubscribersForBatching("th.ch"),
		"with a wildcard present the count must be the matching count")
	assert.Equal(t, h.NumMatchingSubscribers("th.ch"), h.NumSubscribersForBatching("th.ch"))
	assert.NotEqual(t, h.NumSubscribers("th.ch"), h.NumSubscribersForBatching("th.ch"))

	// The wildcard leaves: back to the O(1) path.
	_, found := h.RemoveSub("th.*", wc)
	require.True(t, found)
	assert.Equal(t, 3, h.NumSubscribersForBatching("th.ch"))
}

// TestWriterBackfill_EnvelopeShape sanity-checks that a backfilled frame is
// a plain publication envelope: the backfill fields live only in the
// queuedFrame, never on the wire (§3 key invariant: no frame carries
// backfill fields).
func TestWriterBackfill_EnvelopeShape(t *testing.T) {
	rt := newFakeRuntime()
	h := rt.hub
	tr := &mockTransport{}
	client := newTestClientOnRuntime(t, rt, "sess-shape", "user-shape", tr)
	_, _ = h.AddSub("shape.ch", Subscriber{Session: client, Ephemeral: false})

	require.NoError(t, h.BroadcastPublication("shape.ch", newTestPublication("shape.ch", 1)))
	waitForTransportMessages(t, 1, tr)

	var out clientpb.OutboundMessage
	require.NoError(t, JSONMarshaler{}.Unmarshal(tr.getMessage(0), &out))
	pub := out.GetPublication()
	require.NotNil(t, pub)
	require.Len(t, pub.GetMessages(), 1)
	msg := pub.GetMessages()[0]
	assert.Equal(t, uint64(1), msg.GetPosition().GetOffset())
	assert.Equal(t, "shape.ch-1", msg.GetId())
}
