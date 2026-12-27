package runtime

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
	"google.golang.org/protobuf/proto"

	"github.com/deeplooplabs/messageloop/internal/config"
)

// presenceBatchRecorder captures the presence batcher's two delivery paths
// and their order: batches (per flush) and singles (the bypass fan-outs).
type presenceBatchRecorder struct {
	mu        sync.Mutex
	singles   []string   // "one:<gen>:<exclude>" per bypass send, in order
	batches   [][]uint64 // occupancy gens per flushed batch, in flush order
	events    []string   // "batch:g,g,..." / "one:g" in interleaved order
	block     chan struct{}
	unblocked sync.Once
	// lastBatchEvents is the most recent flushed batch verbatim (PRR-09:
	// the update-batching assertions read actions and data off it).
	lastBatchEvents []presenceBatchEvent
}

func (r *presenceBatchRecorder) setBlock() {
	r.mu.Lock()
	r.block = make(chan struct{})
	r.mu.Unlock()
}

func (r *presenceBatchRecorder) unblock() {
	r.mu.Lock()
	block := r.block
	r.mu.Unlock()
	if block != nil {
		r.unblocked.Do(func() { close(block) })
	}
}

func (r *presenceBatchRecorder) recordBatch(ch string, events []presenceBatchEvent) {
	gens := make([]uint64, len(events))
	for i := range events {
		gens[i] = events[i].evt.GetGen()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.batches = append(r.batches, gens)
	r.events = append(r.events, fmt.Sprintf("batch:%v", gens))
	r.lastBatchEvents = append([]presenceBatchEvent(nil), events...)
}

func (r *presenceBatchRecorder) recordSingle(ch string, evt *clientpb.PresenceEvent, excludeSession string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.singles = append(r.singles, fmt.Sprintf("one:%d:%s", evt.GetGen(), excludeSession))
	r.events = append(r.events, fmt.Sprintf("one:%d", evt.GetGen()))
}

// snapshot returns the interleaved event list.
func (r *presenceBatchRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

func (r *presenceBatchRecorder) batchesSnapshot() [][]uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]uint64(nil), r.batches...)
}

// newPresenceBatcherHarness builds a presence batcher over a bare node with
// stubbed delivery/policy seams (the broadcast batcher harness shape). The
// node carries real metrics so the trigger-label assertions can read them.
func newPresenceBatcherHarness(t *testing.T, s config.PresenceBatchingSettings) (*presenceBatcher, *presenceBatchRecorder) {
	t.Helper()
	node := NewNode(nil)
	node.SetMetrics(NewMetrics(prometheus.NewRegistry()))
	b := newPresenceBatcher(node, s)
	rec := &presenceBatchRecorder{}
	b.recipients = func(ch string) []PresenceRecipient { return nil }
	b.policyFor = func(ch string) ChannelPolicy { return ChannelPolicy{} }
	b.deliver = func(ch string, events []presenceBatchEvent) {
		rec.mu.Lock()
		block := rec.block
		rec.mu.Unlock()
		if block != nil {
			<-block
		}
		rec.recordBatch(ch, events)
	}
	b.deliverOne = rec.recordSingle
	t.Cleanup(func() {
		rec.unblock()
		b.Close()
	})
	return b, rec
}

// pbevt builds a join event with the given generation for session sid.
func pbevt(gen uint64, sid string) *clientpb.PresenceEvent {
	return &clientpb.PresenceEvent{
		Channel: "chat.room1",
		Action:  PresenceActionJoin,
		Gen:     gen,
		Info:    &sharedv2.PresenceInfo{SessionId: sid},
	}
}

// deliverPbevt hands one event to the batcher with the session itself as the
// excluded subject (the onOccupancy shape).
func deliverPbevt(b *presenceBatcher, evt *clientpb.PresenceEvent) {
	b.Deliver(evt.GetChannel(), evt, evt.GetInfo().GetSessionId())
}

func waitForPresenceBatch(t *testing.T, rec *presenceBatchRecorder, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for len(rec.batchesSnapshot()) < want {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d presence batches (have %d)", want, len(rec.batchesSnapshot()))
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// triggerCount counts the histogram observations of one trigger label by
// gathering the vec into a throwaway registry.
func triggerCount(t *testing.T, b *presenceBatcher, trigger string) int {
	t.Helper()
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(b.node.metrics.PresenceBatchFlushSeconds))
	mfs, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		if mf.GetName() != "messageloop_presence_batch_flush_seconds" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "trigger" && lp.GetValue() == trigger {
					return int(m.GetHistogram().GetSampleCount())
				}
			}
		}
	}
	return 0
}

// TestPresenceBatcher_WindowFlush: a trickle below the caps flushes within
// max_delay of the first event, in arrival order, with the window trigger.
func TestPresenceBatcher_WindowFlush(t *testing.T) {
	b, rec := newPresenceBatcherHarness(t, config.PresenceBatchingSettings{
		MaxDelay: 20 * time.Millisecond, MaxEvents: 8, MaxBatchBytes: 64 * 1024, IdleReap: time.Second,
	})
	start := time.Now()
	deliverPbevt(b, pbevt(1, "s-1"))
	time.Sleep(5 * time.Millisecond)
	deliverPbevt(b, pbevt(2, "s-2"))
	waitForPresenceBatch(t, rec, 1, time.Second)
	assert.Less(t, time.Since(start), time.Second, "window flush must follow max_delay, not the idle reap")
	assert.Equal(t, []string{"batch:[1 2]"}, rec.snapshot(), "both events must ride one frame")
	assert.Equal(t, 1, triggerCount(t, b, presenceBatchTriggerWindow))
	assert.Equal(t, 0, triggerCount(t, b, presenceBatchTriggerSize))
	assert.Equal(t, 0, triggerCount(t, b, presenceBatchTriggerBytes))
}

// TestPresenceBatcher_SizeThresholdFlush: hitting max_events flushes
// immediately without waiting out the (long) window, with the size trigger.
func TestPresenceBatcher_SizeThresholdFlush(t *testing.T) {
	b, rec := newPresenceBatcherHarness(t, config.PresenceBatchingSettings{
		MaxDelay: 10 * time.Second, MaxEvents: 3, MaxBatchBytes: 64 * 1024, IdleReap: time.Second,
	})
	start := time.Now()
	for i := uint64(1); i <= 3; i++ {
		deliverPbevt(b, pbevt(i, fmt.Sprintf("s-%d", i)))
	}
	waitForPresenceBatch(t, rec, 1, time.Second)
	assert.Less(t, time.Since(start), time.Second, "threshold flush must not wait out the window")
	assert.Equal(t, []string{"batch:[1 2 3]"}, rec.snapshot())
	assert.Equal(t, 1, triggerCount(t, b, presenceBatchTriggerSize))
	assert.Equal(t, 0, triggerCount(t, b, presenceBatchTriggerWindow))
}

// TestPresenceBatcher_BytesThresholdFlush: the byte cap flushes with the
// bytes trigger. The budget is sized to the exact cumulative proto size of
// five identical-shape events, so the fifth append lands bytes exactly on
// the cap — the deterministic way to cross it under the blocking contract
// (an append that would overshoot blocks until the next flush instead).
func TestPresenceBatcher_BytesThresholdFlush(t *testing.T) {
	unit := proto.Size(pbevt(1, "s-1"))
	b, rec := newPresenceBatcherHarness(t, config.PresenceBatchingSettings{
		MaxDelay: 10 * time.Second, MaxEvents: 64, MaxBatchBytes: 5 * unit, IdleReap: time.Second,
	})
	for i := uint64(1); i <= 5; i++ {
		deliverPbevt(b, pbevt(i, fmt.Sprintf("s-%d", i)))
	}
	waitForPresenceBatch(t, rec, 1, time.Second)
	assert.Equal(t, []string{"batch:[1 2 3 4 5]"}, rec.snapshot())
	assert.Equal(t, 1, triggerCount(t, b, presenceBatchTriggerBytes))
	assert.Equal(t, 0, triggerCount(t, b, presenceBatchTriggerSize))
	assert.Equal(t, 0, triggerCount(t, b, presenceBatchTriggerWindow))
}

// TestPresenceBatcher_GenOrderInBatch pins the gen-order rule: events that
// raced the append lock (arrival order != gen order) still leave the buffer
// in generation order.
func TestPresenceBatcher_GenOrderInBatch(t *testing.T) {
	b, rec := newPresenceBatcherHarness(t, config.PresenceBatchingSettings{
		MaxDelay: 10 * time.Second, MaxEvents: 8, MaxBatchBytes: 64 * 1024, IdleReap: time.Second,
	})
	// Deliberately out of generation order.
	deliverPbevt(b, pbevt(3, "s-3"))
	deliverPbevt(b, pbevt(1, "s-1"))
	deliverPbevt(b, pbevt(2, "s-2"))
	b.Close()
	require.Len(t, rec.batchesSnapshot(), 1)
	assert.Equal(t, []uint64{1, 2, 3}, rec.batchesSnapshot()[0], "the batch must be gen-ordered regardless of arrival order")
}

// TestPresenceBatcher_UpdateBatchesWithJoinAndLeave pins the PRR-09 batcher
// face: an UPDATE occupancy event rides the same per-channel accumulator,
// the same flush window and the same gen-ordered frame as join/leave —
// batching only merges frames, so no action-specific handling exists.
func TestPresenceBatcher_UpdateBatchesWithJoinAndLeave(t *testing.T) {
	b, rec := newPresenceBatcherHarness(t, config.PresenceBatchingSettings{
		MaxDelay: 20 * time.Millisecond, MaxEvents: 8, MaxBatchBytes: 64 * 1024, IdleReap: time.Second,
	})
	deliverPbevt(b, pbevt(1, "s-1"))
	deliverPbevt(b, &clientpb.PresenceEvent{
		Channel: "chat.room1",
		Action:  PresenceActionUpdate,
		Gen:     2,
		Info:    &sharedv2.PresenceInfo{SessionId: "s-1", Data: map[string]string{"status": "typing"}},
	})
	deliverPbevt(b, &clientpb.PresenceEvent{
		Channel: "chat.room1",
		Action:  PresenceActionLeave,
		Gen:     3,
		Info:    &sharedv2.PresenceInfo{SessionId: "s-1"},
	})
	waitForPresenceBatch(t, rec, 1, time.Second)
	batches := rec.batchesSnapshot()
	require.Len(t, batches, 1, "all three actions ride one window")
	assert.Equal(t, []uint64{1, 2, 3}, batches[0], "the mixed batch is gen-ordered")

	// The buffered events keep their actions and the update's data.
	rec.mu.Lock()
	var actions []clientpb.PresenceAction
	var data map[string]string
	for _, e := range rec.lastBatchEvents {
		actions = append(actions, e.evt.GetAction())
		if e.evt.GetAction() == PresenceActionUpdate {
			data = e.evt.GetInfo().GetData()
		}
	}
	rec.mu.Unlock()
	assert.Equal(t, []clientpb.PresenceAction{PresenceActionJoin, PresenceActionUpdate, PresenceActionLeave}, actions)
	assert.Equal(t, map[string]string{"status": "typing"}, data, "the UPDATE event keeps its data through the batch")
}

// TestPresenceBatcher_BackpressureBlocks pins the memory contract: when the
// buffer is at both caps and the flusher is parked in a blocked delivery,
// the next append blocks the occupancy consumer instead of growing the
// buffer. Nothing is dropped; gen order is preserved across the window.
func TestPresenceBatcher_BackpressureBlocks(t *testing.T) {
	b, rec := newPresenceBatcherHarness(t, config.PresenceBatchingSettings{
		MaxDelay: 20 * time.Millisecond, MaxEvents: 2, MaxBatchBytes: 64 * 1024, IdleReap: time.Second,
	})
	rec.setBlock()

	// e1+e2 fill the first buffer; the flusher swaps and parks in the blocked
	// delivery. e3+e4 fill the second; e5 must block.
	for i := uint64(1); i <= 4; i++ {
		deliverPbevt(b, pbevt(i, fmt.Sprintf("s-%d", i)))
	}
	appended := make(chan struct{}, 1)
	go func() {
		deliverPbevt(b, pbevt(5, "s-5"))
		appended <- struct{}{}
	}()

	select {
	case <-appended:
		t.Fatal("append must block while the buffer is full and the flusher is parked")
	case <-time.After(150 * time.Millisecond):
		// expected: the occupancy consumer is parked in cond.Wait
	}

	rec.unblock()
	select {
	case <-appended:
	case <-time.After(2 * time.Second):
		t.Fatal("append must resume after the drain")
	}
	waitForPresenceBatch(t, rec, 3, 2*time.Second)
	assert.Equal(t, [][]uint64{{1, 2}, {3, 4}, {5}}, rec.batchesSnapshot(),
		"gen order must be preserved across the backpressure window (nothing dropped)")
}

// TestPresenceBatcher_OversizeBypassPreservesOrder pins the oversize rule: an
// event larger than the byte budget cannot enter the buffer (it would block
// forever against the cap); it waits for the buffered batch's fan-out to
// RETURN before going out unbatched.
func TestPresenceBatcher_OversizeBypassPreservesOrder(t *testing.T) {
	b, rec := newPresenceBatcherHarness(t, config.PresenceBatchingSettings{
		MaxDelay: 10 * time.Second, MaxEvents: 64, MaxBatchBytes: 64, IdleReap: time.Second,
	})
	// e1 fits the budget and buffers (window is long, threshold far).
	deliverPbevt(b, pbevt(1, "s-1"))
	// e2 exceeds the per-event budget: drain then immediate.
	deliverPbevt(b, pbevt(2, "session-id-way-over-the-sixty-four-byte-budget-of-this-harness"))
	assert.Equal(t, []string{"batch:[1]", "one:2"}, rec.snapshot(),
		"the buffered batch must complete its fan-out before the oversize event goes out")
}

// TestPresenceBatcher_IdleReap: after the window drains a channel and the
// idle TTL elapses with no traffic, the accumulator is unregistered; the
// next event builds a fresh one.
func TestPresenceBatcher_IdleReap(t *testing.T) {
	b, rec := newPresenceBatcherHarness(t, config.PresenceBatchingSettings{
		MaxDelay: 10 * time.Millisecond, MaxEvents: 8, MaxBatchBytes: 64 * 1024, IdleReap: 60 * time.Millisecond,
	})
	deliverPbevt(b, pbevt(1, "s-1"))
	waitForPresenceBatch(t, rec, 1, time.Second)

	deadline := time.Now().Add(2 * time.Second)
	for b.lookup("chat.room1") != nil {
		if time.Now().After(deadline) {
			t.Fatal("accumulator must be reaped after the idle TTL")
		}
		time.Sleep(5 * time.Millisecond)
	}
	deliverPbevt(b, pbevt(2, "s-2"))
	waitForPresenceBatch(t, rec, 2, time.Second)
	assert.Equal(t, [][]uint64{{1}, {2}}, rec.batchesSnapshot(), "the reaped channel must batch again from scratch")
}

// TestPresenceBatcher_CloseFlushesPending: the final flush on Close drains
// whatever the window still held (shutdown trigger), and Close is idempotent.
func TestPresenceBatcher_CloseFlushesPending(t *testing.T) {
	b, rec := newPresenceBatcherHarness(t, config.PresenceBatchingSettings{
		MaxDelay: 10 * time.Second, MaxEvents: 8, MaxBatchBytes: 64 * 1024, IdleReap: time.Second,
	})
	deliverPbevt(b, pbevt(1, "s-1"))
	deliverPbevt(b, pbevt(2, "s-2"))
	abandoned := b.Close()
	assert.Zero(t, abandoned)
	assert.Equal(t, [][]uint64{{1, 2}}, rec.batchesSnapshot(), "Close must flush the pending window")
	assert.Positive(t, triggerCount(t, b, presenceBatchTriggerShutdown))
	assert.NotPanics(t, func() { b.Close() }, "Close must be idempotent")
}

// TestPresenceBatcher_ClosedFallsThroughToPerEvent: after Close drained and
// closed a channel's accumulator, Deliver degrades to the per-event path
// instead of dropping or blocking.
func TestPresenceBatcher_ClosedFallsThroughToPerEvent(t *testing.T) {
	b, rec := newPresenceBatcherHarness(t, config.PresenceBatchingSettings{
		MaxDelay: 10 * time.Second, MaxEvents: 8, MaxBatchBytes: 64 * 1024, IdleReap: time.Second,
	})
	// Establish the accumulator, then Close: its flusher exits and marks it
	// closed deterministically.
	deliverPbevt(b, pbevt(1, "s-1"))
	b.Close()
	deliverPbevt(b, pbevt(2, "s-2"))
	assert.Equal(t, [][]uint64{{1}}, rec.batchesSnapshot(), "Close must flush the pending window")
	assert.Equal(t, []string{"one:2"}, rec.snapshot()[1:], "Deliver after Close must take the per-event path")
}

// TestPresenceBatcher_CloseIsBarrier: after Close, an event for a channel
// that never had an accumulator must go straight out instead of resurrecting
// one (the WaitGroup Add-against-Wait hazard).
func TestPresenceBatcher_CloseIsBarrier(t *testing.T) {
	b, rec := newPresenceBatcherHarness(t, config.PresenceBatchingSettings{
		MaxDelay: 10 * time.Second, MaxEvents: 8, MaxBatchBytes: 64 * 1024, IdleReap: time.Second,
	})
	b.Close()

	deliverPbevt(b, pbevt(1, "s-1"))
	assert.Nil(t, b.lookup("chat.room1"), "no accumulator may be created after Close")
	assert.Empty(t, rec.batchesSnapshot(), "nothing may be buffered after Close")
	assert.Equal(t, []string{"one:1"}, rec.snapshot(), "the event must go out per-event")
}

// TestPresenceBatcher_PolicyOverride pins the per-pattern switch: a
// presence_batching=false policy keeps the channel unbatched even with the
// global block present; true batches; nil inherits the global switch.
func TestPresenceBatcher_PolicyOverride(t *testing.T) {
	off := false
	on := true
	b, rec := newPresenceBatcherHarness(t, config.PresenceBatchingSettings{
		MaxDelay: 15 * time.Millisecond, MaxEvents: 8, MaxBatchBytes: 64 * 1024, IdleReap: time.Second,
	})
	b.policyFor = func(ch string) ChannelPolicy { return ChannelPolicy{PresenceBatching: &off} }
	deliverPbevt(b, pbevt(1, "s-1"))
	assert.Equal(t, []string{"one:1"}, rec.snapshot(), "policy off must force the per-event path")

	b.policyFor = func(ch string) ChannelPolicy { return ChannelPolicy{PresenceBatching: &on} }
	deliverPbevt(b, pbevt(2, "s-2"))
	waitForPresenceBatch(t, rec, 1, time.Second)
	assert.Equal(t, []string{"batch:[2]"}, rec.snapshot()[1:], "policy on must batch")

	b.policyFor = func(ch string) ChannelPolicy { return ChannelPolicy{} }
	deliverPbevt(b, pbevt(3, "s-3"))
	waitForPresenceBatch(t, rec, 2, time.Second)
	assert.Equal(t, []string{"batch:[3]"}, rec.snapshot()[2:], "nil policy inherits the global switch")
}

// TestPresenceBatcher_MetricsCounting pins the two presence metrics:
// presence_batch_events_total counts every buffered event exactly once
// (bypass events count nothing), and the flush histogram carries the
// documented trigger labels — size (max_events cap), shutdown (Close final
// flush), and window (max_delay expiry) on a second instance.
func TestPresenceBatcher_MetricsCounting(t *testing.T) {
	b, rec := newPresenceBatcherHarness(t, config.PresenceBatchingSettings{
		MaxDelay: 10 * time.Second, MaxEvents: 2, MaxBatchBytes: 64 * 1024, IdleReap: time.Second,
	})
	// e1+e2 cross the event cap → size flush.
	deliverPbevt(b, pbevt(1, "s-1"))
	deliverPbevt(b, pbevt(2, "s-2"))
	waitForPresenceBatch(t, rec, 1, time.Second)
	// e3 stays buffered (long window) → Close flushes it with shutdown.
	deliverPbevt(b, pbevt(3, "s-3"))
	b.Close()

	m := b.node.metrics
	assert.Equal(t, float64(3), testutil.ToFloat64(m.PresenceBatchEventsTotal),
		"every buffered event counts once")
	assert.Positive(t, triggerCount(t, b, presenceBatchTriggerSize))
	assert.Positive(t, triggerCount(t, b, presenceBatchTriggerShutdown))
	assert.Equal(t, 0, triggerCount(t, b, presenceBatchTriggerWindow))

	// The window trigger on a second instance (fresh registry per node).
	b2, rec2 := newPresenceBatcherHarness(t, config.PresenceBatchingSettings{
		MaxDelay: 15 * time.Millisecond, MaxEvents: 64, MaxBatchBytes: 64 * 1024, IdleReap: time.Second,
	})
	deliverPbevt(b2, pbevt(1, "s-1"))
	waitForPresenceBatch(t, rec2, 1, time.Second)
	assert.Positive(t, triggerCount(t, b2, presenceBatchTriggerWindow))
}

// TestPresenceBatching_DefaultOff pins the S1M-22 switch (design §3.4:354,
// the mirror image of server.broadcast): a nil block — and an empty server
// block — keep the batcher nil so every presence event fans out per-event;
// a non-nil block constructs it.
func TestPresenceBatching_DefaultOff(t *testing.T) {
	assert.Nil(t, NewNode(nil).presenceBatcher)
	assert.Nil(t, NewNode(&config.Server{}).presenceBatcher)
	assert.NotNil(t, NewNode(&config.Server{PresenceBatching: &config.PresenceBatchingConfig{}}).presenceBatcher)
}

// TestPresenceBatching_EndToEndBatchesJoins pins the production wiring:
// server.presence_batching constructs the batcher, occupancy events ride the
// memory broker's LiveBus into the accumulator, and the flush delivers ONE
// presence_batch frame per window. The subject of an event never receives
// it (self-filter); non-subject recipients of the same encoding share
// identical frame bytes; a subject receives an individually rebuilt frame
// without its own event; ephemeral subscriptions receive nothing.
func TestPresenceBatching_EndToEndBatchesJoins(t *testing.T) {
	ctx := context.Background()
	node := NewNode(&config.Server{PresenceBatching: &config.PresenceBatchingConfig{
		MaxDelay: "400ms",
	}})
	require.NotNil(t, node.presenceBatcher)
	require.NoError(t, node.Run(ctx))
	t.Cleanup(func() { node.Shutdown() })

	const ch = "batch.chat.1"
	// Observer A (exact) and wildcard W: neither is ever an event subject of
	// B/C's joins, so both receive the full batch and share its bytes.
	_, transportA := connectAndSubscribe(t, node, "client-a", &clientpb.Subscription{Channel: ch})
	_, transportW := connectAndSubscribe(t, node, "client-w", &clientpb.Subscription{Channel: "batch.**"})
	// An ephemeral subscription is covered but must never receive events.
	_, transportE := connectAndSubscribe(t, node, "client-eph", &clientpb.Subscription{Channel: ch, Ephemeral: true})
	// Let A's own join flush through its own window.
	time.Sleep(500 * time.Millisecond)
	transportA.resetMessages()
	transportW.resetMessages()
	transportE.resetMessages()

	clientB, transportB := connectAndSubscribe(t, node, "client-b", &clientpb.Subscription{Channel: ch})
	clientC, transportC := connectAndSubscribe(t, node, "client-c", &clientpb.Subscription{Channel: ch})

	// The window flushes after max_delay: A must receive ONE batch frame
	// carrying both joins in gen order (B's join emitted before C's).
	deadline := time.Now().Add(2 * time.Second)
	for len(presenceBatchFramesOf(t, transportA)) < 1 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for a presence batch frame (have %d batch frames)",
				len(presenceBatchFramesOf(t, transportA)))
		}
		time.Sleep(5 * time.Millisecond)
	}

	batchFrames := presenceBatchFramesOf(t, transportA)
	require.Len(t, batchFrames, 1, "B+C's joins must merge into exactly one batch frame for A")
	events := batchFrames[0].GetEvents()
	require.Len(t, events, 2)
	assert.Equal(t, clientB.SessionID(), events[0].GetInfo().GetSessionId())
	assert.Equal(t, clientC.SessionID(), events[1].GetInfo().GetSessionId(), "the batch must be gen-ordered")
	assert.Less(t, events[0].GetGen(), events[1].GetGen())
	assert.Equal(t, PresenceActionJoin, events[0].GetAction())
	assert.Zero(t, presenceEventFramesOf(t, transportA), "batched channels must not also emit per-event frames")

	// Shared serialization: the two same-encoding full-batch recipients
	// received byte-identical frames.
	wBatches := presenceBatchFramesOf(t, transportW)
	require.Len(t, wBatches, 1, "the wildcard observer must receive the same batch")
	rawA := presenceBatchRawFrames(t, transportA)
	rawW := presenceBatchRawFrames(t, transportW)
	require.Len(t, rawA, 1)
	require.Len(t, rawW, 1)
	assert.Equal(t, rawA[0], rawW[0], "same-encoding full-batch recipients must share the marshaled frame bytes")

	// Self-filter: B is a subject of join(B) — its frame is rebuilt without
	// its own event and carries only join(C).
	bBatches := presenceBatchFramesOf(t, transportB)
	require.Len(t, bBatches, 1, "B must receive the rebuilt batch")
	bEvents := bBatches[0].GetEvents()
	require.Len(t, bEvents, 1)
	assert.Equal(t, clientC.SessionID(), bEvents[0].GetInfo().GetSessionId(),
		"B's rebuilt batch must not contain B's own join")

	// Symmetrically for C: the rebuilt batch carries join(B) only.
	cBatches := presenceBatchFramesOf(t, transportC)
	require.Len(t, cBatches, 1)
	cEvents := cBatches[0].GetEvents()
	require.Len(t, cEvents, 1)
	assert.Equal(t, clientB.SessionID(), cEvents[0].GetInfo().GetSessionId(),
		"C's rebuilt batch must not contain C's own join")

	// The ephemeral subscription never receives anything.
	assert.Empty(t, presenceBatchFramesOf(t, transportE), "ephemeral recipients never receive presence frames")
	assert.Zero(t, presenceEventFramesOf(t, transportE), "ephemeral recipients never receive presence events")
}

// TestPresenceBatching_GapNoticeNotBatched pins the §2 rule: gap notices are
// rare signal frames and keep their per-event path while the presence
// batcher is on — they never ride a presence_batch frame.
func TestPresenceBatching_GapNoticeNotBatched(t *testing.T) {
	ctx := context.Background()
	node := NewNode(&config.Server{PresenceBatching: &config.PresenceBatchingConfig{MaxDelay: "400ms"}})
	require.NoError(t, node.Run(ctx))
	t.Cleanup(func() { node.Shutdown() })

	const ch = "gapbatch.room.1"
	_, transportA := connectAndSubscribe(t, node, "client-a", &clientpb.Subscription{Channel: ch})
	transportA.resetMessages()

	node.onGap(CatchUpGap{Channel: ch, Reason: HistoryGapMiddle, LastGoodSeq: 2, LastGoodOffset: 12345})

	notices := waitForGapNotices(t, transportA, 1)
	require.Len(t, notices, 1, "the notice must arrive as its own GapNotice envelope")
	require.Equal(t, ch, notices[0].GetChannel())
	assert.Empty(t, presenceBatchFramesOf(t, transportA), "a gap notice must never ride a presence batch")
}

// TestPresenceBatching_PresenceFalseZeroBatching: a channel whose policy
// disables presence never emits join/leave, so nothing reaches the batcher
// and no frames are produced at all (治理形态一).
func TestPresenceBatching_PresenceFalseZeroBatching(t *testing.T) {
	ctx := context.Background()
	node := NewNode(&config.Server{
		PresenceBatching: &config.PresenceBatchingConfig{MaxDelay: "50ms"},
		Authorizer: config.AuthorizerConfig{
			Rules: []config.AuthorizerRule{{
				Pattern:           "nopres.**",
				ChannelPolicySpec: config.ChannelPolicySpec{Presence: policyBoolPtr(false)},
			}},
		},
	})
	require.NoError(t, node.Run(ctx))
	t.Cleanup(func() { node.Shutdown() })

	const ch = "nopres.batched"
	observer := newPresenceEventObserver(t, node, ch)
	client, _ := connectAndSubscribe(t, node, "client-nopres", &clientpb.Subscription{Channel: ch})
	require.NotNil(t, client)

	time.Sleep(150 * time.Millisecond) // several flush windows
	assert.Zero(t, observer.eventCount(), "presence=false: no event may be emitted")
	assert.Empty(t, presenceBatchFramesOf(t, observer.transport), "presence=false: nothing may be batched")
}

// TestPresenceBatching_PolicyOverrideEndToEnd pins the per-pattern override
// through the authorizer table: with the global block present, a rule with
// presence_batching=false keeps that channel's events in per-event frames
// while an unoverridden channel batches.
func TestPresenceBatching_PolicyOverrideEndToEnd(t *testing.T) {
	off := false
	ctx := context.Background()
	node := NewNode(&config.Server{
		PresenceBatching: &config.PresenceBatchingConfig{MaxDelay: "400ms"},
		Authorizer: config.AuthorizerConfig{
			Rules: []config.AuthorizerRule{{
				Pattern:           "manual.**",
				ChannelPolicySpec: config.ChannelPolicySpec{PresenceBatching: &off},
			}},
		},
	})
	require.NoError(t, node.Run(ctx))
	t.Cleanup(func() { node.Shutdown() })

	// Observer covers both channels.
	_, transportObs := connectAndSubscribe(t, node, "client-obs",
		&clientpb.Subscription{Channel: "manual.ch"}, &clientpb.Subscription{Channel: "batch.ch"})
	// Let the observer's own joins flush through their window.
	time.Sleep(500 * time.Millisecond)
	transportObs.resetMessages()

	// One joiner per channel, back to back (both inside the 400ms window).
	connectAndSubscribe(t, node, "client-manual", &clientpb.Subscription{Channel: "manual.ch"})
	connectAndSubscribe(t, node, "client-batched", &clientpb.Subscription{Channel: "batch.ch"})

	deadline := time.Now().Add(2 * time.Second)
	for len(presenceBatchFramesOf(t, transportObs)) < 1 {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for the batched channel's batch frame")
		}
		time.Sleep(5 * time.Millisecond)
	}

	manualBatches := presenceBatchesForChannel(t, transportObs, "manual.ch")
	batchedBatches := presenceBatchesForChannel(t, transportObs, "batch.ch")
	assert.Empty(t, manualBatches, "the presence_batching=false pattern must never produce batch frames")
	require.Len(t, batchedBatches, 1)
	require.Len(t, batchedBatches[0].GetEvents(), 1)
	assert.Equal(t, "batch.ch", batchedBatches[0].GetEvents()[0].GetChannel())

	// The manual channel's join arrived as a per-event presence_event frame.
	manualEvents := presenceEventsOnChannel(t, transportObs, "manual.ch")
	require.Len(t, manualEvents, 1, "the unbatched channel must keep the per-event frame shape")
}

// --- decode helpers ---

// presenceBatchFramesOf decodes every presence_batch envelope captured by
// the transport.
func presenceBatchFramesOf(t *testing.T, transport *capturingTransport) []*clientpb.PresenceBatch {
	t.Helper()
	var frames []*clientpb.PresenceBatch
	for i := 0; i < transport.getMessageCount(); i++ {
		var out clientpb.OutboundMessage
		require.NoError(t, JSONMarshaler{}.Unmarshal(transport.getMessage(i), &out))
		if batch := out.GetPresenceBatch(); batch != nil {
			frames = append(frames, batch)
		}
	}
	return frames
}

// presenceBatchRawFrames returns the raw wire bytes of every presence_batch
// frame (for the shared-serialization byte-equality assertion).
func presenceBatchRawFrames(t *testing.T, transport *capturingTransport) [][]byte {
	t.Helper()
	var frames [][]byte
	for i := 0; i < transport.getMessageCount(); i++ {
		var out clientpb.OutboundMessage
		require.NoError(t, JSONMarshaler{}.Unmarshal(transport.getMessage(i), &out))
		if out.GetPresenceBatch() != nil {
			frames = append(frames, transport.getMessage(i))
		}
	}
	return frames
}

// presenceEventFramesOf counts the per-event presence_event frames.
func presenceEventFramesOf(t *testing.T, transport *capturingTransport) int {
	t.Helper()
	count := 0
	for i := 0; i < transport.getMessageCount(); i++ {
		var out clientpb.OutboundMessage
		require.NoError(t, JSONMarshaler{}.Unmarshal(transport.getMessage(i), &out))
		if out.GetPresenceEvent() != nil {
			count++
		}
	}
	return count
}

// presenceBatchesForChannel filters batch frames whose events belong to ch.
func presenceBatchesForChannel(t *testing.T, transport *capturingTransport, ch string) []*clientpb.PresenceBatch {
	t.Helper()
	var frames []*clientpb.PresenceBatch
	for _, batch := range presenceBatchFramesOf(t, transport) {
		for _, evt := range batch.GetEvents() {
			if evt.GetChannel() == ch {
				frames = append(frames, batch)
				break
			}
		}
	}
	return frames
}

// presenceEventsOnChannel returns the per-event presence frames for ch.
func presenceEventsOnChannel(t *testing.T, transport *capturingTransport, ch string) []*clientpb.PresenceEvent {
	t.Helper()
	var events []*clientpb.PresenceEvent
	for _, evt := range presenceEventsOf(t, transport) {
		if evt.GetChannel() == ch {
			events = append(events, evt)
		}
	}
	return events
}
