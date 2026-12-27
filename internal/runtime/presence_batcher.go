package runtime

// Presence batching (S1M-22, docs/design/2026-12-26-million-connection-cluster.md
// §3.4:354): the presenceBatcher sits between the LiveBus occupancy handler
// (deliverPresenceEvent) and the session plane's non-blocking fan-out and
// merges one channel's join/leave events into one presence_batch frame per
// flush window, pressing every subscriber's presence frame rate from the
// event rate down to the window's reciprocal (100 ms default → ≤10 frames/s).
//
// The mechanism mirrors the broadcast batcher's memory-safety contract
// (broadcast_batcher.go): every buffer is bounded (max_events /
// max_batch_bytes), and "full" means "block the producer" — never drop,
// never buffer without limit. The occupancy handler blocks on the cond wait
// and the block propagates back along the broker's existing chain (the
// publisher's goroutine on the memory broker, the pub/sub consumer loop on
// Redis) instead of inventing a new buffering policy; transient events have
// no catch-up, so a lost event recovers through the next event or a
// presence snapshot — the same occupancy-loss semantics as the pre-batching
// fan-out. Presence event semantics are unchanged: generations, snapshot
// self-healing and the session-level lastApplied dedupe all keep working —
// batching only merges frames.

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/log"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	"google.golang.org/protobuf/proto"
)

// Presence batch flush triggers, used as the histogram label: "window" is
// the max_delay timer expiring with events buffered, "size"/"bytes" are the
// two caps flushing early, "shutdown" is the final flush on Close.
const (
	presenceBatchTriggerWindow   = "window"
	presenceBatchTriggerSize     = "size"
	presenceBatchTriggerBytes    = "bytes"
	presenceBatchTriggerShutdown = "shutdown"
	// presenceBatchCloseWaitTimeout mirrors the broadcast batcher's bounded
	// Close wait: a final flush still fighting a slow fan-out is abandoned,
	// and its events are recovered by clients through the next event or a
	// snapshot after the restart.
	presenceBatchCloseWaitTimeout = 2 * time.Second
)

// presenceBatchEvent is one buffered event: the client-v2 PresenceEvent with
// its occupancy generation already applied, the event's proto wire size
// (the byte-cap currency), and the excludeSession — the event subject, which
// the per-recipient filter keeps out of the subject's own batch.
type presenceBatchEvent struct {
	evt            *clientpb.PresenceEvent
	size           int
	excludeSession string
}

// presenceBatcher dispatches occupancy events either into the per-channel
// accumulator or, for the rare bypass cases (oversize event, policy
// override, closing batcher), straight to the per-event fan-out.
type presenceBatcher struct {
	settings config.PresenceBatchingSettings
	node     *Node

	// Indirection seams for tests; the production constructor wires them to
	// the node's hub, authorizer and fan-out. deliver is the batched flush
	// delivery; deliverOne is the per-event fan-out the bypass cases use
	// (the pre-S1M-22 presence_event envelope shape).
	recipients func(ch string) []PresenceRecipient
	policyFor  func(ch string) ChannelPolicy
	deliver    func(ch string, events []presenceBatchEvent)
	deliverOne func(ch string, evt *clientpb.PresenceEvent, excludeSession string)

	mu   sync.Mutex
	accs map[string]*presenceAccumulator
	done chan struct{}
	wg   sync.WaitGroup
	// closeOnce keeps Close idempotent: a double Shutdown (or a test cleanup
	// after an explicit Close) must not panic on the done channel.
	closeOnce sync.Once
	// closed turns Close into a barrier: once set, Deliver stops buffering
	// (it goes straight to the per-event fan-out) and accumulatorFor refuses
	// to create new accumulators. Without it an occupancy event arriving
	// between Close and the broker's own shutdown would add a fresh
	// accumulator — and its wg.Add would race the wg.Wait inside Close,
	// which sync.WaitGroup forbids (it panics once a Wait has returned).
	closed atomic.Bool
}

// newPresenceBatcher builds the presence batcher for a node. The node must
// have its hub set (NewNode does before any occupancy event can arrive).
func newPresenceBatcher(node *Node, settings config.PresenceBatchingSettings) *presenceBatcher {
	b := &presenceBatcher{
		settings: settings,
		node:     node,
		accs:     make(map[string]*presenceAccumulator),
		done:     make(chan struct{}),
	}
	b.recipients = node.hub.PresenceRecipients
	b.policyFor = node.ChannelPolicy
	b.deliver = b.deliverBatch
	b.deliverOne = b.deliverSingleEvent
	return b
}

// Deliver is the occupancy-handler entry point (called from
// deliverPresenceEvent before any per-event envelope is built). It blocks
// while the channel's accumulator is at either cap — that block is the
// backpressure contract, not a defect.
func (b *presenceBatcher) Deliver(ch string, evt *clientpb.PresenceEvent, excludeSession string) {
	if evt == nil {
		return
	}
	event := presenceBatchEvent{
		evt:            evt,
		size:           proto.Size(evt),
		excludeSession: excludeSession,
	}
	// Once the batcher is closing, buffering is off: the accumulators are
	// being drained and no new ones may be created. The per-event fan-out
	// keeps the event (nothing is dropped); an event that crosses the
	// shutdown boundary can reach the wire ahead of a batch still being
	// fanned out, but the process is exiting and clients recover through
	// the next event or a snapshot.
	if b.closed.Load() {
		b.deliverSingle(ch, event)
		return
	}
	// A single event larger than the budget cannot enter the buffer (it
	// would block forever against the byte cap). Drain and serialize against
	// the channel batch like every other immediate send, then send it
	// unbatched.
	if event.size > b.settings.MaxBatchBytes {
		b.immediateOrdered(ch, event)
		return
	}
	// The channel policy override wins over the global block (nil inherits
	// it); a false keeps the channel's presence events unbatched.
	if !b.enabledFor(ch) {
		b.immediateOrdered(ch, event)
		return
	}
	acc := b.accumulatorFor(ch)
	if acc == nil {
		// Close won the race between the closed check above and the lookup.
		b.deliverSingle(ch, event)
		return
	}
	acc.append(event)
}

// enabledFor resolves the channel policy override; the batcher only exists
// when server.presence_batching is configured, so no override means enabled.
func (b *presenceBatcher) enabledFor(ch string) bool {
	if pol := b.policyFor(ch); pol.PresenceBatching != nil {
		return *pol.PresenceBatching
	}
	return true
}

// lookup returns the channel's accumulator without creating one.
func (b *presenceBatcher) lookup(ch string) *presenceAccumulator {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.accs[ch]
}

// accumulatorFor returns the channel's accumulator, creating its flusher
// goroutine on first use. Idle accumulators reap themselves after
// settings.IdleReap without events.
// It returns nil once the batcher is closed: the caller must then take the
// per-event path rather than buffer into an accumulator nobody will drain.
func (b *presenceBatcher) accumulatorFor(ch string) *presenceAccumulator {
	b.mu.Lock()
	defer b.mu.Unlock()
	if acc, ok := b.accs[ch]; ok {
		return acc
	}
	// Re-check under b.mu. Close flips closed before it snapshots and waits,
	// so either this Add happens-before that Wait (the mutex orders them) or
	// closed is visible here and we refuse to create the accumulator.
	if b.closed.Load() {
		return nil
	}
	acc := newPresenceAccumulator(b, ch)
	b.accs[ch] = acc
	b.wg.Add(1)
	go acc.run()
	return acc
}

// removeAccumulator drops a reaped accumulator; the identity check keeps a
// concurrently recreated entry intact.
func (b *presenceBatcher) removeAccumulator(ch string, acc *presenceAccumulator) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.accs[ch] == acc {
		delete(b.accs, ch)
	}
}

// Close stops the batcher and flushes every accumulator one last time. It
// is a barrier, not just a signal: see closed for why the flag is flipped
// before the flushers are stopped.
//
// The wait is bounded: a final flush still fighting a slow fan-out is
// abandoned, and whatever it carried is recovered by clients through the
// next event or a presence snapshot after the restart — the same semantics
// as today's process exit. The post-wait sweep drains an append that slipped
// past its flusher's shutdown branch; it never fans out over an in-flight
// one (see flushAbandoned).
//
// The return value counts channels whose buffered events were abandoned for
// that reason, so the caller can log them instead of losing the fact
// silently.
func (b *presenceBatcher) Close() int {
	// Flip the flag first: accumulatorFor re-checks it under b.mu, so no
	// wg.Add can land after the wg.Wait below.
	b.closed.Store(true)
	b.closeOnce.Do(func() { close(b.done) })

	// Barrier: the mutex is what makes closed-before-Wait airtight. Any
	// accumulatorFor that already read the old flag finishes its wg.Add
	// before this critical section ends, and every later one observes closed
	// and returns nil — so no Add can overlap the Wait below, which
	// sync.WaitGroup forbids. Snapshotting here is enough: a closed batcher
	// creates no accumulators, so the set can only shrink from now on.
	b.mu.Lock()
	accs := make([]*presenceAccumulator, 0, len(b.accs))
	for _, acc := range b.accs {
		accs = append(accs, acc)
	}
	b.mu.Unlock()

	finished := make(chan struct{})
	go func() {
		b.wg.Wait()
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(presenceBatchCloseWaitTimeout):
	}
	abandoned := 0
	for _, acc := range accs {
		if acc.flushAbandoned() {
			abandoned++
		}
	}
	return abandoned
}

// --- flush delivery ---

// deliverBatch fans one flushed batch out to the channel's recipients. The
// recipient snapshot is taken here (not at append time), so subscribers that
// joined during the window receive the batch too and departed ones drop out.
//
// Per-recipient self-filtering (design §3.4:354): the subject of an event
// never receives it — the same excludeSession semantics the per-event
// fan-out applies, unified into the batch frame. Recipients whose batch is
// the whole buffer (no self-events) share ONE envelope built once; the
// minority whose own events must be removed get an individually rebuilt
// frame. Same-encoding full-batch recipients therefore marshal identical
// frame bytes (SendAsync marshals the shared envelope with each session's
// current marshaler, exactly like the per-event fan-out).
//
// Delivery uses the session plane's non-blocking entry (S1M-17): each frame
// is enqueued onto the recipient's send queue without waiting for a write
// confirmation. Enqueue failures are warned and counted
// (PresenceFailures/DeliveryFailures), never fatal. Delivery counts no
// MessagesDelivered, like every presence path.
func (b *presenceBatcher) deliverBatch(ch string, events []presenceBatchEvent) {
	if len(events) == 0 {
		return
	}
	n := b.node
	recipients := b.recipients(ch)
	if len(recipients) == 0 {
		return
	}

	// One pass over the buffered events builds the subject set (who must be
	// filtered out of their own batch) and the full-batch envelope shared by
	// everyone else.
	subjects := make(map[string]struct{}, len(events))
	for i := range events {
		if events[i].excludeSession != "" {
			subjects[events[i].excludeSession] = struct{}{}
		}
	}
	fullOut := presenceBatchEnvelope(events)

	fullRecs := make([]PresenceRecipient, 0, len(recipients))
	subjectRecs := make([]PresenceRecipient, 0)
	for _, r := range recipients {
		if r.Ephemeral {
			continue
		}
		if _, isSubject := subjects[r.Client.SessionID()]; isSubject {
			subjectRecs = append(subjectRecs, r)
		} else {
			fullRecs = append(fullRecs, r)
		}
	}

	// The shared fan-out entry (S1M-17): one loop over the full-batch
	// recipients. excludeSession is empty because the subject filtering
	// already happened in the split above.
	if len(fullRecs) > 0 {
		n.fanOutToRecipients(ch, fullRecs, fullOut, "")
	}

	// The minority: individually rebuilt batches with their own events
	// removed.
	ctx := context.Background()
	for _, r := range subjectRecs {
		subset := make([]presenceBatchEvent, 0, len(events))
		for i := range events {
			if events[i].excludeSession != r.Client.SessionID() {
				subset = append(subset, events[i])
			}
		}
		if len(subset) == 0 {
			continue
		}
		if err := r.Client.SendAsync(ctx, presenceBatchEnvelope(subset)); err != nil {
			log.WarnContext(ctx, "failed to send presence event", err, "channel", ch, "session", r.Client.SessionID())
			if n.metrics != nil {
				n.metrics.PresenceFailures.WithLabelValues("deliver").Inc()
				n.metrics.DeliveryFailures.Inc()
			}
		}
	}
}

// deliverSingle sends event unbatched through the deliverOne seam (the
// pre-S1M-22 per-event fan-out), used by every bypass path.
func (b *presenceBatcher) deliverSingle(ch string, event presenceBatchEvent) {
	b.deliverOne(ch, event.evt, event.excludeSession)
}

// deliverSingleEvent fans one event out unbatched with a per-event
// presence_event envelope — byte-identical to the pre-S1M-22 path, kept for
// the bypass cases (oversize event, policy override, closing batcher).
func (b *presenceBatcher) deliverSingleEvent(ch string, evt *clientpb.PresenceEvent, excludeSession string) {
	recipients := b.recipients(ch)
	if len(recipients) == 0 {
		return
	}
	out := MakeOutboundMessage(nil, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_PresenceEvent{PresenceEvent: evt}
	})
	b.node.fanOutToRecipients(ch, recipients, out, excludeSession)
}

// immediateOrdered sends event unbatched, ordered against any existing
// channel accumulator's batched fan-out. Without an accumulator no batch
// fan-out can exist for this channel — creation happens under the same
// batcher mutex Deliver holds — so the plain single-event path is safe.
func (b *presenceBatcher) immediateOrdered(ch string, event presenceBatchEvent) {
	if acc := b.lookup(ch); acc != nil {
		acc.immediateDrained(event)
		return
	}
	b.deliverSingle(ch, event)
}

// presenceBatchEnvelope builds one presence_batch envelope from the given
// events. The events are shared by pointer: an envelope is read-only once
// built (each recipient's SendAsync marshals it, nobody mutates it), so the
// full-batch envelope and the per-subject rebuilds share the underlying
// event protos.
func presenceBatchEnvelope(events []presenceBatchEvent) *clientpb.OutboundMessage {
	evts := make([]*clientpb.PresenceEvent, len(events))
	for i := range events {
		evts[i] = events[i].evt
	}
	return MakeOutboundMessage(nil, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_PresenceBatch{PresenceBatch: &clientpb.PresenceBatch{Events: evts}}
	})
}

// --- metrics helpers (all nil-safe: tests build nodes without metrics) ---

func (b *presenceBatcher) countEvent() {
	if m := b.node.metrics; m != nil {
		m.PresenceBatchEventsTotal.Inc()
	}
}

func (b *presenceBatcher) observeFlush(trigger string, took time.Duration) {
	if m := b.node.metrics; m != nil {
		m.PresenceBatchFlushSeconds.WithLabelValues(trigger).Observe(took.Seconds())
	}
}

// --- accumulator ---

// presenceAccumulator buffers presence events for one channel until a flush
// trigger fires. Appends happen on the LiveBus occupancy consumers (several
// publisher goroutines can race on one channel); the flusher goroutine owns
// flushing. Events leave the buffer in generation order: the flush sorts the
// swapped-out buffer stably, so concurrent publishers that raced the append
// lock still produce a gen-ordered frame.
type presenceAccumulator struct {
	batch *presenceBatcher
	ch    string

	mu         sync.Mutex
	cond       *sync.Cond // "space available" / "closed" / "drained" signal
	buf        []presenceBatchEvent
	bytes      int
	lastAppend time.Time
	// inFlight counts fan-outs started but not yet returned. The oversize
	// bypass waits on it, not just on an empty buffer: an empty buffer alone
	// would let the immediate send race the drained batch's fan-out (they
	// run on different goroutines), reordering the channel's gen order on
	// the wire.
	inFlight int
	closed   bool

	// notify wakes the flusher on the first buffered event (window start)
	// and on threshold crossings; flushNow requests an immediate drain
	// (oversize bypass). Both are cap-1 so append never blocks on them.
	notify   chan struct{}
	flushNow chan struct{}

	// flushMu serializes this channel's batched fan-outs against the
	// immediate sends that must be ordered with them: flush takes it around
	// the batch delivery, immediateDrained takes it around its send, so two
	// fan-outs for one channel can never interleave on the wire. This is the
	// per-channel ordering guarantee the broadcast batcher's fanoutMu
	// provides (P1-6②), mirrored for the gen order.
	flushMu sync.Mutex
}

func newPresenceAccumulator(batch *presenceBatcher, ch string) *presenceAccumulator {
	a := &presenceAccumulator{
		batch:    batch,
		ch:       ch,
		notify:   make(chan struct{}, 1),
		flushNow: make(chan struct{}, 1),
	}
	a.cond = sync.NewCond(&a.mu)
	return a
}

// append buffers event, blocking while the buffer is at either cap — that
// block is the backpressure contract, not a defect: it propagates up the
// broker's existing chain (occupancy handler → consumer loop → Redis) and
// the blocked event is never dropped. On a closed accumulator (reaped or
// shutting down) the event falls through to the single-event path so
// nothing is lost.
func (a *presenceAccumulator) append(event presenceBatchEvent) {
	a.mu.Lock()
	for !a.closed && (len(a.buf) >= a.batch.settings.MaxEvents || a.bytes+event.size > a.batch.settings.MaxBatchBytes) {
		a.cond.Wait()
	}
	if a.closed {
		a.mu.Unlock()
		a.batch.deliverSingle(a.ch, event)
		return
	}
	wasEmpty := len(a.buf) == 0
	a.buf = append(a.buf, event)
	a.bytes += event.size
	a.lastAppend = time.Now()
	threshold := len(a.buf) >= a.batch.settings.MaxEvents || a.bytes >= a.batch.settings.MaxBatchBytes
	a.mu.Unlock()

	a.batch.countEvent()

	// The first buffered event starts the flush window; a threshold crossing
	// flushes right away. One signal covers both via the flusher's
	// threshold re-check.
	if wasEmpty || threshold {
		select {
		case a.notify <- struct{}{}:
		default:
		}
	}
}

// flushAndWait requests a drain and blocks until the buffer is empty AND
// the drained batch's fan-out has returned. It backs the oversize bypass:
// the unbatchable event must neither jump ahead of buffered ones nor race
// their fan-out. Never deadlocks: the flusher never waits on the appender.
func (a *presenceAccumulator) flushAndWait() {
	a.mu.Lock()
	select {
	case a.flushNow <- struct{}{}:
	default:
	}
	for (len(a.buf) > 0 || a.inFlight > 0) && !a.closed {
		a.cond.Wait()
	}
	a.mu.Unlock()
}

// run is the flusher loop. The timer serves two armed states: with a
// non-empty buffer it is the max_delay flush window; with an empty buffer it
// counts down the idle-reap TTL. A trickle (events below the caps)
// therefore still flushes within max_delay of its first event.
func (a *presenceAccumulator) run() {
	defer a.batch.wg.Done()
	timer := time.NewTimer(a.batch.settings.IdleReap)
	defer timer.Stop()
	for {
		select {
		case <-a.batch.done:
			a.flush(presenceBatchTriggerShutdown)
			a.close()
			return
		case <-a.flushNow:
			a.flushImmediate()
		case <-a.notify:
			// Threshold crossing flushes now; a first-event signal only
			// starts the window (the re-arm below handles it).
			if trigger := a.thresholdTrigger(); trigger != "" {
				a.flush(trigger)
			}
		case <-timer.C:
			a.mu.Lock()
			if len(a.buf) > 0 {
				a.mu.Unlock()
				a.flush(presenceBatchTriggerWindow)
			} else {
				// The idle TTL elapsed with nothing buffered. Close under the
				// SAME critical section that observed emptiness (P1-6①): a
				// racing append must observe closed and fall through to the
				// single-event path instead of slipping into a buffer whose
				// flusher has exited without flushing — silent loss.
				a.closeLocked()
				a.mu.Unlock()
				a.batch.removeAccumulator(a.ch, a)
				return
			}
		}

		// Re-arm: window timer when events are buffered, idle countdown
		// otherwise.
		a.mu.Lock()
		nonEmpty := len(a.buf) > 0
		idle := time.Since(a.lastAppend)
		a.mu.Unlock()
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		if nonEmpty {
			timer.Reset(a.batch.settings.MaxDelay)
		} else {
			remain := a.batch.settings.IdleReap - idle
			if remain <= 0 {
				remain = time.Millisecond
			}
			timer.Reset(remain)
		}
	}
}

// thresholdTrigger reports which cap is reached, "size" for the event-count
// cap and "bytes" for the byte cap (event-count wins when both are hit by
// the same append — one deterministic label per flush), or "" when neither.
func (a *presenceAccumulator) thresholdTrigger() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.buf) >= a.batch.settings.MaxEvents {
		return presenceBatchTriggerSize
	}
	if a.bytes >= a.batch.settings.MaxBatchBytes {
		return presenceBatchTriggerBytes
	}
	return ""
}

// flush swaps out the buffered events and fans them out as one frame, under
// flushMu so the fan-out can never interleave with an immediateDrained send
// on the same channel.
func (a *presenceAccumulator) flush(trigger string) {
	a.flushMu.Lock()
	a.flushUnderFlushLock(trigger)
	a.flushMu.Unlock()
}

// flushImmediate drains whatever is buffered as an explicit (oversize
// bypass) flush; the trigger label is not one of the four documented ones,
// so it observes nothing.
func (a *presenceAccumulator) flushImmediate() {
	a.flushMu.Lock()
	a.flushUnderFlushLock("")
	a.flushMu.Unlock()
}

// flushUnderFlushLock is flush's body; the caller holds flushMu.
func (a *presenceAccumulator) flushUnderFlushLock(trigger string) {
	a.mu.Lock()
	if len(a.buf) == 0 {
		a.mu.Unlock()
		return
	}
	buf := a.buf
	a.buf = make([]presenceBatchEvent, 0, 4)
	a.bytes = 0
	a.inFlight++
	a.cond.Broadcast()
	a.mu.Unlock()

	// Gen order inside the frame: concurrent occupancy publishers raced the
	// append lock, the stable sort restores the generation order the events
	// were issued in.
	sort.SliceStable(buf, func(i, j int) bool {
		return buf[i].evt.GetGen() < buf[j].evt.GetGen()
	})

	start := time.Now()
	b := a.batch
	b.deliver(a.ch, buf)

	a.mu.Lock()
	a.inFlight--
	a.cond.Broadcast()
	a.mu.Unlock()
	if trigger != "" {
		b.observeFlush(trigger, time.Since(start))
	}
}

// flushAbandoned drains what a stopped flusher left buffered, and is the
// only writer Close's sweep may run. It refuses to fan out while a fan-out
// for this channel is still in flight: two concurrent fan-outs on one
// channel would interleave on the wire — the ordering guarantee the whole
// batching layer is built on — and those events are recoverable through the
// next event or a snapshot anyway. Reports whether events were left behind.
func (a *presenceAccumulator) flushAbandoned() bool {
	a.mu.Lock()
	if len(a.buf) == 0 {
		a.mu.Unlock()
		return false
	}
	if a.inFlight > 0 {
		a.buf = nil
		a.bytes = 0
		a.mu.Unlock()
		return true
	}
	buf := a.buf
	a.buf = nil
	a.bytes = 0
	a.mu.Unlock()

	a.batch.deliver(a.ch, buf)
	a.batch.observeFlush(presenceBatchTriggerShutdown, 0)
	return false
}

// close marks the accumulator closed and wakes everyone: blocked appends
// fall through to the single-event path, flushAndWait returns.
func (a *presenceAccumulator) close() {
	a.mu.Lock()
	a.closeLocked()
	a.mu.Unlock()
}

// closeLocked sets closed and wakes waiters; the caller holds a.mu. The
// idle-reap path uses it to make "observed empty" and "closed" atomic
// against a racing append (P1-6①).
func (a *presenceAccumulator) closeLocked() {
	a.closed = true
	a.cond.Broadcast()
}

// immediateDrained sends event unbatched but ordered against this channel's
// batched fan-out: first wait for any in-flight batch and buffered events to
// drain (the flusher runs freely — waiting while holding flushMu would
// deadlock it), then take the flush lock, flush any leftover the drain let
// arm ourselves, and only then send. The lock guarantees the immediate send
// and the batch fan-outs never interleave on the wire.
func (a *presenceAccumulator) immediateDrained(event presenceBatchEvent) {
	a.flushAndWait()
	a.flushMu.Lock()
	defer a.flushMu.Unlock()
	a.mu.Lock()
	leftover := len(a.buf) > 0 || a.inFlight > 0
	a.mu.Unlock()
	if leftover {
		a.flushUnderFlushLock("")
	}
	a.batch.deliverSingle(a.ch, event)
}
