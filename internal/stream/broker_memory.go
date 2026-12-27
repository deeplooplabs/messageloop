package stream

import (
	"context"
	"fmt"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/deeplooplabs/messageloop/internal/channel"
	"github.com/deeplooplabs/messageloop/internal/log"
	"github.com/deeplooplabs/messageloop/internal/occupancy"
	"github.com/deeplooplabs/messageloop/pkg/topics"
)

const defaultMemoryHistorySize = 256

// defaultMemoryHistoryChannels caps how many per-channel rings the history
// map may hold (P1-17): channel names are client-controlled and unsubscribe
// never reclaims a ring that published anything, so without the cap the
// default broker's memory grows without bound under attacker-chosen names.
const defaultMemoryHistoryChannels = 4096

const (
	// dispatchShardCount is the number of serial delivery workers. Delivery is
	// sharded by channel, so per-channel publication order is preserved while
	// a stalled handler only stalls the channels hashing to the same shard.
	dispatchShardCount = 64
	// dispatchShardDepth bounds queued-but-undelivered publications per shard;
	// a full shard applies backpressure by blocking the publishing caller.
	dispatchShardDepth = 256
)

// dispatchTask is one accepted publication awaiting delivery to the handler.
type dispatchTask struct {
	ch  string
	pub *Publication
}

// chShard maps a channel to its delivery shard (same channel → same shard →
// in-order delivery by that shard's single worker).
func chShard(ch string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(ch))
	return h.Sum64() % dispatchShardCount
}

// MemoryBrokerOptions configures the memory broker.
type MemoryBrokerOptions struct {
	// HistorySize is the ring buffer capacity per channel.
	// 0 uses the default of 256. Disable history by using a Broker
	// that ignores Publish's history parameter (not yet exposed here).
	HistorySize int
}

// NewMemoryBroker returns an in-process Broker with ring buffer history.
func NewMemoryBroker(opts MemoryBrokerOptions) Broker {
	size := opts.HistorySize
	if size == 0 {
		size = defaultMemoryHistorySize
	}
	b := &memoryBroker{
		historySize: size,
		history:     make(map[string]*channelHistory),
		subs:        make(map[string]int),
		wcCounts:    make(map[string]int),
		wcHandles:   make(map[string]*topics.Subscription),
		matcher:     topics.NewCSTrieMatcher(),
		done:        make(chan struct{}),
		ready:       make(chan struct{}),
		epoch:       uuid.NewString(),
	}
	for i := range b.dispatch {
		b.dispatch[i] = make(chan dispatchTask, dispatchShardDepth)
	}
	return b
}

// channelHistory is a fixed-capacity ring buffer for one channel.
type channelHistory struct {
	mu      sync.Mutex
	entries []*Publication // ring buffer; len == size
	size    int            // ring capacity, fixed at first publish for this channel
	head    int            // index of oldest valid entry
	count   int            // number of valid entries
	nextOff uint64         // next offset to assign (1-based)
	ttlWarn sync.Once      // one history_ttl ignore warning per channel
	// touched is the LRU stamp for the total-channel cap (P1-17): refreshed
	// on every publish, read by the eviction scan when a new channel is
	// created past the cap.
	touched time.Time
}

type memoryBroker struct {
	handler     atomic.Pointer[PublicationHandler]
	occHandler  atomic.Pointer[OccupancyHandler]
	historySize int
	epoch       string

	mu      sync.RWMutex
	history map[string]*channelHistory
	subs    map[string]int // exact channel subscriber count
	// Wildcard interest mirrors the Redis broker: patterns are reference
	// counted and matched against concrete channels via the topic matcher.
	wcCounts  map[string]int                  // wildcard pattern refcount
	wcHandles map[string]*topics.Subscription // pattern -> matcher handle
	matcher   topics.Matcher                  // wildcard pattern matching
	dispatch  [dispatchShardCount]chan dispatchTask
	done      chan struct{} // closed when Start's context is cancelled
	ready     chan struct{}
	once      sync.Once

	// idempotencyTable is the in-process dedup store behind
	// PublishIdempotent/PublishTransientIdempotent (PRR-13 §3.2): (kind,
	// channel, key) -> entry with the first publication's epoch/offset and
	// its insertion time. Single-node memory semantics: it dies with the
	// process, and the entry epoch check (b.epoch is a per-instance UUID)
	// makes a restarted broker never reuse a pre-restart key.
	idemMu        sync.Mutex
	idem          map[string]memoryIdempotencyEntry
	idemLastSweep time.Time
}

// memoryIdempotencyEntry is one windowed idempotency record of the memory
// broker. Offset is 0 for transient entries (they have no offset).
type memoryIdempotencyEntry struct {
	epoch  string
	offset uint64
	at     time.Time
}

// Start stores the handler, runs the delivery workers, and blocks until ctx
// is cancelled. Publications accepted but not yet delivered at shutdown are
// dropped; their history entries stand, so recovering clients still see them.
func (b *memoryBroker) Start(ctx context.Context, handler PublicationHandler) error {
	b.handler.Store(&handler)
	b.once.Do(func() { close(b.ready) })
	var wg sync.WaitGroup
	for i := range b.dispatch {
		wg.Add(1)
		go func(q chan dispatchTask) {
			defer wg.Done()
			for {
				select {
				case task := <-q:
					b.deliver(task.ch, task.pub)
				case <-ctx.Done():
					return
				}
			}
		}(b.dispatch[i])
	}
	<-ctx.Done()
	close(b.done)
	wg.Wait()
	return nil
}

// deliver invokes the publication handler for one accepted publication. The
// handler's error or panic never negates the publish: the offset was already
// assigned and the history entry written, so failures are logged only.
func (b *memoryBroker) deliver(ch string, pub *Publication) {
	ctx := context.Background()
	defer func() {
		if r := recover(); r != nil {
			log.ErrorContext(ctx, "memory broker: publish handler panicked; publish stands",
				fmt.Errorf("panic: %v", r), "channel", ch, "offset", pub.Offset)
		}
	}()
	handler := b.handler.Load()
	if handler == nil {
		return
	}
	if err := (*handler)(ch, pub); err != nil {
		log.ErrorContext(ctx, "memory broker: publish handler failed; publish stands",
			err, "channel", ch, "offset", pub.Offset)
	}
}

// enqueue hands an accepted publication to the channel's delivery shard. It
// blocks when the shard queue is full (backpressure) and drops the delivery
// once the broker is shutting down — the history entry stands either way.
func (b *memoryBroker) enqueue(ch string, pub *Publication) {
	select {
	case b.dispatch[chShard(ch)] <- dispatchTask{ch: ch, pub: pub}:
	case <-b.done:
	}
}

// Ready returns a channel that is closed once the handler has been registered.
func (b *memoryBroker) Ready() <-chan struct{} {
	return b.ready
}

// Subscribe registers the node's interest in ch. Wildcard patterns are
// matched against concrete channels via the topic matcher (same semantics as
// the Redis broker's interested()); exact channels and patterns are both
// reference counted. The channel's history is retained while at least one
// subscriber is registered. Keys that CompileInterest rejects (unroutable
// patterns like "*.room", bare "*"/"**", malformed topics) are refused with
// ErrPatternNotRoutable / ErrBadTopic before any state changes (A3).
func (b *memoryBroker) Subscribe(ch string) error {
	if _, err := channel.CompileInterest(ch); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if topics.IsWildcard(ch) {
		b.wcCounts[ch]++
		if b.wcCounts[ch] == 1 {
			sub, err := b.matcher.Subscribe(ch, ch)
			if err != nil {
				delete(b.wcCounts, ch)
				return err
			}
			b.wcHandles[ch] = sub
		}
		return nil
	}
	b.subs[ch]++
	return nil
}

// Unsubscribe decrements the subscriber count for ch. When the last
// subscriber leaves and the channel has no retained history entries, the
// channel's history entry is reclaimed so the history map does not grow
// without bound. History is intentionally retained while the last subscriber
// is away so that reconnect with recovery still works; a channel that has
// ever published (nextOff > 0) is never reclaimed by an empty ring, because
// its offsets must stay detectable as gaps for recovering clients. The ring
// buffer capacity bounds the retained entries per channel.
//
// Publish takes b.mu only to resolve the channelHistory reference and releases
// it before taking h.mu; Unsubscribe holds b.mu while deleting the map entry,
// so a Publish that already resolved the reference keeps writing to a live
// object guarded by h.mu — safe.
func (b *memoryBroker) Unsubscribe(ch string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if topics.IsWildcard(ch) {
		if b.wcCounts[ch] > 0 {
			b.wcCounts[ch]--
			if b.wcCounts[ch] == 0 {
				delete(b.wcCounts, ch)
				if sub, ok := b.wcHandles[ch]; ok {
					b.matcher.Unsubscribe(sub)
					delete(b.wcHandles, ch)
				}
			}
		}
		return nil
	}
	if b.subs[ch] > 0 {
		b.subs[ch]--
	}
	if b.subs[ch] == 0 {
		delete(b.subs, ch)
		if h, ok := b.history[ch]; ok {
			h.mu.Lock()
			reclaim := h.count == 0 && h.nextOff == 0
			h.mu.Unlock()
			if reclaim {
				delete(b.history, ch)
			}
		}
	}
	return nil
}

// interested reports whether this node wants messages for the given concrete
// channel: an exact subscription or any wildcard pattern that matches it
// (aligned with the Redis broker's interested()).
func (b *memoryBroker) interested(ch string) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.subs[ch] > 0 {
		return true
	}
	return len(b.matcher.Lookup(ch)) > 0
}

// Publish writes the publication to the channel ring and, only when this
// node is interested (exact or wildcard match), hands it to the channel's
// delivery shard for asynchronous handler invocation: a slow subscriber can
// never stall the publishing caller behind a write (a full shard queue
// applies bounded backpressure instead). Offset assignment and queue
// insertion happen atomically under the channel's history mutex, so
// subscribers observe publications in offset order even with concurrent
// publishers. The handler's error or panic never negates the publish: the
// offset is already assigned and the history entry written, so the failure
// is logged and Publish still returns (offset, nil).
func (b *memoryBroker) Publish(ch string, pub *Publication) (uint64, error) {
	// Channels with explicit empty segments ("a.", ".a", "a..b") and the
	// empty channel are rejected up front so malformed channels never produce
	// history entries or handler invocations (B1).
	if err := topics.ValidateTopic(ch); err != nil {
		return 0, err
	}
	// Fast path: the ring already exists for this channel — a read lock is
	// enough, so concurrent publishes on distinct channels never serialize.
	b.mu.RLock()
	h, ok := b.history[ch]
	b.mu.RUnlock()
	if !ok {
		b.mu.Lock()
		h, ok = b.history[ch]
		if !ok {
			// The ring capacity is decided on the channel's first publish: a
			// per-publication HistorySize wins, otherwise the broker global.
			// Existing rings are never resized by later HistorySize values;
			// they are reclaimed (and re-created with the new size) only when
			// the last subscriber leaves and the ring is empty.
			cap := b.historySize
			if pub.HistorySize > 0 {
				cap = pub.HistorySize
			}
			// Total-channel cap (P1-17): channel names are client-controlled,
			// and every published channel builds a ring that the unsubscribe
			// reclaim (nextOff > 0) never frees — unbounded memory growth on
			// the default broker before this cap. Evict LRU among channels
			// with no local subscribers (their History reports an honest
			// EmptyExpired/HeadTrimmed gap afterwards, and a re-created ring
			// restarts offsets with a reported generation gap — never a
			// silent reset for a subscribed client). Channels with active
			// subscribers are never evicted; if every channel is subscribed
			// the cap overshoots rather than break delivery.
			for len(b.history) >= defaultMemoryHistoryChannels {
				victim, oldest := "", time.Time{}
				for name, cand := range b.history {
					if b.subs[name] > 0 {
						continue
					}
					if victim == "" || cand.touched.Before(oldest) {
						victim, oldest = name, cand.touched
					}
				}
				if victim == "" {
					break
				}
				delete(b.history, victim)
			}
			h = &channelHistory{entries: make([]*Publication, cap), size: cap, touched: time.Now()}
			b.history[ch] = h
		}
		b.mu.Unlock()
	}

	if pub.HistoryTTL != 0 {
		// The memory broker has no history TTL; the warning is emitted once
		// per channel to avoid log spam on high-frequency channels.
		h.ttlWarn.Do(func() {
			log.WarnContext(context.Background(), "memory broker: history_ttl is not supported, ignoring",
				"channel", ch, "history_ttl", pub.HistoryTTL)
		})
	}

	// Resolve interest before taking h.mu: interested() acquires b.mu, and the
	// established lock order is b.mu → h.mu (Unsubscribe takes both in that
	// order), so acquiring b.mu while holding h.mu could deadlock.
	wantDelivery := b.handler.Load() != nil && b.interested(ch)

	h.mu.Lock()
	h.nextOff++
	offset := h.nextOff
	stored := *pub
	stored.Channel = ch
	stored.Offset = offset
	stored.Epoch = b.epoch
	stored.Time = time.Now().UnixMilli()
	pub.Offset = offset
	slot := (h.head + h.count) % h.size
	if h.count == h.size {
		// Buffer full: overwrite oldest entry and advance head.
		h.entries[h.head] = &stored
		h.head = (h.head + 1) % h.size
	} else {
		h.entries[slot] = &stored
		h.count++
	}
	if wantDelivery {
		// Enqueue inside h.mu so offset assignment and queue insertion are
		// atomic per channel: two concurrent publishers can never reach the
		// shard queue out of offset order. enqueue may block on a full shard
		// (backpressure) — holding only this channel's mutex, it delays just
		// this channel's publishers and history readers.
		b.enqueue(ch, &stored)
	}
	h.mu.Unlock()

	return offset, nil
}

// SetOccupancyHandler registers the live occupancy handler. Occupancy events
// never reach the publication handler.
func (b *memoryBroker) SetOccupancyHandler(handler OccupancyHandler) error {
	b.occHandler.Store(&handler)
	return nil
}

// SetGapHandler is a no-op: the memory broker has no pub/sub reconnect and
// therefore no catch-up, so catch-up gaps cannot occur (C6).
func (b *memoryBroker) SetGapHandler(handler GapHandler) {}

// PublishOccupancy invokes the occupancy handler only when this node is
// interested in ch (exact or wildcard match), mirroring PublishTransient's
// interest gate. It never writes history. Synchronous by design (B2 §5.2);
// the handler's error or panic is logged and never fails the Join/Leave.
func (b *memoryBroker) PublishOccupancy(ch string, evt occupancy.OccupancyEvent) error {
	if err := topics.ValidateTopic(ch); err != nil {
		return err
	}
	handler := b.occHandler.Load()
	if handler == nil || !b.interested(ch) {
		return nil
	}
	ctx := context.Background()
	func() {
		defer func() {
			if r := recover(); r != nil {
				log.ErrorContext(ctx, "memory broker: occupancy handler panicked; event dropped",
					fmt.Errorf("panic: %v", r), "channel", ch)
			}
		}()
		if err := (*handler)(ch, evt); err != nil {
			log.ErrorContext(ctx, "memory broker: occupancy handler failed; event dropped",
				err, "channel", ch)
		}
	}()
	return nil
}

// PublishTransient delivers payload to subscribers in real time without
// writing history. The offset is always 0 because transient publications
// have no history entry. Like Publish, the handler is only invoked when this
// node is interested, and a handler error/panic never propagates. Delivery
// shares the channel's delivery shard with Publish, so transient and
// persisted publications stay ordered relative to each other per channel.
func (b *memoryBroker) PublishTransient(ch string, pub *Publication) error {
	if err := topics.ValidateTopic(ch); err != nil {
		return err
	}
	stored := *pub
	stored.Channel = ch
	stored.Offset = 0
	stored.Epoch = b.epoch
	stored.Time = time.Now().UnixMilli()
	if b.handler.Load() != nil && b.interested(ch) {
		// When the channel has a history ring, enqueue under its mutex so a
		// transient event cannot overtake a concurrent logged Publish that
		// already assigned its offset (Publish enqueues under the same
		// mutex). Channels without a ring have no logged publications to
		// order against yet and enqueue directly.
		b.mu.RLock()
		h, ok := b.history[ch]
		b.mu.RUnlock()
		if ok {
			h.mu.Lock()
			b.enqueue(ch, &stored)
			h.mu.Unlock()
			return nil
		}
		b.enqueue(ch, &stored)
	}
	return nil
}

// PublishFenced fails closed. The memory broker is single-process and has no
// authoritative distributed ownership epoch; silently accepting a fenced
// publish here would let a miswired cluster bypass takeover isolation.
func (b *memoryBroker) PublishFenced(_ context.Context, ch string, pub *Publication, _ PublishFence) (uint64, error) {
	return 0, ErrFencedPublishUnsupported
}

// PublishTransientFenced fails closed for the same reason as PublishFenced.
func (b *memoryBroker) PublishTransientFenced(_ context.Context, ch string, pub *Publication, _ PublishFence) error {
	return ErrFencedPublishUnsupported
}

// idempotencyWindow is the dedup window of the memory broker (PRR-13 §3.2).
// A var so in-package tests can shorten it; production always sees the
// IdempotentPublishWindow constant it is seeded from.
var idempotencyWindow = IdempotentPublishWindow

// idempotentEntryKey namespaces the dedup table by publication kind so a key
// reused across a transient and a persistent publish inside one window can
// never suppress the other kind's publication (or alias its offset).
func idempotentEntryKey(transient bool, ch, key string) string {
	if transient {
		return "t\x00" + ch + "\x00" + key
	}
	return "p\x00" + ch + "\x00" + key
}

// claimIdempotencyLocked is the memory broker's dedup check. It sweeps the
// expired tail lazily (time-gated to one sweep per window, so a stream of
// unique keys costs O(1) amortized), then either reports the windowed hit
// (same instance epoch — a restarted broker never reuses a pre-restart key)
// or drops a stale/expired entry and claims the slot for the caller. The
// caller publishes and then records the entry via storeIdempotencyEntry.
func (b *memoryBroker) claimIdempotency(entryKey string) (dup bool, firstOffset uint64) {
	now := time.Now()
	b.idemMu.Lock()
	defer b.idemMu.Unlock()
	if b.idem == nil {
		b.idem = make(map[string]memoryIdempotencyEntry)
	}
	if now.Sub(b.idemLastSweep) >= idempotencyWindow {
		for k, e := range b.idem {
			if now.Sub(e.at) >= idempotencyWindow {
				delete(b.idem, k)
			}
		}
		b.idemLastSweep = now
	}
	if e, ok := b.idem[entryKey]; ok {
		if now.Sub(e.at) < idempotencyWindow && e.epoch == b.epoch {
			return true, e.offset
		}
		// Expired or left over from a previous broker epoch: not reusable.
		delete(b.idem, entryKey)
	}
	b.idem[entryKey] = memoryIdempotencyEntry{epoch: b.epoch, at: now}
	return false, 0
}

// storeIdempotencyEntry backfills the first publication's offset after a
// fresh persistent publish claimed the slot. The transient path leaves the
// claim's zero offset in place (transients have none).
func (b *memoryBroker) storeIdempotencyEntry(entryKey string, offset uint64) {
	b.idemMu.Lock()
	if e, ok := b.idem[entryKey]; ok {
		e.offset = offset
		b.idem[entryKey] = e
	}
	b.idemMu.Unlock()
}

// PublishIdempotent implements stream.IdempotentBroker with the in-process
// dedup table (PRR-13 §3.2): single-node memory semantics, restart-empty —
// the per-instance epoch check plus the volatile table make a restarted
// broker treat every key as fresh. A fenced variant still fails closed like
// PublishFenced: the memory broker has no authoritative ownership store.
func (b *memoryBroker) PublishIdempotent(ctx context.Context, ch string, pub *Publication, key string, fence *PublishFence) (uint64, bool, error) {
	if fence != nil {
		return 0, false, ErrFencedPublishUnsupported
	}
	// Validate before claiming so a rejected publish does not consume the
	// key's window slot (the Redis script claims only after its commit).
	if err := topics.ValidateTopic(ch); err != nil {
		return 0, false, err
	}
	entryKey := idempotentEntryKey(false, ch, key)
	if dup, first := b.claimIdempotency(entryKey); dup {
		return first, true, nil
	}
	offset, err := b.Publish(ch, pub)
	if err != nil {
		return 0, false, err
	}
	b.storeIdempotencyEntry(entryKey, offset)
	return offset, false, nil
}

// PublishTransientIdempotent implements stream.IdempotentBroker for the
// transient path with the same in-process table, namespaced by kind so a
// persistent publication with the same key keeps its own window.
func (b *memoryBroker) PublishTransientIdempotent(ctx context.Context, ch string, pub *Publication, key string, fence *PublishFence) (bool, error) {
	if fence != nil {
		return false, ErrFencedPublishUnsupported
	}
	if err := topics.ValidateTopic(ch); err != nil {
		return false, err
	}
	entryKey := idempotentEntryKey(true, ch, key)
	if dup, _ := b.claimIdempotency(entryKey); dup {
		return true, nil
	}
	if err := b.PublishTransient(ch, pub); err != nil {
		return false, err
	}
	return false, nil
}

// History returns a page of publications stored for ch with offset >=
// sinceOffset, plus gap metadata (§5 of the A2 spec): sinceOffset 0 reads
// from the head (no gap); a positive sinceOffset with no retained entries is
// HistoryGapEmptyExpired; retained entries starting after sinceOffset are
// HistoryGapHeadTrimmed. FirstRetained is the oldest retained offset, or 0
// when nothing is retained. NextSince/HasMore follow PRR-07 §2.2: the scan
// collects one entry past the page so HasMore is exact, and NextSince is the
// last returned offset + 1 (the requested offset for an empty page).
func (b *memoryBroker) History(ch string, sinceOffset uint64, limit int) (*HistoryPage, error) {
	b.mu.RLock()
	h, ok := b.history[ch]
	b.mu.RUnlock()

	page := &HistoryPage{}
	if !ok {
		// Nothing ever published (or the empty ring was reclaimed): an empty
		// page is a clean read only from the beginning; any positive offset
		// cannot be proven covered.
		if sinceOffset > 0 {
			page.Gap = true
			page.GapReason = HistoryGapEmptyExpired
		}
		page.NextSince = sinceOffset
		return page, nil
	}

	if limit <= 0 {
		limit = DefaultHistoryLimit
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	if h.count == 0 {
		if sinceOffset > 0 {
			page.Gap = true
			page.GapReason = HistoryGapEmptyExpired
		}
		page.NextSince = sinceOffset
		return page, nil
	}

	firstRetained := h.entries[h.head].Offset
	page.FirstRetained = firstRetained
	if sinceOffset > 0 && firstRetained > sinceOffset {
		page.Gap = true
		page.GapReason = HistoryGapHeadTrimmed
	}

	var result []*Publication
	for i := 0; i < h.count; i++ {
		pub := h.entries[(h.head+i)%h.size]
		if pub == nil || pub.Offset < sinceOffset {
			continue
		}
		result = append(result, pub)
		if len(result) > limit {
			break
		}
	}
	page.HasMore = len(result) > limit
	if page.HasMore {
		result = result[:limit]
	}
	page.Publications = result
	page.Truncated = limit > 0 && len(result) == limit
	if len(result) > 0 {
		page.NextSince = result[len(result)-1].Offset + 1
	} else {
		page.NextSince = sinceOffset
	}
	return page, nil
}

// HistoryLatest returns the newest limit retained publications for ch in
// ascending offset order, read directly off the ring's tail window
// (PRR-07 §3.1). HasMore is derived from head/count without a second pass:
// the ring still holds older entries exactly when count exceeds the window.
// FirstRetained is always known (the ring head); NextSince stays 0 per the
// latest-mode contract, and gaps cannot occur (memory offsets are dense by
// construction, so only a reclaimed/evicted ring makes coverage unprovable —
// and then the channel reads as never published).
func (b *memoryBroker) HistoryLatest(ch string, limit int) (*HistoryPage, error) {
	b.mu.RLock()
	h, ok := b.history[ch]
	b.mu.RUnlock()

	page := &HistoryPage{}
	if !ok {
		return page, nil
	}

	if limit <= 0 {
		limit = DefaultHistoryLimit
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	if h.count == 0 {
		return page, nil
	}

	start := h.count - limit
	page.HasMore = start > 0
	if start < 0 {
		start = 0
	}
	result := make([]*Publication, 0, h.count-start)
	for i := start; i < h.count; i++ {
		pub := h.entries[(h.head+i)%h.size]
		if pub == nil {
			continue
		}
		result = append(result, pub)
	}
	page.Publications = result
	page.FirstRetained = h.entries[h.head].Offset
	page.Truncated = limit > 0 && len(result) == limit
	return page, nil
}

// HistorySinceTime returns the retained publications for ch whose publish
// time is at or after sinceTimeMs, in ascending offset order (PRR-11
// since_time start point). The ring holds the newest entries per channel, so
// the verdicts are exact where the memory broker can prove them:
//
//   - a missing or empty ring cannot prove that nothing was ever published
//     at or after sinceTimeMs (rings are LRU-evicted for unsubscribed
//     channels), so it mirrors History's empty-ring verdict: EmptyExpired
//     for a positive start, a clean empty page for 0;
//   - a result the ring can prove was never published (nothing retained at
//     or after the start — eviction only ever drops the oldest entries) is a
//     clean empty page, not a gap;
//   - a full ring whose head predates the start MAY have evicted entries the
//     requested range names, so a non-empty result reports
//     HistoryGapHeadTrimmed (conservative false positives are allowed, never
//     false negatives). A ring below capacity never evicted, so the same
//     condition there is a clean read from the true head.
//
// NextSince/HasMore follow the History contract (one entry past the page).
func (b *memoryBroker) HistorySinceTime(ch string, sinceTimeMs int64, limit int) (*HistoryPage, error) {
	b.mu.RLock()
	h, ok := b.history[ch]
	b.mu.RUnlock()

	page := &HistoryPage{}
	if !ok {
		if sinceTimeMs > 0 {
			page.Gap = true
			page.GapReason = HistoryGapEmptyExpired
		}
		return page, nil
	}

	if limit <= 0 {
		limit = DefaultHistoryLimit
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	if h.count == 0 {
		if sinceTimeMs > 0 {
			page.Gap = true
			page.GapReason = HistoryGapEmptyExpired
		}
		return page, nil
	}

	var result []*Publication
	for i := 0; i < h.count; i++ {
		pub := h.entries[(h.head+i)%h.size]
		if pub == nil || pub.Time < sinceTimeMs {
			continue
		}
		result = append(result, pub)
		if len(result) > limit {
			break
		}
	}
	page.HasMore = len(result) > limit
	if page.HasMore {
		result = result[:limit]
	}
	page.Publications = result
	page.FirstRetained = h.entries[h.head].Offset
	page.Truncated = limit > 0 && len(result) == limit
	if len(result) > 0 {
		page.NextSince = result[len(result)-1].Offset + 1
		// A full ring is the only state that may have evicted requested
		// entries (below capacity nothing was ever dropped). Evicted entries
		// carry times at or below the retained head, so a head time at or
		// after the start means entries the requested region names may have
		// been evicted, and that cannot be proven empty — the spec's
		// "since_time earlier than the retained head replays from the head
		// with a head-trimmed gap" case (same-millisecond evictions make the
		// equality a real possibility, hence >=). A start strictly after the
		// head time sits inside the retained (dense) range, and an empty
		// result is provably complete: eviction only drops the oldest
		// entries, so anything at/after the start would still be retained.
		if h.count == h.size && h.entries[h.head].Time >= sinceTimeMs {
			page.Gap = true
			page.GapReason = HistoryGapHeadTrimmed
		}
	}
	return page, nil
}

var _ Broker = (*memoryBroker)(nil)

// Epoch returns the broker's epoch identifier.
func (b *memoryBroker) Epoch() string {
	return b.epoch
}
