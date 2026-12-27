package redisbroker

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/deeplooplabs/messageloop/internal/log"
	"github.com/deeplooplabs/messageloop/internal/stream"
)

// getHistory retrieves publications from the Redis Stream for ch with
// offset >= sinceOffset, matching the Broker.History contract (broker.go):
// limit <= 0 uses DefaultHistoryLimit. Gap detection follows the §5 table:
// sinceOffset 0 reads from the head (no gap); a positive sinceOffset with no
// entries is HistoryGapEmptyExpired (the stream may have expired or never
// existed — false positives allowed); retained entries starting after
// sinceOffset are HistoryGapHeadTrimmed. FirstRetained is the offset of the
// first entry of this batch — the only retained-head signal since S1M-02
// removed the first_retained marker key (S1M-02: publish is a single round
// trip). NextSince/HasMore follow PRR-07 §2.2: the range reads one entry
// past the page (same single command, count limit+1) so HasMore is exact,
// and NextSince is the last returned offset + 1 (the requested offset for an
// empty page).
func (b *redisBroker) getHistory(ch string, sinceOffset uint64, limit int) (*stream.HistoryPage, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	streamKey := b.opts.StreamPrefix + ch
	page := &stream.HistoryPage{}

	if limit <= 0 {
		limit = stream.DefaultHistoryLimit
	}

	// Build start ID. Use the inclusive form "ts-seq" so the range starts AT
	// sinceOffset: the Broker contract is offset >= sinceOffset.
	start := streamStartID(sinceOffset)

	// One extra entry past the page decides HasMore exactly (PRR-07 §2.2)
	// without a second round trip.
	messages, err := b.client.XRangeN(ctx, streamKey, start, "+", int64(limit)+1).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	hasMore := len(messages) > limit
	if hasMore {
		messages = messages[:limit]
	}

	pubs := publicationsFromMessages(ch, messages)
	page.Publications = pubs
	page.HasMore = hasMore

	// FirstRetained (S1M-02): the offset of the first entry this batch read
	// from the stream — no first_retained marker exists anymore. Under a
	// full-range read this equals the stream's oldest entry; a partial-range
	// read may return a newer first entry, which at worst over-reports a
	// HeadTrimmed gap (conservative: recovery repeats, never drops).
	firstRetained := uint64(0)
	if len(messages) > 0 {
		firstRetained = parseStreamOffset(messages[0].ID)
	}
	page.FirstRetained = firstRetained

	if sinceOffset > 0 {
		if len(pubs) == 0 {
			// An empty batch with a positive cursor cannot be proven covered:
			// the stream may have expired or never existed. Never claim None.
			page.Gap = true
			page.GapReason = stream.HistoryGapEmptyExpired
		} else if firstRetained > sinceOffset {
			page.Gap = true
			page.GapReason = stream.HistoryGapHeadTrimmed
		}
	}
	if gap, reason := middleGap(pubs); gap {
		page.Gap = true
		page.GapReason = reason
	}
	page.Truncated = limit > 0 && len(pubs) == limit
	if len(pubs) > 0 {
		page.NextSince = pubs[len(pubs)-1].Offset + 1
	} else {
		page.NextSince = sinceOffset
	}
	return page, nil
}

// getHistoryLatest retrieves the newest limit publications from the Redis
// Stream for ch in ascending offset order (PRR-07 §3.1): a XREVRANGE from the
// tail reading one entry past the page (same single command, count limit+1)
// decides HasMore exactly without an extra round trip; the oldest extra entry
// is dropped and the window reversed to ascending. When the window covers the
// whole stream the last reversed entry is the retained head, so FirstRetained
// is known; with HasMore the true head was not read and stays unknown (0).
// Gap detection follows the same evidence rules as getHistory, minus the
// caller-relative head trim: latest mode has no caller-supplied offset, and
// "older retained entries exist" is conveyed by HasMore instead.
func (b *redisBroker) getHistoryLatest(ch string, limit int) (*stream.HistoryPage, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	streamKey := b.opts.StreamPrefix + ch
	page := &stream.HistoryPage{}

	if limit <= 0 {
		limit = stream.DefaultHistoryLimit
	}

	messages, err := b.client.XRevRangeN(ctx, streamKey, "+", "-", int64(limit)+1).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	hasMore := len(messages) > limit
	if hasMore {
		messages = messages[:limit]
	}

	// messages are newest-first; reverse to the ascending contract order.
	ascending := make([]redis.XMessage, len(messages))
	for i, m := range messages {
		ascending[len(messages)-1-i] = m
	}
	pubs := publicationsFromMessages(ch, ascending)
	page.Publications = pubs
	page.HasMore = hasMore
	if !hasMore && len(ascending) > 0 {
		page.FirstRetained = parseStreamOffset(ascending[0].ID)
	}
	if gap, reason := middleGap(pubs); gap {
		page.Gap = true
		page.GapReason = reason
	}
	page.Truncated = limit > 0 && len(pubs) == limit
	return page, nil
}

// HistoryLatest returns the newest limit publications retained for ch in
// ascending offset order (PRR-07 latest read mode).
func (b *redisBroker) HistoryLatest(ch string, limit int) (*stream.HistoryPage, error) {
	return b.getHistoryLatest(ch, limit)
}

// offsetAtTime converts a Unix epoch millisecond timestamp into the lowest
// offset whose entry time is at or after that millisecond (PRR-11 since_time
// start point): the Redis stream ID's high bits carry the millisecond
// timestamp and the low 20 bits the per-millisecond sequence, so seq 0 of
// that millisecond is the inclusive lower bound — "ts-seq 0" starts the
// range AT the first entry of the given millisecond.
func offsetAtTime(sinceTimeMs int64) uint64 {
	if sinceTimeMs <= 0 {
		return 0
	}
	return uint64(sinceTimeMs) << 20
}

// HistorySinceTime returns the retained publications for ch whose publish
// time is at or after sinceTimeMs, in ascending offset order (PRR-11). The
// time bound is translated once into the offset encoding (offsetAtTime) and
// the read reuses getHistory, with one evidence correction: the bound is a
// synthetic offset, so "no entry at exactly (ms, seq 0)" is the normal
// stream state, not head-trim evidence the way a client-held cursor offset
// is. The verdict is decided by a one-entry suffix probe below the bound:
//
//   - a retained entry strictly below the bound means the retained region is
//     a suffix starting below it (MAXLEN/MINID trims only ever drop a
//     prefix), so entries at or after the bound can only be missing through
//     XDEL — which the dense-seq middleGap rule owns. getHistory's
//     HeadTrimmed downgrade applies and the page is clean; a start that hits
//     the first entry exactly (firstRetained == bound) never set the gap.
//   - no retained entry below the bound puts the start at or below the
//     retained head: the region between the start and the first returned
//     entry may have been trimmed and cannot be proven empty — the spec's
//     "since_time earlier than the retained head replays from the head with
//     a head-trimmed gap" case, so getHistory's verdict stands.
//   - an empty page keeps getHistory's EmptyExpired: trimmed entries can
//     never be ruled out from the offset evidence alone. A probe error also
//     keeps the conservative verdict.
func (b *redisBroker) HistorySinceTime(ch string, sinceTimeMs int64, limit int) (*stream.HistoryPage, error) {
	sinceOffset := offsetAtTime(sinceTimeMs)
	page, err := b.getHistory(ch, sinceOffset, limit)
	if err != nil || sinceTimeMs <= 0 || len(page.Publications) == 0 ||
		page.GapReason != stream.HistoryGapHeadTrimmed {
		return page, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	below, probeErr := b.client.XRevRangeN(ctx, b.opts.StreamPrefix+ch,
		"("+streamStartID(sinceOffset), "-", 1).Result()
	if probeErr != nil && !errors.Is(probeErr, redis.Nil) {
		// The probe is evidence refinement, not the read itself: on failure
		// keep getHistory's conservative HeadTrimmed verdict.
		log.WarnContext(ctx, "history since_time suffix probe failed, keeping head-trimmed verdict",
			"channel", ch, "error", probeErr)
		return page, nil
	}
	if len(below) > 0 {
		page.Gap = false
		page.GapReason = stream.HistoryGapNone
	}
	return page, nil
}

// publicationsFromMessages deserializes a batch of history stream entries
// (ascending order) into publications. Entries that cannot be deserialized or
// are not publications are skipped (they still counted toward the page's
// HasMore window).
func publicationsFromMessages(ch string, messages []redis.XMessage) []*stream.Publication {
	pubs := make([]*stream.Publication, 0, len(messages))
	for _, m := range messages {
		data, ok := m.Values["data"].(string)
		if !ok {
			continue
		}
		redisMsg, err := deserializeMessage([]byte(data))
		if err != nil || redisMsg.Type != messageTypePublication {
			continue
		}
		pubTime := redisMsg.Time
		if pubTime == 0 {
			pubTime = time.Now().UnixMilli()
		}
		pubs = append(pubs, &stream.Publication{
			Channel:     ch,
			Offset:      parseStreamOffset(m.ID),
			Seq:         streamEntrySeq(m),
			Payload:     redisMsg.Payload,
			Kind:        redisMsg.Kind,
			ContentType: redisMsg.ContentType,
			Id:          redisMsg.Id,
			Metadata:    redisMsg.Metadata,
			Time:        pubTime,
			Epoch:       redisMsg.Epoch,
			ClientInfo:  redisMsg.clientInfoToPublication(),
		})
	}
	return pubs
}

// middleGap reports true middle-gap detection (C4): adjacent entries whose
// dense seqs are both known and not consecutive prove at least one entry was
// deleted from the middle of the retained range. Entries without a dense seq
// (legacy) break the evidence chain — never assert across an unknown pair
// (rather miss than libel), so a single-entry or all-legacy page never
// reports Middle.
func middleGap(pubs []*stream.Publication) (bool, stream.HistoryGapReason) {
	for i := 1; i < len(pubs); i++ {
		prev, cur := pubs[i-1].Seq, pubs[i].Seq
		if prev > 0 && cur > 0 && cur != prev+1 {
			return true, stream.HistoryGapMiddle
		}
	}
	return false, stream.HistoryGapNone
}

// streamEntrySeq parses the dense per-channel seq ("s" field) of a history
// stream entry (C4). 0 means the entry carries no seq (written before C4).
func streamEntrySeq(m redis.XMessage) uint64 {
	s, ok := m.Values["s"].(string)
	if !ok {
		return 0
	}
	seq, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0
	}
	return seq
}

// streamStartID builds the inclusive Redis Stream start ID ("ts-seq") for the
// given offset, so the range starts AT the message at sinceOffset (matching
// the Broker.History contract: offset >= sinceOffset).
// The zero offset maps to "0", i.e. the beginning of the stream.
func streamStartID(sinceOffset uint64) string {
	if sinceOffset == 0 {
		return "0"
	}
	ts := sinceOffset >> 20
	seq := sinceOffset & 0xFFFFF
	return fmt.Sprintf("%d-%d", ts, seq)
}

// parseStreamOffset converts a Redis Stream ID ("ts-seq") into a uint64 offset.
// Encoding: offset = ts<<20 | seq, i.e. ts = offset>>20 and seq = offset&0xFFFFF.
// The seq field occupies the low 20 bits, so up to 2^20-1 (~1M) messages per
// millisecond are representable without colliding with the next millisecond.
// NOTE: this encoding is NOT compatible with the previous offset = ts*1000 + seq
// scheme; offsets persisted under the old encoding do not decode correctly.
func parseStreamOffset(id string) uint64 {
	parts := strings.SplitN(id, "-", 2)
	if len(parts) != 2 {
		return 0
	}
	ts, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return 0
	}
	seq, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		return 0
	}
	return ts<<20 | seq
}
