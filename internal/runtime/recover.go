package runtime

import (
	"context"
	"errors"
	"fmt"

	"github.com/deeplooplabs/messageloop/internal/log"
	"github.com/deeplooplabs/messageloop/pkg/topics"
	"github.com/deeplooplabs/messageloop/protocol"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// RecoverStatus classifies the outcome of one channel recovery attempt.
type RecoverStatus int

const (
	// RecoverSkipped means History was never called: recover was not
	// requested, the channel is a wildcard pattern, channel policy denies
	// recovery, a resume carries no recovery point at all (snapshot offset,
	// flushed offsets HASH entry and client cursor all absent — S1M-13
	// max(S,H,C)), or a non-resume recover carries no cursor and the session
	// has no server-recorded delivered offset (§4.1).
	RecoverSkipped RecoverStatus = iota
	// RecoverOK means History succeeded (possibly with zero publications).
	RecoverOK
	// RecoverTruncated means History hit the request-level or policy cap.
	RecoverTruncated
	// RecoverFailed means History returned an error.
	RecoverFailed
	// RecoverEpochReset means the offsets were invalidated by a broker epoch
	// change and recovery started over from the beginning successfully.
	RecoverEpochReset
)

// String returns the metric/log label for the status.
func (s RecoverStatus) String() string {
	switch s {
	case RecoverSkipped:
		return "skipped"
	case RecoverOK:
		return "ok"
	case RecoverTruncated:
		return "truncated"
	case RecoverFailed:
		return "failed"
	case RecoverEpochReset:
		return "epoch_reset"
	}
	return "unknown"
}

// ChannelRecovery is the outcome of one replay for one channel. The streamed
// publications go out through the session's Send during recoverSubscription;
// the struct only carries the authoritative cursor and status for the
// per-channel RecoverComplete. Offset is the SAFE checkpoint echo (B1 §7.3
// three-value model): the last written offset when nothing disproves
// continuity or a full batch must stay pageable, the pre-replay checkpoint
// when a gap (or an epoch reset) means continuity is unproven, and unset
// for a fresh/epoch-reset start with an empty batch.
type ChannelRecovery struct {
	Channel   string
	Status    RecoverStatus
	Offset    uint64
	OffsetSet bool
	Epoch     string
	Err       error
	gap       bool
	gapReason sharedv2.GapReason
	pubCount  int
	// lastWritten is the offset of the last publication whose Send returned
	// nil (B1 §7.3): diagnostics and test assertions only — it must never be
	// echoed across an unproven gap.
	lastWritten     uint64
	lastWrittenSet  bool
	preReplayOffset uint64
	preReplaySet    bool
}

// offsetFrom reads the client subscription cursor's optional offset.
func offsetFrom(p *sharedv2.Position) (offset uint64, set bool) {
	if p == nil || p.Offset == nil {
		return 0, false
	}
	return p.GetOffset(), true
}

// streamEpoch returns the broker's StreamEpoch ("" when the broker carries
// no epoch or is not yet set).
func (n *Node) streamEpoch() string {
	if n.broker == nil {
		return ""
	}
	return n.broker.Epoch()
}

// StreamEpoch returns the broker's current history generation identity (""
// when the broker has no epoch concept). Server API history reads compare
// caller-recorded positions against it; the recover contract stamps it into
// every Position and the cluster resume snapshot.
func (n *Node) StreamEpoch() string {
	return n.streamEpoch()
}

// SnapshotRecoverySubs classifies the resume entry for one Connect: the
// channels the resume snapshot subscribed that the request did not already
// list (requestChannels = the ACL-passed, deduplicated channels that entered
// the recovery union) and whose hydrate did not fail (failedChannels) come
// back as synthetic Recover=true subscriptions — the ordered-union tail of
// PR-03 (request subscriptions first, snapshot-only channels after). The
// recover module owns this entry contract end to end: the synthetic entries'
// cursor is the server-recorded ChannelOffsets, and a channel with no
// recovery point at all (snapshot offset, flushed offsets HASH entry and
// client cursor — S1M-13 max(S,H,C)) is skipped by recoverySkip (never
// replayed from the beginning). A nil snapshot classifies as non-resume and
// returns nil.
func (n *Node) SnapshotRecoverySubs(snapshot *ClusterSessionSnapshot, requestChannels, failedChannels []string) []*clientpb.Subscription {
	if snapshot == nil {
		return nil
	}
	requested := make(map[string]struct{}, len(requestChannels))
	for _, ch := range requestChannels {
		requested[ch] = struct{}{}
	}
	failed := make(map[string]struct{}, len(failedChannels))
	for _, ch := range failedChannels {
		failed[ch] = struct{}{}
	}
	var subs []*clientpb.Subscription
	for _, snap := range snapshot.Subscriptions {
		if _, dup := requested[snap.Channel]; dup {
			continue
		}
		if _, bad := failed[snap.Channel]; bad {
			continue
		}
		// Snapshot entries are deduplicated among themselves too: a channel
		// listed twice in the snapshot yields one synthetic subscription.
		requested[snap.Channel] = struct{}{}
		subs = append(subs, &clientpb.Subscription{
			Channel: snap.Channel,
			Recover: true,
		})
	}
	return subs
}

// recoverQuota is the per-request MaxRecoveredPublications budget shared by
// every channel recovered in one Connect or Subscribe request.
type recoverQuota struct {
	remaining int
}

func newRecoverQuota() *recoverQuota {
	return &recoverQuota{remaining: MaxRecoveredPublications}
}

// recoverState classifies the whole-request recover state for SubscribeAck
// (§4.2): NONE when the batch has no recover request, SKIPPED when every
// recover request is skippable before History, PENDING otherwise. Callers send
// the bare ack first and then streamRecoveries.
func (n *Node) recoverState(c *Session, subs []*clientpb.Subscription, snapshot *ClusterSessionSnapshot) clientpb.RecoverState {
	anyRecover := false
	anyWillStream := false
	for _, sub := range subs {
		if sub == nil || !sub.GetRecover() {
			continue
		}
		anyRecover = true
		if n.recoverySkip(n.streamEpoch(), sub, snapshot, c) == "" {
			anyWillStream = true
		}
	}
	if !anyRecover {
		return clientpb.RecoverState_RECOVER_STATE_NONE
	}
	if anyWillStream {
		return clientpb.RecoverState_RECOVER_STATE_PENDING
	}
	return clientpb.RecoverState_RECOVER_STATE_SKIPPED
}

// streamRecoveries replays every recover=true channel of one request through
// the shared Replayer in request order. The caller has already sent the bare
// Connected / SubscribeAck; this method only streams per-channel replay
// publications followed by exactly one RecoverComplete each (§4.2).
func (n *Node) streamRecoveries(ctx context.Context, c *Session, in *clientpb.InboundMessage, subs []*clientpb.Subscription, snapshot *ClusterSessionSnapshot, path string) {
	quota := newRecoverQuota()
	for _, sub := range subs {
		if sub == nil || !sub.GetRecover() {
			continue
		}
		n.recoverSubscription(ctx, c, in, sub, snapshot, quota, path)
	}
}

// recoverSubscription recovers history for one exact subscription on behalf of
// a Connect or Subscribe request and streams it out: every replayed
// publication (each its own outbound frame, replay=true) is written through
// the session's Send before the single RecoverComplete for the channel lands.
// snapshot != nil marks a session resume: the checkpoint is max(S, H, C) over
// the values that exist (S = snapshot ChannelOffsets, H = FlushedOffsets from
// the offsets HASH, C = the client cursor — S1M-13), and a channel where all
// three are absent is skipped (never replayed from the beginning) unless the
// client asked for a fresh start. The quota is decremented once publications
// are delivered, so a single request shares the MaxRecoveredPublications cap
// across all of its channels. A recovery failure never unsubscribes the
// channel (KD-9).
func (n *Node) recoverSubscription(
	ctx context.Context,
	c *Session,
	in *clientpb.InboundMessage,
	sub *clientpb.Subscription,
	snapshot *ClusterSessionSnapshot, // nil = 非 resume
	quota *recoverQuota,
	path string,
) ChannelRecovery {
	currentEpoch := n.streamEpoch()
	resume := snapshot != nil

	if sub == nil || sub.Channel == "" {
		// Defensive: callers only pass valid subscriptions; an empty channel
		// must never reach History.
		res := ChannelRecovery{Status: RecoverSkipped, Epoch: currentEpoch}
		if sub != nil {
			res.Channel = sub.Channel
			if sub.Recover {
				res.Err = errors.New("recovery skipped: empty channel")
			}
		}
		return n.finishRecovery(ctx, c, in, res, path)
	}

	res := ChannelRecovery{Channel: sub.Channel, Epoch: currentEpoch}

	// §4.1 cursor and sinceOffset. skip is non-empty exactly when History must
	// not be called (wildcard / policy / no cursor and no server record).
	cursor, cursorSet, epochReset, sinceOffset, cursorSkip := n.recoveryCursor(currentEpoch, sub, snapshot, resume, c)
	skip := n.recoverySkip(currentEpoch, sub, snapshot, c)
	if skip == "" && cursorSkip != "" {
		// The pre-History gates (recoverySkip) are the authority; recoveryCursor
		// returns skip details only for cases those gates already cover, so
		// this arm is defensive.
		skip = cursorSkip
	}
	// B1 §7.3: the pre-replay checkpoint is the recovery starting point and
	// the conservative echo when a gap makes continuity unproven.
	res.preReplayOffset, res.preReplaySet = cursor, cursorSet
	res.Offset, res.OffsetSet = cursor, cursorSet

	if skip != "" {
		res.Status = RecoverSkipped
		if sub.Recover {
			res.Err = fmt.Errorf("recovery skipped: %s", skip)
		}
		return n.finishRecovery(ctx, c, in, res, path)
	}

	// §5.3 limit and quota: the request-level cap wins over the policy cap
	// wins over the global default.
	pol := n.ChannelPolicy(sub.Channel)
	limit := MaxRecoveredPublications
	if pol.RecoverLimit > 0 && pol.RecoverLimit < limit {
		limit = pol.RecoverLimit
	}
	if quota.remaining < limit {
		limit = quota.remaining
	}
	if limit < 0 {
		limit = 0
	}

	if limit == 0 {
		// Quota exhausted: no History call, the channel is truncated with an
		// empty batch so the client can catch up with a later request.
		res.Status = RecoverTruncated
		return n.finishRecovery(ctx, c, in, res, path)
	}

	historyPage, err := n.broker.History(sub.Channel, sinceOffset, limit)
	if err != nil {
		// The subscription is already committed and must not be rolled back:
		// a history hiccup must not prevent the client from entering the
		// channel (KD-9). Surface the failure in RecoverComplete.error.
		res.Status = RecoverFailed
		res.Err = err
		return n.finishRecovery(ctx, c, in, res, path)
	}

	historyPubs := historyPage.Pubs()
	// B1 §7.3 lastWritten: only a Send that returned nil advances it (a
	// failed send breaks the loop without moving the checkpoint).
	for _, pub := range historyPubs {
		out := MakeOutboundMessage(in, func(o *clientpb.OutboundMessage) {
			o.Envelope = &clientpb.OutboundMessage_Publication{
				Publication: publicationToClient(sub.Channel, pub, true),
			}
		})
		// S1M-14 (design §3.3:288): every replayed publication draws one
		// token from the node-level shared replay budget
		// (cluster.resume_replay_rate) before its Send; a replay that cannot
		// get budget blocks here, inside its own resume slot. The
		// MaxRecoveredPublications per-request cap above is unchanged, and
		// with the budget disabled the acquisition is skipped entirely. A
		// cancelled context aborts the loop like a failed Send would — the
		// three-value checkpoint model below is untouched (nothing was
		// written, so the conservative pre-replay echo holds).
		if limiter := n.resumeReplayLimiter; limiter != nil {
			if err := limiter.Wait(ctx); err != nil {
				log.WarnContext(ctx, "replay budget wait aborted", err, "channel", sub.Channel)
				break
			}
		}
		if err := c.Send(ctx, out); err != nil {
			// The write queue is failing (slow consumer / closed attachment):
			// abort the replay loop. The RecoverComplete still goes through the
			// Control lane so per-channel completion semantics hold best-effort.
			log.WarnContext(ctx, "replay send failed", err, "channel", sub.Channel)
			break
		}
		res.lastWritten, res.lastWrittenSet = pub.Offset, true
		quota.remaining--
		res.pubCount++
	}

	gap := historyPage != nil && historyPage.Gap
	res.gap = gap
	res.gapReason = gapReasonV2(historyPage.GapReason)
	if epochReset {
		// An epoch reset is itself a gap (B1 §7.3): the safeCheckpoint below
		// must treat continuity as unproven.
		gap = true
		res.gap = true
		res.gapReason = sharedv2.GapReason_GAP_REASON_EPOCH_RESET
	}
	if gap {
		n.observeRecoveryGap(historyPage.GapReason)
	}

	// B1 §7.3 safeCheckpoint (= the echoed RecoverComplete.position):
	//   - a FULL batch echoes lastWritten so the client's next page
	//     progresses instead of replaying the same range forever;
	//   - a gap (HistoryPage.Gap or an epoch reset) on a non-full batch
	//     echoes the pre-replay checkpoint — continuity past the cursor is
	//     unproven, so the position must not jump over a hole (this includes
	//     the known cross-millisecond false HeadTrimmed positive: echoing the
	//     pre-replay checkpoint is conservative, never unsafe);
	//   - otherwise the last written offset — and when nothing was written
	//     (an empty batch, or a full batch whose every Send failed), the
	//     pre-replay checkpoint: an empty batch echoes the cursor, and an
	//     epoch reset echoes 0/unset.
	if (len(historyPubs) == limit || !gap) && res.lastWrittenSet {
		res.Offset, res.OffsetSet = res.lastWritten, res.lastWrittenSet
	} else {
		res.Offset, res.OffsetSet = res.preReplayOffset, res.preReplaySet
	}

	// Status order (P0-3): a full batch wins over RecoverEpochReset. An
	// epoch reset that filled the batch leaves the rest of the new
	// generation unreplayed, and the client must see truncated so it can
	// page from the echoed position; the epoch reset itself still surfaces
	// on the wire via gap_reason=GAP_REASON_EPOCH_RESET.
	if len(historyPubs) == limit {
		// Conservative: a full batch means the broker may have more.
		res.Status = RecoverTruncated
	} else if epochReset {
		res.Status = RecoverEpochReset
	} else if gap && len(historyPubs) == 0 {
		// A gap with an empty batch means the client's cursor cannot be
		// proven covered: never claim RecoverOK (that would be "pretending
		// to have caught up"). Report truncated and echo the cursor so the
		// client can fall back or retry.
		res.Status = RecoverTruncated
	} else {
		res.Status = RecoverOK
	}
	return n.finishRecovery(ctx, c, in, res, path)
}

// recoveryCursor computes the authoritative pre-replay cursor for one channel
// plus the History sinceOffset §4.1. It returns:
//
//	skip != ""      History must not be called (report RecoverSkipped).
//	cursor/curSet   the authoritative echo position.
//	epochReset      the offsets were invalidated by an epoch change: recover
//	                from the beginning.
//
// Only two conditions mean "from the start": sub.Fresh == true, or a stale
// history generation (snapshot epoch or cursor epoch differing from the
// broker epoch, both known). offset 0 alone never means from the start.
//
// S1M-13 (design §3.2:245-263, §10:806): on a resume the checkpoint is
// max(S, H, C) over the values that exist — S = the snapshot's
// ChannelOffsets (the subscribe-time value), H = FlushedOffsets (the offsets
// HASH value from the detach write / periodic flush), C = the client cursor.
// S/H/C all absent → skip. A snapshot miss alone no longer skips: a client
// cursor or a flushed offset is a legal recovery point. No upper bound is
// checked against C — a client-claimed cursor only affects its own replay,
// the same self-inflicted category as fresh=true.
func (n *Node) recoveryCursor(currentEpoch string, sub *clientpb.Subscription, snapshot *ClusterSessionSnapshot, resume bool, c *Session) (cursor uint64, curSet, epochReset bool, sinceOffset uint64, skip string) {
	if sub.GetFresh() {
		// Explicit from the start: ignore cursor.offset and server records.
		return 0, false, false, 0, ""
	}

	if resume {
		if snapshot.BrokerEpoch != "" && currentEpoch != "" && snapshot.BrokerEpoch != currentEpoch {
			// Both epochs are known and differ: the recorded offsets belong
			// to an invalidated history generation, recover from scratch.
			return 0, false, true, 0, ""
		}
		// A cursor tagged with a previous generation's epoch must not slice
		// the new generation either — the same gate the non-resume branch
		// applies, ported to the resume path (S1M-13): an old-generation
		// cursor never switches onto new-generation history, so the whole
		// range replays and the wire reports GAP_REASON_EPOCH_RESET.
		if _, set := offsetFrom(sub.Cursor); set {
			if cursorEpoch := sub.Cursor.GetStreamEpoch(); cursorEpoch != "" && currentEpoch != "" && cursorEpoch != currentEpoch {
				return 0, false, true, 0, ""
			}
		}
		checkpoint, found := resumeCheckpoint(sub, snapshot)
		if !found {
			// S, H and C are all absent: there is no recovery point, and
			// replaying from the beginning could flood 1000 messages on
			// every takeover.
			return 0, false, false, 0, "resume has no server-recorded, flushed or client cursor offset"
		}
		// B1 §7.2 use 1 (S1M-17): the new owner adopts the resume checkpoint
		// into its own hub right at this consumption point, BEFORE any
		// replay — so a snapshot taken after a resume that saw no live or
		// replay write already carries the adopted value (B1 §8.3 "Snapshot
		// adoption") and the next takeover can never lose it. A successful
		// replay merges its higher checkpoint on top through finishRecovery
		// (max-guarded); an epoch reset or a fresh start returns before this
		// line, so invalidated offsets are never adopted. MergeMaxWrittenOffset
		// no-ops for wildcards and for channels whose local registration
		// failed (no subscription is created).
		n.hub.MergeMaxWrittenOffset(sub.Channel, c, checkpoint)
		return checkpoint, true, false, checkpoint + 1, ""
	}

	// Non-resume: the client cursor is a hint. A set offset (including 0) is a
	// legal resume point; an unset cursor falls back to the server-recorded
	// delivered offset for this session/channel, or skips to avoid flooding the
	// full history on every re-subscribe.
	if offset, set := offsetFrom(sub.Cursor); set {
		// An epoch-tagged cursor from a previous history generation must not
		// be applied to the new generation's offsets: offsets are re-numbered
		// per generation, so the old cursor slices the new history at an
		// arbitrary point while the wire reports a clean catch-up (P0-3). The
		// Server API path rejects such positions outright and the resume path
		// restarts from scratch; this path does the same. A cursor with no
		// epoch (legacy client) keeps the hint semantics.
		if cursorEpoch := sub.Cursor.GetStreamEpoch(); cursorEpoch != "" && currentEpoch != "" && cursorEpoch != currentEpoch {
			return 0, false, true, 0, ""
		}
		return offset, true, false, offset + 1, ""
	}
	if delivered := n.deliveredOffset(c, sub.Channel); delivered > 0 {
		return delivered, true, false, delivered + 1, ""
	}
	return 0, false, false, 0, "no cursor and no server-recorded delivered offset"
}

// resumeCheckpoint computes the S1M-13 resume checkpoint max(S, H, C) over
// the values that exist for one channel: S = snapshot.ChannelOffsets (the
// subscription-change value), H = snapshot.FlushedOffsets (the detach write
// / periodic flush value), C = the client cursor offset (a set offset counts
// even when 0, mirroring the non-resume hint semantics). found=false means
// all three are absent → the resume is skipped.
func resumeCheckpoint(sub *clientpb.Subscription, snapshot *ClusterSessionSnapshot) (checkpoint uint64, found bool) {
	if s, ok := snapshot.ChannelOffsets[sub.Channel]; ok {
		checkpoint, found = s, true
	}
	if h, ok := snapshot.FlushedOffsets[sub.Channel]; ok {
		if !found || h > checkpoint {
			checkpoint = h
		}
		found = true
	}
	if c, set := offsetFrom(sub.Cursor); set {
		if !found || c > checkpoint {
			checkpoint = c
		}
		found = true
	}
	return checkpoint, found
}

// recoverySkip merges the pre-History skip gates (§5.1): the wildcard /
// channel-policy / resume-checkpoint gates plus the non-resume cursor gate.
// Only a gate order that skips BEFORE History may skip; everything else
// streams. The resume gate is the same predicate recoveryCursor applies
// (S1M-13: skip only when S, H and C are ALL absent — never replay a resume
// from the beginning).
func (n *Node) recoverySkip(currentEpoch string, sub *clientpb.Subscription, snapshot *ClusterSessionSnapshot, c *Session) string {
	if !sub.Recover {
		return "recover not requested"
	}
	if topics.IsWildcard(sub.Channel) {
		return "wildcard channels have no history"
	}
	pol := n.ChannelPolicy(sub.Channel)
	if !pol.Recover || !pol.History || pol.TransientOnly {
		return "channel policy denies recovery"
	}
	if snapshot != nil {
		if sub.GetFresh() {
			// An explicit fresh start always runs History, snapshot or not.
			return ""
		}
		if _, ok := snapshot.ChannelOffsets[sub.Channel]; ok {
			return ""
		}
		if _, ok := snapshot.FlushedOffsets[sub.Channel]; ok {
			return ""
		}
		if _, set := offsetFrom(sub.Cursor); set {
			return ""
		}
		return "resume has no server-recorded, flushed or client cursor offset"
	}
	// Non-resume, fresh, recover=true: History always runs.
	if sub.GetFresh() {
		return ""
	}
	// Non-resume with a cursor: History always runs.
	if _, set := offsetFrom(sub.Cursor); set {
		return ""
	}
	// No hint: fall back to the server-recorded delivered offset; without one
	// the channel is skipped.
	if delivered := n.deliveredOffset(c, sub.Channel); delivered > 0 {
		return ""
	}
	return "no cursor and no server-recorded delivered offset"
}

// deliveredOffset returns the last offset successfully delivered to session c
// on exact channel ch, tracked by the hub during live broadcast (0 when
// nothing was delivered, or ch is a wildcard pattern).
func (n *Node) deliveredOffset(c *Session, ch string) uint64 {
	if c == nil {
		return 0
	}
	if sub, ok := n.hub.LookupSubscriber(ch, c); ok {
		return sub.DeliveredOffset
	}
	return 0
}

// gapReasonV2 maps the internal HistoryGapReason to the client-wire GapReason.
func gapReasonV2(reason HistoryGapReason) sharedv2.GapReason {
	switch reason {
	case HistoryGapHeadTrimmed:
		return sharedv2.GapReason_GAP_REASON_HEAD_TRIMMED
	case HistoryGapEmptyExpired:
		return sharedv2.GapReason_GAP_REASON_EMPTY_EXPIRED
	case HistoryGapMiddle:
		return sharedv2.GapReason_GAP_REASON_MIDDLE
	}
	return sharedv2.GapReason_GAP_REASON_NONE
}

// observeRecoveryGap records the history gap reason metric for one channel
// recovery attempt.
func (n *Node) observeRecoveryGap(reason HistoryGapReason) {
	if n.metrics == nil {
		return
	}
	label := "unknown"
	switch reason {
	case HistoryGapHeadTrimmed:
		label = "head_trimmed"
	case HistoryGapEmptyExpired:
		label = "empty_expired"
	case HistoryGapMiddle:
		label = "middle"
	}
	n.metrics.RecoveryGapTotal.WithLabelValues(label).Inc()
}

// finishRecovery sends the per-channel RecoverComplete and records the
// metrics and log line for one recovery attempt (§4.2: every recover=true
// channel ends with exactly one RecoverComplete).
func (n *Node) finishRecovery(ctx context.Context, c *Session, in *clientpb.InboundMessage, res ChannelRecovery, path string) ChannelRecovery {
	// B1 §7.2/§7.3 (S1M-17): the recovery checkpoint is merged into the hub
	// exactly once, here at the closing point — the same value the
	// RecoverComplete below echoes (res.Offset, B1 §7.3 safeCheckpoint). The
	// replay frames themselves carry no backfill fields (they ride the
	// blocking Send), so a gap can never leak a per-frame merge across an
	// unproven hole: with a gap the echo stays at the pre-replay checkpoint
	// and the hub follows it. The MergeMaxWrittenOffset guards (offset>0,
	// exact channel, live subscription, max) make skipped, wildcard and
	// already-removed channels no-ops.
	if res.OffsetSet {
		n.hub.MergeMaxWrittenOffset(res.Channel, c, res.Offset)
	}
	if c != nil {
		complete := &clientpb.RecoverComplete{
			Channel:   res.Channel,
			Position:  shared.PositionFrom(res.Epoch, res.Offset, res.OffsetSet),
			Truncated: res.Status == RecoverTruncated,
			Gap:       res.gap,
			GapReason: res.gapReason,
		}
		switch res.Status {
		case RecoverFailed:
			complete.Error = &sharedv2.Error{
				Code:    "RECOVER_FAILED",
				Type:    "recover_error",
				Message: res.Err.Error(),
			}
		case RecoverSkipped:
			if res.Err != nil {
				complete.Error = &sharedv2.Error{
					Code:    "RECOVER_SKIPPED",
					Type:    "recover_error",
					Message: res.Err.Error(),
				}
			}
		}
		_ = c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_RecoverComplete{RecoverComplete: complete}
		}))
	}

	if n.metrics != nil {
		result := "ok"
		switch res.Status {
		case RecoverSkipped:
			result = "skipped"
		case RecoverTruncated:
			result = "truncated"
		case RecoverFailed:
			result = "failed"
		case RecoverEpochReset:
			// An epoch reset landing in "ok" made recovery_total report a
			// clean catch-up for a recovery whose wire frame said
			// gap=true/GAP_REASON_EPOCH_RESET (P0-3): give it its own label.
			result = "epoch_reset"
		}
		n.metrics.RecoveryTotal.WithLabelValues(path, result).Inc()
		n.metrics.RecoveryPublications.WithLabelValues(path).Observe(float64(res.pubCount))
		if res.Status == RecoverTruncated {
			n.metrics.RecoveryTruncatedTotal.WithLabelValues(path).Inc()
		}
	}

	fields := []any{
		"channel", res.Channel,
		"status", res.Status.String(),
		"count", res.pubCount,
		"truncated", res.Status == RecoverTruncated,
	}
	// B1 §7.3: lastWritten is diagnostics-only (never echoed across a gap),
	// so it lands in the log line but never in the RecoverComplete position
	// when a gap holds the echo back at the pre-replay checkpoint.
	if res.lastWrittenSet {
		fields = append(fields, "last_written", res.lastWritten, "position", res.Offset, "position_set", res.OffsetSet)
	}
	if res.Err != nil {
		fields = append(fields, "error", res.Err)
	}
	if res.Status == RecoverTruncated || res.Status == RecoverFailed {
		log.WarnContext(ctx, "channel recovery finished", fields...)
	} else {
		log.DebugContext(ctx, "channel recovery finished", fields...)
	}
	return res
}

// publicationToClient converts one broker publication into the client
// protocol Publication envelope (v2, one message per frame). Replay delivery
// sets replay=true. Realtime delivery and recovery share the stable
// channel-offset message ID so clients can deduplicate.
func publicationToClient(channel string, pub *Publication, replay bool) *clientpb.Publication {
	return &clientpb.Publication{
		Messages: []*clientpb.Message{
			{
				Id:       publicationID(channel, pub.Offset),
				Channel:  channel,
				Position: shared.PositionFrom(pub.Epoch, pub.Offset, true),
				Payload:  pub.PayloadProtoV2(),
				Metadata: func() *sharedv2.Metadata {
					if len(pub.Metadata) == 0 {
						return nil
					}
					return &sharedv2.Metadata{Entries: pub.Metadata}
				}(),
				Replay: replay,
			},
		},
	}
}
