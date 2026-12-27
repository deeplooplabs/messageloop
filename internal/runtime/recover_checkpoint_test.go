package runtime

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// checkpointCase is one cell of the S/H/C matrix (S1M-13 §6, design §7:731):
// the snapshot offset (S), the flushed offsets HASH entry (H) and the client
// cursor (C) each present or absent.
type checkpointCase struct {
	name string
	s    *uint64 // snapshot.ChannelOffsets entry (nil = absent)
	h    *uint64 // snapshot.FlushedOffsets entry (nil = absent)
	c    *uint64 // client cursor offset (nil = cursor unset)
	// wantCheckpoint is the expected max(S,H,C) value; valid only when
	// wantSkip is false.
	wantCheckpoint uint64
	// wantSkip pins the "S、H、C 皆缺才 skip" rule: exactly one cell skips.
	wantSkip bool
}

func offsetPtr(v uint64) *uint64 { return &v }

func checkpointMatrix() []checkpointCase {
	return []checkpointCase{
		{name: "S_absent_H_absent_C_absent", wantSkip: true},
		{name: "S5_H_absent_C_absent", s: offsetPtr(5), wantCheckpoint: 5},
		{name: "S_absent_H7_C_absent", h: offsetPtr(7), wantCheckpoint: 7},
		{name: "S_absent_H_absent_C3", c: offsetPtr(3), wantCheckpoint: 3},
		{name: "S5_H7_C_absent", s: offsetPtr(5), h: offsetPtr(7), wantCheckpoint: 7},
		{name: "S5_H_absent_C3", s: offsetPtr(5), c: offsetPtr(3), wantCheckpoint: 5},
		{name: "S_absent_H7_C3", h: offsetPtr(7), c: offsetPtr(3), wantCheckpoint: 7},
		{name: "S5_H7_C3", s: offsetPtr(5), h: offsetPtr(7), c: offsetPtr(3), wantCheckpoint: 7},
	}
}

func (tc checkpointCase) snapshot() *ClusterSessionSnapshot {
	snapshot := &ClusterSessionSnapshot{
		SessionID:   "sess-ckpt",
		BrokerEpoch: "v2",
	}
	if tc.s != nil {
		snapshot.ChannelOffsets = map[string]uint64{"ckpt.ch": *tc.s}
	}
	if tc.h != nil {
		snapshot.FlushedOffsets = map[string]uint64{"ckpt.ch": *tc.h}
	}
	return snapshot
}

func (tc checkpointCase) subscription() *clientpb.Subscription {
	sub := &clientpb.Subscription{Channel: "ckpt.ch", Recover: true}
	if tc.c != nil {
		sub.Cursor = cursorOf("v2", *tc.c)
	}
	return sub
}

// staleCursor is a client cursor tagged with a previous history generation.
func staleCursor() *sharedv2.Position { return cursorOf("v1", 3) }

// TestRecoveryCursor_ResumeCheckpointMaxSHC walks the full 8-combination
// S/H/C matrix with consistent epochs: the checkpoint is max over the values
// that exist, and exactly the all-absent cell skips.
func TestRecoveryCursor_ResumeCheckpointMaxSHC(t *testing.T) {
	node := NewNode(nil)
	for _, tc := range checkpointMatrix() {
		t.Run(tc.name, func(t *testing.T) {
			sub := tc.subscription()
			cursor, cursorSet, epochReset, since, mode, skip := node.recoveryCursor("v2", sub, tc.snapshot(), true, nil)
			if tc.wantSkip {
				assert.Empty(t, cursor, "a skipped resume must not echo an offset")
				assert.False(t, cursorSet)
				assert.False(t, epochReset)
				assert.NotEmpty(t, skip, "the all-absent cell must skip")
				assert.NotEmpty(t, node.recoverySkip("v2", sub, tc.snapshot(), nil),
					"recoverySkip must agree with recoveryCursor (skip 谓词同源)")
				return
			}
			assert.False(t, epochReset)
			assert.Empty(t, skip, "any existing value must resume, not skip")
			assert.True(t, cursorSet, "the checkpoint echo must be set")
			assert.Equal(t, tc.wantCheckpoint, cursor, "checkpoint = max(S,H,C 中存在者)")
			assert.Equal(t, tc.wantCheckpoint+1, since, "since = checkpoint+1")
			assert.Equal(t, replayModePosition, mode, "a resume checkpoint is a position-mode replay")
			assert.Empty(t, node.recoverySkip("v2", sub, tc.snapshot(), nil))
		})
	}
}

// TestRecoveryCursor_ResumeSetZeroCursorCounts pins the C-presence rule: an
// explicitly-set offset of 0 is a legal recovery point (the non-resume hint
// semantics), so S=5 with C=0 keeps checkpoint 5, and C=0 alone resumes from
// 1 instead of skipping.
func TestRecoveryCursor_ResumeSetZeroCursorCounts(t *testing.T) {
	node := NewNode(nil)
	snapshot := &ClusterSessionSnapshot{
		SessionID:      "sess-ckpt",
		BrokerEpoch:    "v2",
		ChannelOffsets: map[string]uint64{"ckpt.ch": 5},
	}
	sub := &clientpb.Subscription{Channel: "ckpt.ch", Recover: true, Cursor: cursorOf("v2", 0)}
	cursor, cursorSet, epochReset, _, _, skip := node.recoveryCursor("v2", sub, snapshot, true, nil)
	assert.False(t, epochReset)
	assert.Empty(t, skip)
	assert.True(t, cursorSet)
	assert.Equal(t, uint64(5), cursor, "max(S=5, C=0) = 5")

	snapshot = &ClusterSessionSnapshot{SessionID: "sess-ckpt", BrokerEpoch: "v2"}
	cursor, cursorSet, epochReset, since, mode, skip := node.recoveryCursor("v2", sub, snapshot, true, nil)
	assert.False(t, epochReset)
	assert.Empty(t, skip, "a set cursor offset counts even when it is 0")
	assert.True(t, cursorSet)
	assert.Equal(t, uint64(0), cursor)
	assert.Equal(t, uint64(1), since, "checkpoint 0 resumes from 1")
	assert.Equal(t, replayModePosition, mode)
}

// TestRecoveryCursor_ResumeEpochMismatchResets walks the matrix with a
// snapshot epoch mismatch: every cell becomes an epoch reset, regardless of
// which values exist.
func TestRecoveryCursor_ResumeEpochMismatchResets(t *testing.T) {
	node := NewNode(nil)
	for _, tc := range checkpointMatrix() {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := tc.snapshot()
			snapshot.BrokerEpoch = "v1" // broker restarted since the snapshot
			cursor, cursorSet, epochReset, _, mode, skip := node.recoveryCursor("v2", tc.subscription(), snapshot, true, nil)
			assert.True(t, epochReset, "a snapshot epoch mismatch must reset every cell")
			assert.Equal(t, replayModePosition, mode, "an epoch reset is still a position-mode replay")
			assert.False(t, cursorSet)
			assert.Zero(t, cursor)
			assert.Empty(t, skip, "an epoch reset streams, it does not skip")
		})
	}
}

// TestRecoveryCursor_ResumeStaleClientCursorEpochResets pins the S1M-13
// ported gate: a resume whose CLIENT cursor carries a previous generation's
// epoch must do a full epoch reset even when S and H are present — an
// old-generation cursor never switches onto new-generation history.
func TestRecoveryCursor_ResumeStaleClientCursorEpochResets(t *testing.T) {
	node := NewNode(nil)

	t.Run("stale_cursor_over_S5_H7", func(t *testing.T) {
		snapshot := &ClusterSessionSnapshot{
			SessionID:      "sess-ckpt",
			BrokerEpoch:    "v2",
			ChannelOffsets: map[string]uint64{"ckpt.ch": 5},
			FlushedOffsets: map[string]uint64{"ckpt.ch": 7},
		}
		sub := &clientpb.Subscription{Channel: "ckpt.ch", Recover: true, Cursor: staleCursor()}
		_, cursorSet, epochReset, _, _, skip := node.recoveryCursor("v2", sub, snapshot, true, nil)
		assert.True(t, epochReset, "an old-generation cursor must reset the whole resume")
		assert.False(t, cursorSet)
		assert.Empty(t, skip)
		assert.Empty(t, node.recoverySkip("v2", sub, snapshot, nil))
	})

	t.Run("stale_cursor_alone", func(t *testing.T) {
		snapshot := &ClusterSessionSnapshot{SessionID: "sess-ckpt", BrokerEpoch: "v2"}
		sub := &clientpb.Subscription{Channel: "ckpt.ch", Recover: true, Cursor: staleCursor()}
		_, _, epochReset, _, _, skip := node.recoveryCursor("v2", sub, snapshot, true, nil)
		assert.True(t, epochReset, "a stale cursor without S/H resets too — it does not skip")
		assert.Empty(t, skip)
	})

	t.Run("epochless_cursor_keeps_max", func(t *testing.T) {
		// A legacy cursor with no epoch tag keeps the hint semantics.
		snapshot := &ClusterSessionSnapshot{
			SessionID:      "sess-ckpt",
			BrokerEpoch:    "v2",
			ChannelOffsets: map[string]uint64{"ckpt.ch": 2},
			FlushedOffsets: map[string]uint64{"ckpt.ch": 4},
		}
		sub := &clientpb.Subscription{Channel: "ckpt.ch", Recover: true, Cursor: cursorOf("", 6)}
		cursor, cursorSet, epochReset, since, mode, skip := node.recoveryCursor("v2", sub, snapshot, true, nil)
		assert.Equal(t, replayModePosition, mode, "a resume checkpoint is a position-mode replay")
		assert.False(t, epochReset)
		assert.Empty(t, skip)
		assert.True(t, cursorSet)
		assert.Equal(t, uint64(6), cursor, "max(S=2, H=4, C=6) = 6")
		assert.Equal(t, uint64(7), since)
	})
}

// gapPageHistoryBroker flags every history page with a gap while still
// serving the wrapped publications: it drives the "gap × full batch" and
// "gap × partial batch" cells of the three-value matrix.
type gapPageHistoryBroker struct {
	*fakeEpochHistoryBroker
}

func (b *gapPageHistoryBroker) History(ch string, sinceOffset uint64, limit int) (*HistoryPage, error) {
	page, err := b.fakeEpochHistoryBroker.History(ch, sinceOffset, limit)
	if page != nil {
		page.Gap = true
		page.GapReason = HistoryGapHeadTrimmed
	}
	return page, err
}

// recoverOn connects a client and recovers one channel through
// recoverSubscription, returning the ChannelRecovery and the RecoverComplete
// the transport captured.
func recoverOn(t *testing.T, node *Node, sub *clientpb.Subscription, snapshot *ClusterSessionSnapshot) (ChannelRecovery, *clientpb.RecoverComplete) {
	t.Helper()
	ctx := context.Background()
	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	sent := transport.getMessageCount()
	res := node.recoverSubscription(ctx, client, &clientpb.InboundMessage{Id: "sub"}, sub, snapshot, newRecoverQuota(), "connect")
	msgs := outboundMessages(t, transport)[sent:]
	completes := recoverCompletes(msgs)
	require.Len(t, completes, 1, "every recover=true channel ends with exactly one RecoverComplete")
	return res, completes[0]
}

// TestRecoverSubscription_ThreeValueMatrix covers the B1 §7.3 echo matrix
// (S1M-13 §6): the echoed RecoverComplete.position is the safeCheckpoint —
//
//	no gap × full batch      → lastWritten (pageable)
//	no gap × partial batch   → lastWritten
//	no gap × empty batch     → pre-replay checkpoint (the cursor echo)
//	gap × full batch         → lastWritten (still pageable)
//	gap × partial batch      → pre-replay checkpoint (B1 §5.4 缺口 2: never
//	                           past an unproven hole — the cross-millisecond
//	                           false HeadTrimmed lands here, conservatively)
//	gap × empty batch        → pre-replay checkpoint
//	epoch reset × partial    → unset (0/unset — the pre-replay checkpoint of
//	                           a reset resume)
func TestRecoverSubscription_ThreeValueMatrix(t *testing.T) {
	const cursor = uint64(2)

	t.Run("no_gap_full_batch_echoes_last_written", func(t *testing.T) {
		node := NewNode(nil)
		node.SetBroker(&fakeEpochHistoryBroker{epoch: "v2", pubs: makeOffsetPubs(1, MaxRecoveredPublications)})
		_ = node.Run(context.Background())
		// Cursor 0 → since 1 → exactly the batch cap: a FULL batch.
		res, complete := recoverOn(t, node,
			&clientpb.Subscription{Channel: "dev:tv.full", Recover: true, Cursor: cursorOf("v2", 0)}, nil)
		assert.Equal(t, RecoverTruncated, res.Status)
		assert.False(t, res.gap)
		assert.True(t, complete.GetTruncated())
		off, set := posOffset(complete.GetPosition())
		assert.True(t, set)
		assert.Equal(t, uint64(MaxRecoveredPublications), off, "a full batch echoes lastWritten so paging progresses")
		assert.Equal(t, uint64(MaxRecoveredPublications), res.lastWritten)
	})

	t.Run("no_gap_partial_batch_echoes_last_written", func(t *testing.T) {
		node := NewNode(nil)
		node.SetBroker(&fakeEpochHistoryBroker{epoch: "v2", pubs: makeOffsetPubs(1, 10)})
		_ = node.Run(context.Background())
		res, complete := recoverOn(t, node,
			&clientpb.Subscription{Channel: "dev:tv.partial", Recover: true, Cursor: cursorOf("v2", cursor)}, nil)
		assert.Equal(t, RecoverOK, res.Status)
		assert.False(t, complete.GetTruncated())
		off, set := posOffset(complete.GetPosition())
		assert.True(t, set)
		assert.Equal(t, uint64(10), off, "a clean partial replay echoes the last written offset")
	})

	t.Run("gap_full_batch_echoes_last_written", func(t *testing.T) {
		node := NewNode(nil)
		node.SetBroker(&gapPageHistoryBroker{fakeEpochHistoryBroker: &fakeEpochHistoryBroker{epoch: "v2", pubs: makeOffsetPubs(1, MaxRecoveredPublications)}})
		_ = node.Run(context.Background())
		res, complete := recoverOn(t, node,
			&clientpb.Subscription{Channel: "dev:tv.gapfull", Recover: true, Cursor: cursorOf("v2", 0)}, nil)
		assert.Equal(t, RecoverTruncated, res.Status)
		assert.True(t, res.gap)
		assert.True(t, complete.GetGap())
		off, set := posOffset(complete.GetPosition())
		assert.True(t, set)
		assert.Equal(t, uint64(MaxRecoveredPublications), off,
			"even with a gap, a full batch must stay pageable: echo lastWritten")
	})

	t.Run("gap_partial_batch_echoes_pre_replay_checkpoint", func(t *testing.T) {
		// B1 §5.4 缺口 2 (the conservative echo): head trimmed to 6, the
		// client cursor at 2 — five publications ARE written out, but the
		// hole 3..5 is unproven, so the echoed position must stay at the
		// pre-replay checkpoint (2), never jump to 10.
		node := NewNode(nil)
		node.SetBroker(&trimmedHistoryBroker{pubs: recoveryPubs("dev:tv.gap", 6, 10), firstRetained: 6})
		_ = node.Run(context.Background())
		res, complete := recoverOn(t, node,
			&clientpb.Subscription{Channel: "dev:tv.gap", Recover: true, Cursor: cursorOf("v2", cursor)}, nil)
		assert.Equal(t, RecoverOK, res.Status, "a partial batch is not truncated")
		assert.True(t, res.gap)
		assert.Equal(t, sharedv2.GapReason_GAP_REASON_HEAD_TRIMMED, res.gapReason)
		assert.Equal(t, int64(5), int64(res.pubCount), "the publications were still written out")
		off, set := posOffset(complete.GetPosition())
		assert.True(t, set)
		assert.Equal(t, cursor, off, "a gap on a partial batch echoes the pre-replay checkpoint, not lastWritten")
		assert.Equal(t, uint64(10), res.lastWritten, "lastWritten stays diagnostics-only")
	})

	t.Run("gap_empty_batch_echoes_cursor", func(t *testing.T) {
		node := NewNode(nil)
		node.SetBroker(&gapHistoryBroker{reason: HistoryGapEmptyExpired})
		_ = node.Run(context.Background())
		res, complete := recoverOn(t, node,
			&clientpb.Subscription{Channel: "dev:tv.empty", Recover: true, Cursor: cursorOf("v2", cursor)}, nil)
		assert.Equal(t, RecoverTruncated, res.Status)
		assert.True(t, res.gap)
		off, set := posOffset(complete.GetPosition())
		assert.True(t, set)
		assert.Equal(t, cursor, off, "an empty batch (gap or not) echoes the cursor")
		assert.False(t, res.lastWrittenSet)
	})

	t.Run("epoch_reset_partial_batch_echoes_unset", func(t *testing.T) {
		node := NewNode(nil)
		node.SetBroker(&fakeEpochHistoryBroker{epoch: "v2", pubs: makeOffsetPubs(1, 5)})
		_ = node.Run(context.Background())
		sub := &clientpb.Subscription{Channel: "dev:tv.epoch", Recover: true, Cursor: cursorOf("v1", 3)}
		snapshot := &ClusterSessionSnapshot{
			SessionID:      "sess-tv",
			ChannelOffsets: map[string]uint64{"dev:tv.epoch": 3},
			BrokerEpoch:    "v1",
		}
		res, complete := recoverOn(t, node, sub, snapshot)
		assert.Equal(t, RecoverEpochReset, res.Status)
		assert.True(t, complete.GetGap())
		assert.Equal(t, sharedv2.GapReason_GAP_REASON_EPOCH_RESET, complete.GetGapReason())
		off, set := posOffset(complete.GetPosition())
		assert.False(t, set, "an epoch reset echoes 0/unset, not the last written offset")
		assert.Zero(t, off)
		assert.Equal(t, uint64(5), res.lastWritten, "lastWritten is still recorded for diagnostics")
	})
}

// TestRecoverSubscription_ResumeFromFlushedOffset is the resume-wire form of
// the H leg: a synthetic snapshot-only channel whose resume entry carries no
// offset in the snapshot but H = 6 in FlushedOffsets recovers from 7.
func TestRecoverSubscription_ResumeFromFlushedOffset(t *testing.T) {
	snapshot := &ClusterSessionSnapshot{
		SessionID:     "sess-off-resume",
		UserID:        "user-1",
		ClientID:      "client-1",
		Subscriptions: []ClusterSubscriptionSnapshot{{Channel: "dev:off.news"}},
		BrokerEpoch:   "v2",
	}
	// H = 6 arrives through the fused resume read (the fake directory's
	// offsets mirror), exactly like the production offsets HASH path.
	node, _ := remoteResumeTestNodeWithOffsets(t, snapshot, map[string]uint64{"dev:off.news": 6}, recoveryPubs("dev:off.news", 1, 10), "v2")

	// The Connect request does not list off.news and carries no cursor: the
	// snapshot union recovers it from H+1.
	msgs := connectOn(t, node, &capturingTransport{}, &clientpb.Connect{
		Version:   testProtocolVersion,
		ClientId:  "client-1",
		Token:     "t",
		SessionId: "sess-off-resume",
	})
	assert.Equal(t, []uint64{7, 8, 9, 10}, publicationOffsets(replayPublications(msgs)),
		"the flushed offset must drive the resume checkpoint when the snapshot has none")
	completes := recoverCompletes(msgs)
	require.Len(t, completes, 1)
	off, set := posOffset(completes[0].GetPosition())
	assert.True(t, set)
	assert.Equal(t, uint64(10), off)
}
