package session

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/stream"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// --- PRR-13 exclude_self: fan-out filtering and checkpoint semantics ---

// TestPRR13_ExcludeSelf_PublisherNotEchoed_OthersReceive pins P2-13: with
// exclude_self the publishing session's subscriber entry is skipped on the
// live fan-out while the other subscriber receives the message, and the
// publisher's delivered checkpoint (the resume seed) advances past the
// excluded offset so a resume never replays it back.
func TestPRR13_ExcludeSelf_PublisherNotEchoed_OthersReceive(t *testing.T) {
	rt := newFakeRuntime()
	h := rt.hub

	pubTransport := &mockTransport{}
	otherTransport := &mockTransport{}
	publisher := newTestClientOnRuntime(t, rt, "session-pub", "user-pub", pubTransport)
	other := newTestClientOnRuntime(t, rt, "session-other", "user-other", otherTransport)
	_, _ = h.AddSub("acme:chat", Subscriber{Session: publisher})
	_, _ = h.AddSub("acme:chat", Subscriber{Session: other})

	require.NoError(t, h.BroadcastPublication("acme:chat", &Publication{
		Channel: "acme:chat",
		Offset:  7,
		Payload: []byte("hello"),
		Epoch:   "ep-1",
		ClientInfo: &stream.ClientInfo{
			UserID:    "user-pub",
			ClientID:  "client-pub",
			SessionID: "session-pub",
		},
		ExcludeSelf: true,
	}))

	waitForTransportMessages(t, 1, otherTransport)
	require.Equal(t, 1, otherTransport.getMessageCount(), "the other subscriber must receive the excluded-for-publisher message")
	var out clientpb.OutboundMessage
	require.NoError(t, JSONMarshaler{}.Unmarshal(otherTransport.getMessage(0), &out))
	require.Len(t, out.GetPublication().GetMessages(), 1)
	assert.Equal(t, publicationID("acme:chat", 7), out.GetPublication().GetMessages()[0].Id)

	// The publisher's writer may still be draining earlier frames from the
	// connect handshake; the excluded frame must never appear. Wait a beat
	// past the other subscriber's delivery, then assert the absence.
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if pubTransport.getMessageCount() > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	assert.Equal(t, 0, pubTransport.getMessageCount(), "the publishing session must not receive its own excluded publication")

	// Exclusion is delivery semantics, not history semantics: the excluded
	// frame counts as delivered for the publisher, so the checkpoint — the
	// resume/replay seed — advances past the offset immediately (skip
	// enqueue but merge, same entry as the writer backfill).
	sub, ok := h.LookupSubscriber("acme:chat", publisher)
	require.True(t, ok)
	assert.Equal(t, uint64(7), sub.DeliveredOffset,
		"the excluded offset must advance the publisher's delivered checkpoint (resume never replays it)")

	// The other subscriber's checkpoint advances only via the writer
	// backfill of the frame it received.
	require.Eventually(t, func() bool {
		sub, ok := h.LookupSubscriber("acme:chat", other)
		return ok && sub.DeliveredOffset == 7
	}, 2*time.Second, time.Millisecond)
}

// TestPRR13_ExcludeSelf_MixedBatchFiltered pins the mixed-batch rule: a
// batch holding the publisher's own and other publishers' messages gives the
// publisher a filtered frame (own entries dropped, the rest re-framed) while
// uninvolved subscribers receive the full batch, and the publisher's
// checkpoint still lands on the full batch max offset.
func TestPRR13_ExcludeSelf_MixedBatchFiltered(t *testing.T) {
	rt := newFakeRuntime()
	h := rt.hub

	pubTransport := &mockTransport{}
	otherTransport := &mockTransport{}
	plainTransport := &mockTransport{}
	publisher := newTestClientOnRuntime(t, rt, "session-mix-pub", "user-mix-pub", pubTransport)
	other := newTestClientOnRuntime(t, rt, "session-mix-other", "user-mix-other", otherTransport)
	plain := newTestClientOnRuntime(t, rt, "session-mix-plain", "user-mix-plain", plainTransport)
	_, _ = h.AddSub("acme:chat", Subscriber{Session: publisher})
	_, _ = h.AddSub("acme:chat", Subscriber{Session: other})
	_, _ = h.AddSub("acme:chat", Subscriber{Session: plain})

	selfInfo := &stream.ClientInfo{UserID: "user-mix-pub", ClientID: "client-mix-pub", SessionID: "session-mix-pub"}
	otherInfo := &stream.ClientInfo{UserID: "user-mix-other", ClientID: "client-mix-other", SessionID: "session-mix-other"}
	pubs := []*Publication{
		{Channel: "acme:chat", Offset: 1, Payload: []byte("mine"), ClientInfo: selfInfo, ExcludeSelf: true},
		{Channel: "acme:chat", Offset: 2, Payload: []byte("theirs"), ClientInfo: otherInfo, ExcludeSelf: true},
		{Channel: "acme:chat", Offset: 3, Payload: []byte("server"), ClientInfo: nil},
	}
	require.NoError(t, h.BroadcastPublications("acme:chat", pubs))

	waitForTransportMessages(t, 1, pubTransport, otherTransport, plainTransport)

	var pubFrame clientpb.OutboundMessage
	require.Equal(t, 1, pubTransport.getMessageCount(), "the publisher must receive exactly one (filtered) frame")
	require.NoError(t, JSONMarshaler{}.Unmarshal(pubTransport.getMessage(0), &pubFrame))
	msgs := pubFrame.GetPublication().GetMessages()
	require.Len(t, msgs, 2, "the publisher's own entry must be filtered out of the frame")
	assert.Equal(t, publicationID("acme:chat", 2), msgs[0].Id)
	assert.Equal(t, publicationID("acme:chat", 3), msgs[1].Id)

	// other excluded its own pub2: a second exclusion set, so its filtered
	// frame is [pub1, pub3] — the per-set cache must not serve the
	// publisher's filtered envelope here.
	var otherFrame clientpb.OutboundMessage
	require.NoError(t, JSONMarshaler{}.Unmarshal(otherTransport.getMessage(0), &otherFrame))
	msgs = otherFrame.GetPublication().GetMessages()
	require.Len(t, msgs, 2)
	assert.Equal(t, publicationID("acme:chat", 1), msgs[0].Id)
	assert.Equal(t, publicationID("acme:chat", 3), msgs[1].Id)

	// A subscriber with no exclusion receives the whole batch.
	var plainFrame clientpb.OutboundMessage
	require.NoError(t, JSONMarshaler{}.Unmarshal(plainTransport.getMessage(0), &plainFrame))
	msgs = plainFrame.GetPublication().GetMessages()
	require.Len(t, msgs, 3, "a subscriber with no exclusion must receive the whole batch")

	// Both filtered-out and written offsets count as delivered for the
	// publisher: the writer backfills the FULL batch max offset for the
	// filtered frame.
	sub, ok := h.LookupSubscriber("acme:chat", publisher)
	require.True(t, ok)
	assert.Equal(t, uint64(3), sub.DeliveredOffset,
		"the excluded offsets must ride the checkpoint with the written ones")
}

// TestPRR13_ExcludeSelf_FullBatchSkipped checks the filtered-empty rule: when
// every publication in a batch is the publisher's own, no frame goes out at
// all — and the checkpoint still advances to the batch max.
func TestPRR13_ExcludeSelf_FullBatchSkipped(t *testing.T) {
	rt := newFakeRuntime()
	h := rt.hub

	pubTransport := &mockTransport{}
	otherTransport := &mockTransport{}
	publisher := newTestClientOnRuntime(t, rt, "session-full-pub", "user-full-pub", pubTransport)
	other := newTestClientOnRuntime(t, rt, "session-full-other", "user-full-other", otherTransport)
	_, _ = h.AddSub("acme:chat", Subscriber{Session: publisher})
	_, _ = h.AddSub("acme:chat", Subscriber{Session: other})

	selfInfo := &stream.ClientInfo{UserID: "user-full-pub", ClientID: "client-full-pub", SessionID: "session-full-pub"}
	pubs := []*Publication{
		{Channel: "acme:chat", Offset: 1, Payload: []byte("mine-1"), ClientInfo: selfInfo, ExcludeSelf: true},
		{Channel: "acme:chat", Offset: 2, Payload: []byte("mine-2"), ClientInfo: selfInfo, ExcludeSelf: true},
	}
	require.NoError(t, h.BroadcastPublications("acme:chat", pubs))

	// The other subscriber receives one batch frame; the publisher receives
	// nothing.
	waitForTransportMessages(t, 1, otherTransport)
	require.Equal(t, 1, otherTransport.getMessageCount())
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if pubTransport.getMessageCount() > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	assert.Equal(t, 0, pubTransport.getMessageCount(), "a fully excluded batch must not enqueue any frame")

	sub, ok := h.LookupSubscriber("acme:chat", publisher)
	require.True(t, ok)
	assert.Equal(t, uint64(2), sub.DeliveredOffset,
		"the skipped batch must still advance the publisher's checkpoint to the batch max")
}

// --- PRR-13 idempotency_key: session-layer contract ---

// idempotencyDedupRuntime mirrors the broker-level (channel, key) window on
// top of the fake runtime so the session-layer audit test can assert the
// full contract: one publish per key inside the window, the ack echoing the
// first publication's position, and a fresh publish after the window. The
// clock is injected so the test can expire the window without waiting out
// the real two minutes.
type idempotencyDedupRuntime struct {
	*fakeRuntime
	mu         sync.Mutex
	window     time.Duration
	clock      time.Time
	entries    map[string]idempotencyTestEntry
	nextOffset uint64

	publishCalls   atomic.Int32
	transientCalls atomic.Int32
}

const idempotencyTestEpoch = "epoch-idempotency-test"

type idempotencyTestEntry struct {
	epoch  string
	offset uint64
	at     time.Time
}

func newIdempotencyDedupRuntime() *idempotencyDedupRuntime {
	return &idempotencyDedupRuntime{
		fakeRuntime: newFakeRuntime(),
		window:      time.Minute,
		clock:       time.Unix(0, 0),
		entries:     make(map[string]idempotencyTestEntry),
		nextOffset:  100,
	}
}

func (r *idempotencyDedupRuntime) advanceClock(d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.clock = r.clock.Add(d)
}

func (r *idempotencyDedupRuntime) PublishForSession(_ context.Context, _ string, _ uint64, ch string, pub *stream.Publication) (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if key := pub.IdempotencyKey; key != "" {
		ek := "p\x00" + ch + "\x00" + key
		if e, ok := r.entries[ek]; ok && e.epoch == idempotencyTestEpoch && r.clock.Sub(e.at) < r.window {
			return e.offset, nil
		}
		// Counted at record time: a deduplicated call is not a publication.
		r.publishCalls.Add(1)
		r.nextOffset++
		r.entries[ek] = idempotencyTestEntry{epoch: idempotencyTestEpoch, offset: r.nextOffset, at: r.clock}
		return r.nextOffset, nil
	}
	r.publishCalls.Add(1)
	r.nextOffset++
	return r.nextOffset, nil
}

func (r *idempotencyDedupRuntime) PublishTransientForSession(_ context.Context, _ string, _ uint64, ch string, pub *stream.Publication) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if key := pub.IdempotencyKey; key != "" {
		ek := "t\x00" + ch + "\x00" + key
		if e, ok := r.entries[ek]; ok && e.epoch == idempotencyTestEpoch && r.clock.Sub(e.at) < r.window {
			return nil
		}
		r.transientCalls.Add(1)
		r.entries[ek] = idempotencyTestEntry{epoch: idempotencyTestEpoch, at: r.clock}
		return nil
	}
	r.transientCalls.Add(1)
	return nil
}

// publishWithKey drives one client publish through the handler.
func publishWithKey(t *testing.T, sess *Session, id, key string, transient bool) {
	t.Helper()
	in := &clientpb.InboundMessage{
		Id: id,
		Envelope: &clientpb.InboundMessage_Publish{Publish: &clientpb.Publish{
			Channel:        "acme:chat",
			Transient:      transient,
			IdempotencyKey: key,
			Payload:        &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "x"}},
		}},
	}
	require.NoError(t, sess.HandleMessage(context.Background(), in))
}

// publishAcks returns the PublishAck envelopes among the transport writes, in
// write order.
func publishAcks(t *testing.T, tr *scriptedTransport) []*clientpb.PublishAck {
	t.Helper()
	var acks []*clientpb.PublishAck
	for i := 0; i < tr.writeCount(); i++ {
		env := tr.writeEnvelope(i)
		if ack := env.GetPublishAck(); ack != nil {
			acks = append(acks, ack)
		}
	}
	return acks
}

func TestPRR13_IdempotencyKey_SameKeyDeduped_NewKeyFresh_WindowExpires(t *testing.T) {
	for _, transient := range []bool{false, true} {
		name := map[bool]string{false: "persistent", true: "transient"}[transient]
		t.Run(name, func(t *testing.T) {
			rt := newIdempotencyDedupRuntime()
			transport := newScriptedTransport()
			transport.unblock()

			sess, _, err := NewClient(context.Background(), rt, transport, JSONMarshaler{})
			require.NoError(t, err)
			sess.ForceTestIDs("sess-prr13-idem", "user-1", "client-1")
			sess.SetNamespaceForTest("acme")
			require.NoError(t, rt.AddClient(sess))

			// First publish with the key: recorded.
			publishWithKey(t, sess, "idem-1", "same-idempotency-key", transient)
			require.Eventually(t, func() bool {
				return len(publishAcks(t, transport)) >= 1
			}, 2*time.Second, time.Millisecond)
			require.Equal(t, int32(1), rt.publishCalls.Load()+rt.transientCalls.Load(),
				"the first publish with the key must reach the broker once")

			// Same key inside the window: deduplicated — one publish total,
			// and the ack echoes the FIRST publication's position.
			publishWithKey(t, sess, "idem-2", "same-idempotency-key", transient)
			require.Eventually(t, func() bool {
				return len(publishAcks(t, transport)) >= 2
			}, 2*time.Second, time.Millisecond)
			require.Equal(t, int32(1), rt.publishCalls.Load()+rt.transientCalls.Load(),
				"the duplicate publish must be suppressed before the broker")

			acks := publishAcks(t, transport)
			if transient {
				assert.Nil(t, acks[0].GetPosition().Offset, "transient acks carry no offset")
				assert.Nil(t, acks[1].GetPosition().Offset, "the duplicate transient ack carries no offset either")
				assert.Equal(t, acks[0].GetPosition().GetStreamEpoch(), acks[1].GetPosition().GetStreamEpoch())
			} else {
				require.NotNil(t, acks[0].GetPosition().Offset, "persistent acks carry the offset")
				require.NotNil(t, acks[1].GetPosition().Offset)
				assert.Equal(t, *acks[0].GetPosition().Offset, *acks[1].GetPosition().Offset,
					"the duplicate's ack position must be the FIRST publication's position")
			}

			// A different key publishes normally.
			publishWithKey(t, sess, "idem-3", "another-key", transient)
			require.Eventually(t, func() bool {
				return len(publishAcks(t, transport)) >= 3
			}, 2*time.Second, time.Millisecond)
			require.Equal(t, int32(2), rt.publishCalls.Load()+rt.transientCalls.Load(),
				"a different key must not be deduplicated against the first")

			// Window expiry (injected clock): the same key publishes again.
			rt.advanceClock(2 * rt.window)
			publishWithKey(t, sess, "idem-4", "same-idempotency-key", transient)
			require.Eventually(t, func() bool {
				return len(publishAcks(t, transport)) >= 4
			}, 2*time.Second, time.Millisecond)
			require.Equal(t, int32(3), rt.publishCalls.Load()+rt.transientCalls.Load(),
				"after the window expired the same key must publish again")
		})
	}
}

// TestPRR13_IdempotencyKey_TooLongRejected pins the wire limit: a key over
// 128 bytes is a BAD_REQUEST request_error envelope, the connection stays
// up, and nothing reaches the broker.
func TestPRR13_IdempotencyKey_TooLongRejected(t *testing.T) {
	rt := newIdempotencyDedupRuntime()
	transport := newScriptedTransport()
	transport.unblock()

	sess, _, err := NewClient(context.Background(), rt, transport, JSONMarshaler{})
	require.NoError(t, err)
	sess.ForceTestIDs("sess-prr13-idem-long", "user-1", "client-1")
	sess.SetNamespaceForTest("acme")
	require.NoError(t, rt.AddClient(sess))

	publishWithKey(t, sess, "idem-long", strings.Repeat("k", maxIdempotencyKeyLen+1), false)

	require.Eventually(t, func() bool {
		for i := 0; i < transport.writeCount(); i++ {
			if env := transport.writeEnvelope(i); env.GetError() != nil {
				return true
			}
		}
		return false
	}, 2*time.Second, time.Millisecond, "the rejection must surface as an error envelope")

	var errEnvelope *sharedv2.Error
	for i := 0; i < transport.writeCount(); i++ {
		if env := transport.writeEnvelope(i); env.GetError() != nil {
			errEnvelope = env.GetError()
		}
	}
	require.NotNil(t, errEnvelope)
	assert.Equal(t, "BAD_REQUEST", errEnvelope.GetCode())
	assert.Equal(t, "request_error", errEnvelope.GetType())
	assert.Empty(t, rt.publishedPublications(), "nothing must reach the broker")
	assert.Equal(t, SessionAttached, sess.State(), "the key-length rejection must not disconnect")
}
