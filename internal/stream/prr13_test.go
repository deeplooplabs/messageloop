package stream

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// idempotencyCountingHandler counts every publication the broker delivers.
type idempotencyCountingHandler struct {
	count atomic.Int32
}

func (h *idempotencyCountingHandler) handle(ch string, pub *Publication) error {
	h.count.Add(1)
	return nil
}

func newStartedIdempotencyBroker(t *testing.T) (*memoryBroker, *idempotencyCountingHandler, context.CancelFunc) {
	t.Helper()
	b := NewMemoryBroker(MemoryBrokerOptions{}).(*memoryBroker)
	handler := &idempotencyCountingHandler{}
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan error, 1)
	go func() { started <- b.Start(ctx, handler.handle) }()
	<-b.Ready()
	t.Cleanup(func() {
		cancel()
		select {
		case <-started:
		case <-time.After(2 * time.Second):
		}
	})
	return b, handler, cancel
}

// TestMemoryBroker_Idempotency_ProcessLocalWindow pins the memory broker's
// in-process dedup table (PRR-13 §3.2): same (channel, key) publishes once
// inside the window and the duplicate reports the first offset, different
// keys publish independently, transient publications dedup in their own
// key-space, and a fresh broker instance (new epoch, e.g. after restart)
// never reuses a pre-restart entry.
func TestMemoryBroker_Idempotency_ProcessLocalWindow(t *testing.T) {
	b, handler, _ := newStartedIdempotencyBroker(t)
	ch := "idem.mem"
	require.NoError(t, b.Subscribe(ch))
	require.NoError(t, b.Subscribe("idem.other"))

	offset1, dup, err := b.PublishIdempotent(context.Background(), ch, &Publication{Payload: []byte("a"), Kind: PayloadKindText}, "k1", nil)
	require.NoError(t, err)
	require.False(t, dup)
	require.NotZero(t, offset1)

	offset2, dup, err := b.PublishIdempotent(context.Background(), ch, &Publication{Payload: []byte("b"), Kind: PayloadKindText}, "k1", nil)
	require.NoError(t, err)
	require.True(t, dup, "the same key inside the window must dedup")
	require.Equal(t, offset1, offset2, "the duplicate must carry the first publication's offset")
	// Delivery rides the async dispatch shards: wait for the FIRST
	// publication only — the duplicate must never add a delivery.
	require.Eventually(t, func() bool {
		return handler.count.Load() == 1
	}, 2*time.Second, time.Millisecond, "the duplicate must not be delivered again")

	// A different key publishes and delivers.
	offset3, dup, err := b.PublishIdempotent(context.Background(), ch, &Publication{Payload: []byte("c"), Kind: PayloadKindText}, "k2", nil)
	require.NoError(t, err)
	require.False(t, dup)
	require.NotEqual(t, offset1, offset3)
	require.Eventually(t, func() bool {
		return handler.count.Load() == 2
	}, 2*time.Second, time.Millisecond)

	// The same key on a different channel has its own window.
	_, dup, err = b.PublishIdempotent(context.Background(), "idem.other", &Publication{Payload: []byte("d"), Kind: PayloadKindText}, "k1", nil)
	require.NoError(t, err)
	require.False(t, dup, "the window is per (channel, key)")

	// Transient publications dedup in their own key-space and never alias a
	// persistent publication of the same key.
	dup, err = b.PublishTransientIdempotent(context.Background(), ch, &Publication{Payload: []byte("t1"), Kind: PayloadKindText}, "k1", nil)
	require.NoError(t, err)
	require.False(t, dup, "the persistent entry must not suppress a transient publish")
	dup, err = b.PublishTransientIdempotent(context.Background(), ch, &Publication{Payload: []byte("t2"), Kind: PayloadKindText}, "k1", nil)
	require.NoError(t, err)
	require.True(t, dup, "the same transient key inside the window must dedup")

	// A fresh broker instance (a restart: new epoch, fresh table) never
	// reuses the old entry.
	b2, _, _ := newStartedIdempotencyBroker(t)
	_, dup, err = b2.PublishIdempotent(context.Background(), ch, &Publication{Payload: []byte("e"), Kind: PayloadKindText}, "k1", nil)
	require.NoError(t, err)
	require.False(t, dup, "a restarted memory broker must treat every key as fresh")
}

// TestMemoryBroker_Idempotency_WindowExpiry expresses "窗口过期后重新可发布"
// with a shortened window (in-package var override): inside the window the
// key dedups, after expiry it publishes fresh.
func TestMemoryBroker_Idempotency_WindowExpiry(t *testing.T) {
	b, _, _ := newStartedIdempotencyBroker(t)
	require.NoError(t, b.Subscribe("idem.expiry"))

	origWindow := idempotencyWindow
	idempotencyWindow = 40 * time.Millisecond
	t.Cleanup(func() { idempotencyWindow = origWindow })

	ch := "idem.expiry"
	offset1, dup, err := b.PublishIdempotent(context.Background(), ch, &Publication{Payload: []byte("a"), Kind: PayloadKindText}, "kk", nil)
	require.NoError(t, err)
	require.False(t, dup)

	_, dup, err = b.PublishIdempotent(context.Background(), ch, &Publication{Payload: []byte("b"), Kind: PayloadKindText}, "kk", nil)
	require.NoError(t, err)
	require.True(t, dup)

	time.Sleep(60 * time.Millisecond)
	offset3, dup, err := b.PublishIdempotent(context.Background(), ch, &Publication{Payload: []byte("c"), Kind: PayloadKindText}, "kk", nil)
	require.NoError(t, err)
	require.False(t, dup, "after the window expired the key must publish again")
	require.NotEqual(t, offset1, offset3)
}

// TestMemoryBroker_Idempotency_FencedFailsClosed pins the fence rule: a
// memory broker has no authoritative ownership store, so the idempotent
// variants with a fence fail closed like PublishFenced.
func TestMemoryBroker_Idempotency_FencedFailsClosed(t *testing.T) {
	b, handler, _ := newStartedIdempotencyBroker(t)
	fence := &PublishFence{SessionID: "s", NodeID: "n", IncarnationID: "i", LeaseVersion: 1}
	_, _, err := b.PublishIdempotent(context.Background(), "idem.fenced", &Publication{Payload: []byte("a")}, "k", fence)
	require.ErrorIs(t, err, ErrFencedPublishUnsupported)
	_, err = b.PublishTransientIdempotent(context.Background(), "idem.fenced", &Publication{Payload: []byte("b")}, "k", fence)
	require.ErrorIs(t, err, ErrFencedPublishUnsupported)
	require.Equal(t, int32(0), handler.count.Load())
}
