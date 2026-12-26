package session

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// benchBroadcastPayloadSize mirrors the 256B binary payload the broker publish
// benchmark uses, so the two M0 fan-out/publish baselines share one payload
// shape (design 2026-12-26 §5.3).
const benchBroadcastPayloadSize = 256

// benchDiscardTransport is the no-recording stand-in for mockTransport: every
// write completes immediately and nothing is retained. The recording
// mockTransport would hold S × b.N frames for the 30k-session sub-benchmark,
// which turns the fixture into a memory benchmark of its own log.
type benchDiscardTransport struct {
	closed atomic.Bool
}

func (t *benchDiscardTransport) Write([]byte) error {
	if t.closed.Load() {
		return fmt.Errorf("transport closed")
	}
	return nil
}

func (t *benchDiscardTransport) WriteMany(...[]byte) error {
	if t.closed.Load() {
		return fmt.Errorf("transport closed")
	}
	return nil
}

func (t *benchDiscardTransport) Healthy() error {
	if t.closed.Load() {
		return fmt.Errorf("transport closed")
	}
	return nil
}

func (t *benchDiscardTransport) Close(Disconnect) error {
	t.closed.Store(true)
	return nil
}

func (t *benchDiscardTransport) RemoteAddr() string {
	return "127.0.0.1:9"
}

// newBenchClient mirrors newTestClientWithTransport (hub_test.go) for
// testing.B: a Session bound to the shared bench runtime with a discard
// transport, identity fields set, and the initial attachment live so the
// writer goroutine drains the send queue the fan-out enqueues into.
func newBenchClient(b *testing.B, rt *fakeRuntime, sessionID, userID string) *Session {
	b.Helper()
	client, _, err := NewClient(context.Background(), rt, &benchDiscardTransport{}, JSONMarshaler{})
	if err != nil {
		b.Fatalf("NewClient: %v", err)
	}
	client.mu.Lock()
	client.session = sessionID
	client.user = userID
	client.client = "client-" + sessionID
	client.mu.Unlock()
	if err := client.Attach(client.attachment); err != nil {
		b.Fatalf("Attach: %v", err)
	}
	return client
}

// BenchmarkHubBroadcastPublications measures Hub.BroadcastPublications (via
// the single-publication BroadcastPublication wrapper) fanning one frame out
// to S subscribers of one channel — the M0 hub fan-out baseline for S =
// 100 / 1k / 1w / 3w (design 2026-12-26 §5.3). Since S1M-17 the fan-out is
// the non-blocking enqueue loop: it measures the per-subscriber enqueue cost
// only, and the writer-side backfill runs off the measured path.
//
// The fixture follows TestHub_BroadcastPublication: one Session per
// subscriber attached to a discard transport, every subscriber registered on
// the same channel, then b.N broadcasts of one pre-built publication. The
// fakeRuntime is shared across subscribers instead of one per client (the
// per-client runtimes exist only so each test session owns its hub in other
// tests); sharing keeps the S=30000 fixture from building 30k Prometheus
// registries and 30k presence stores that the broadcast path never touches
// beyond atomic counter increments.
func BenchmarkHubBroadcastPublications(b *testing.B) {
	for _, s := range []int{100, 1000, 10000, 30000} {
		b.Run(fmt.Sprintf("S=%d", s), func(b *testing.B) {
			rt := newFakeRuntime()
			h := rt.hub
			ch := "bench.broadcast"

			subs := make([]*Session, s)
			for i := range subs {
				subs[i] = newBenchClient(b, rt, fmt.Sprintf("bench-session-%d", i), fmt.Sprintf("bench-user-%d", i))
			}
			for _, cl := range subs {
				if _, err := h.AddSub(ch, Subscriber{Session: cl, Ephemeral: false}); err != nil {
					b.Fatalf("AddSub: %v", err)
				}
			}

			payload := make([]byte, benchBroadcastPayloadSize)
			for i := range payload {
				payload[i] = byte(i % 251)
			}
			pub := &Publication{
				Channel: ch,
				Offset:  1,
				Payload: payload,
				Kind:    PayloadKindBinary,
				Time:    time.Now().UnixMilli(),
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := h.BroadcastPublication(ch, pub); err != nil {
					b.Fatalf("BroadcastPublication: %v", err)
				}
			}
		})
	}
}
