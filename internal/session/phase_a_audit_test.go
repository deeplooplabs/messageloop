package session

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAudit_IdempotencyKeyDedup_PublishTwice is the PRR-13 inversion of the
// former TestAudit_IdempotencyKeyIgnored_PublishTwice: the idempotency key is
// no longer ignored (P0-2/D2-B). A second publish with the same key inside
// the window is deduplicated before the broker — only one publication is
// recorded, and the duplicate still receives a normal ack whose position is
// the FIRST publication's position. The full matrix (different keys, window
// expiry via injected clock, both persistent and transient publications)
// lives in TestPRR13_IdempotencyKey_SameKeyDeduped_NewKeyFresh_WindowExpires;
// this audit keeps the original shape: two publishes, same key, per-kind.
func TestAudit_IdempotencyKeyDedup_PublishTwice(t *testing.T) {
	for _, transient := range []bool{false, true} {
		t.Run(map[bool]string{false: "persistent", true: "transient"}[transient], func(t *testing.T) {
			runtime := newIdempotencyDedupRuntime()
			transport := newScriptedTransport()
			transport.unblock()

			session, _, err := NewClient(context.Background(), runtime, transport, JSONMarshaler{})
			require.NoError(t, err)
			session.ForceTestIDs("sess-audit-idempotency", "user-1", "client-1")
			session.SetNamespaceForTest("acme")
			require.NoError(t, runtime.AddClient(session))

			publishWithKey(t, session, "publish-audit-idempotency", "same-idempotency-key", transient)
			require.Eventually(t, func() bool {
				return len(publishAcks(t, transport)) >= 1
			}, 2*time.Second, time.Millisecond)
			firstCalls := runtime.publishCalls.Load() + runtime.transientCalls.Load()
			require.Equal(t, int32(1), firstCalls, "the first publish with the key must reach the broker")

			publishWithKey(t, session, "publish-audit-idempotency-2", "same-idempotency-key", transient)
			require.Eventually(t, func() bool {
				return len(publishAcks(t, transport)) >= 2
			}, 2*time.Second, time.Millisecond)
			require.Equal(t, int32(1), runtime.publishCalls.Load()+runtime.transientCalls.Load(),
				"the same key inside the window must be deduplicated: only one publish reaches the broker")

			acks := publishAcks(t, transport)
			require.Len(t, acks, 2)
			if transient {
				assert.Nil(t, acks[0].GetPosition().Offset, "transient publications carry no offset")
				assert.Nil(t, acks[1].GetPosition().Offset)
			} else {
				require.NotNil(t, acks[0].GetPosition().Offset)
				require.NotNil(t, acks[1].GetPosition().Offset)
				assert.Equal(t, *acks[0].GetPosition().Offset, *acks[1].GetPosition().Offset,
					"the duplicate's ack must echo the first publication's position")
			}
		})
	}
}
