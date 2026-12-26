package protocol

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// TestServerBusyRedirect_Envelope pins the Redirect{SERVER_BUSY} envelope:
// the reason, the millisecond retry guidance, and the reply-id echo (fresh
// UUID when empty).
func TestServerBusyRedirect_Envelope(t *testing.T) {
	msg := ServerBusyRedirect("req-1", 3500*time.Millisecond)
	require.NotEmpty(t, msg.GetId())
	assert.Equal(t, "req-1", msg.GetId(), "the reply must echo the request id")
	redirect := msg.GetRedirect()
	require.NotNil(t, redirect)
	assert.Equal(t, clientpb.RedirectReason_REDIRECT_REASON_SERVER_BUSY, redirect.GetReason())
	assert.Equal(t, uint32(3500), redirect.GetRetryAfterMs())
	assert.Empty(t, redirect.GetEndpoint(), "SERVER_BUSY steers timing, not destination")

	anonymous := ServerBusyRedirect("", time.Second)
	require.NotEmpty(t, anonymous.GetId(), "an empty reply id must get a fresh server-generated id")
	assert.NotEqual(t, msg.GetId(), anonymous.GetId())
}

// TestSendServerBusyRedirect_OrderAndError pins the send helper: exactly one
// envelope goes through send, in order, and the send error is surfaced for
// logging (the caller closes the transport with 3515 regardless).
func TestSendServerBusyRedirect_OrderAndError(t *testing.T) {
	var sent []*clientpb.OutboundMessage
	err := SendServerBusyRedirect(func(msg *clientpb.OutboundMessage) error {
		sent = append(sent, msg)
		return nil
	}, "req-2", 2*time.Second)
	require.NoError(t, err)
	require.Len(t, sent, 1)
	assert.Equal(t, uint32(2000), sent[0].GetRedirect().GetRetryAfterMs())
	assert.Equal(t, clientpb.RedirectReason_REDIRECT_REASON_SERVER_BUSY, sent[0].GetRedirect().GetReason())

	boom := errors.New("transport wedged")
	err = SendServerBusyRedirect(func(*clientpb.OutboundMessage) error { return boom }, "", time.Second)
	require.ErrorIs(t, err, boom)

	require.NoError(t, SendServerBusyRedirect(nil, "", time.Second), "a nil sender is a no-op")
}

// TestServerBusyRetryAfterBounds pins the documented 1–5s jitter window the
// busy-reject senders draw from.
func TestServerBusyRetryAfterBounds(t *testing.T) {
	assert.Less(t, ServerBusyRetryAfterMin, ServerBusyRetryAfterMax)
	assert.Equal(t, time.Second, ServerBusyRetryAfterMin)
	assert.Equal(t, 5*time.Second, ServerBusyRetryAfterMax)
}
