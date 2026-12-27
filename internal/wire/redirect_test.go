package protocol

import (
	"errors"
	"fmt"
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

// TestDrainRedirect_Envelope pins the Redirect{DRAIN} envelope of the S1M-15
// drain sequence (design §3.3:304-313): reason DRAIN, the millisecond
// retry_after guidance, no alternate endpoint, and the reply-id echo (fresh
// UUID when empty) — the same envelope shape as SERVER_BUSY with the drain
// reason and the 3516 disconnect code to follow.
func TestDrainRedirect_Envelope(t *testing.T) {
	msg := DrainRedirect("req-d1", 7250*time.Millisecond)
	require.NotEmpty(t, msg.GetId())
	assert.Equal(t, "req-d1", msg.GetId(), "the reply must echo the request id")
	redirect := msg.GetRedirect()
	require.NotNil(t, redirect)
	assert.Equal(t, clientpb.RedirectReason_REDIRECT_REASON_DRAIN, redirect.GetReason())
	assert.Equal(t, uint32(7250), redirect.GetRetryAfterMs())
	assert.Empty(t, redirect.GetEndpoint(), "DRAIN steers timing, not destination")

	anonymous := DrainRedirect("", time.Second)
	require.NotEmpty(t, anonymous.GetId(), "an empty reply id must get a fresh server-generated id")
	assert.NotEqual(t, msg.GetId(), anonymous.GetId())
}

// TestSendDrainRedirect_OrderAndError pins the drain send helper: exactly one
// envelope goes through send, in order, and the send error is surfaced for
// logging (the caller closes the transport with 3516 regardless).
func TestSendDrainRedirect_OrderAndError(t *testing.T) {
	var sent []*clientpb.OutboundMessage
	err := SendDrainRedirect(func(msg *clientpb.OutboundMessage) error {
		sent = append(sent, msg)
		return nil
	}, "req-d2", 2*time.Second)
	require.NoError(t, err)
	require.Len(t, sent, 1)
	assert.Equal(t, uint32(2000), sent[0].GetRedirect().GetRetryAfterMs())
	assert.Equal(t, clientpb.RedirectReason_REDIRECT_REASON_DRAIN, sent[0].GetRedirect().GetReason())

	boom := errors.New("transport wedged")
	err = SendDrainRedirect(func(*clientpb.OutboundMessage) error { return boom }, "", time.Second)
	require.ErrorIs(t, err, boom)

	require.NoError(t, SendDrainRedirect(nil, "", time.Second), "a nil sender is a no-op")
}

// TestDrainRedirectFramesOrder pins the fixed frame order of the drain
// sequence through the two helpers together: the Redirect{DRAIN} envelope is
// written first, then the 3516 close — the same Redirect-before-disconnect
// discipline as the S1M-14 SERVER_BUSY rejects (design §3.7:418).
func TestDrainRedirectFramesOrder(t *testing.T) {
	var events []string
	send := func(msg *clientpb.OutboundMessage) error {
		events = append(events, "redirect:"+msg.GetRedirect().GetReason().String())
		return nil
	}
	require.NoError(t, SendDrainRedirect(send, "", time.Second))
	events = append(events, fmt.Sprintf("close:%d", DisconnectServerDraining.Code))
	require.Equal(t, []string{"redirect:REDIRECT_REASON_DRAIN", "close:3516"}, events)
}

// TestWrongCellRedirect_Envelope pins the Redirect{WRONG_CELL} envelope of
// the S1M-19 cell routing rejects (design §3.6:393-394): reason WRONG_CELL,
// the owning cell's endpoint address carried in Redirect.endpoint — the one
// Redirect of the family that steers the client's destination — and no
// retry_after guidance, with the reply-id echo (fresh UUID when empty).
func TestWrongCellRedirect_Envelope(t *testing.T) {
	msg := WrongCellRedirect("req-w1", "cell-b.example:8080")
	require.NotEmpty(t, msg.GetId())
	assert.Equal(t, "req-w1", msg.GetId(), "the reply must echo the request id")
	redirect := msg.GetRedirect()
	require.NotNil(t, redirect)
	assert.Equal(t, clientpb.RedirectReason_REDIRECT_REASON_WRONG_CELL, redirect.GetReason())
	assert.Equal(t, "cell-b.example:8080", redirect.GetEndpoint())
	assert.Zero(t, redirect.GetRetryAfterMs(), "WRONG_CELL steers the destination, not the timing")

	anonymous := WrongCellRedirect("", "other:1")
	require.NotEmpty(t, anonymous.GetId(), "an empty reply id must get a fresh server-generated id")
	assert.NotEqual(t, msg.GetId(), anonymous.GetId())
}

// TestWrongCellRedirect_EmptyEndpointAllowed pins the no-endpoint form: an
// entry that configures no address for the connection's transport still
// redirects (the client learns it is in the wrong place and retries its own
// entry point), with an empty endpoint.
func TestWrongCellRedirect_EmptyEndpointAllowed(t *testing.T) {
	msg := WrongCellRedirect("req-w2", "")
	assert.Equal(t, clientpb.RedirectReason_REDIRECT_REASON_WRONG_CELL, msg.GetRedirect().GetReason())
	assert.Empty(t, msg.GetRedirect().GetEndpoint())
}

// TestSendWrongCellRedirect_OrderAndError pins the send helper: exactly one
// envelope goes through send, in order, and the send error is surfaced for
// logging (the caller closes the transport with 3516 regardless).
func TestSendWrongCellRedirect_OrderAndError(t *testing.T) {
	var sent []*clientpb.OutboundMessage
	err := SendWrongCellRedirect(func(msg *clientpb.OutboundMessage) error {
		sent = append(sent, msg)
		return nil
	}, "req-w3", "cell-b.example:8080")
	require.NoError(t, err)
	require.Len(t, sent, 1)
	assert.Equal(t, "cell-b.example:8080", sent[0].GetRedirect().GetEndpoint())
	assert.Equal(t, clientpb.RedirectReason_REDIRECT_REASON_WRONG_CELL, sent[0].GetRedirect().GetReason())

	boom := errors.New("transport wedged")
	err = SendWrongCellRedirect(func(*clientpb.OutboundMessage) error { return boom }, "", "other:1")
	require.ErrorIs(t, err, boom)

	require.NoError(t, SendWrongCellRedirect(nil, "", "other:1"), "a nil sender is a no-op")
}

// TestWrongCellRedirectFramesOrder pins the fixed frame order of the
// wrong-cell reject sequence through the helpers: the Redirect{WRONG_CELL}
// envelope is written first, then the 3516 close — the same
// Redirect-before-disconnect discipline as the S1M-14/15 sequences (design
// §3.6:393).
func TestWrongCellRedirectFramesOrder(t *testing.T) {
	var events []string
	send := func(msg *clientpb.OutboundMessage) error {
		events = append(events, "redirect:"+msg.GetRedirect().GetReason().String())
		return nil
	}
	require.NoError(t, SendWrongCellRedirect(send, "", "cell-b.example:8080"))
	events = append(events, fmt.Sprintf("close:%d", DisconnectServerDraining.Code))
	require.Equal(t, []string{"redirect:REDIRECT_REASON_WRONG_CELL", "close:3516"}, events)
}
