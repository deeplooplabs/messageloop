package protocol

import (
	"time"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	"github.com/google/uuid"
)

// ServerBusyRetryAfterMin/Max bound the randomized retry guidance of the
// SERVER_BUSY reject paths (S1M-14, design §3.3: admission rejects and
// over-limit resumes pick a uniform 1–5s value so a storm of rejected
// clients does not return in lockstep).
const (
	ServerBusyRetryAfterMin = time.Second
	ServerBusyRetryAfterMax = 5 * time.Second
)

// ServerBusyRedirect builds the Redirect{SERVER_BUSY} envelope of the fixed
// S1M-14 reject sequence (design §3.7:418): the Redirect goes out FIRST and
// carries retry_after_ms, then the disconnect code arrives and the transport
// closes. replyID echoes the triggering inbound message id so the client can
// correlate; an empty replyID gets a fresh server-generated id.
func ServerBusyRedirect(replyID string, retryAfter time.Duration) *clientpb.OutboundMessage {
	return newWireMessage(replyID, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_Redirect{
			Redirect: &clientpb.Redirect{
				// No alternate endpoint: SERVER_BUSY steers the client's
				// reconnect timing, not its destination (cell routing is
				// S1M-19's WRONG_CELL path).
				Endpoint:     "",
				RetryAfterMs: uint32(retryAfter / time.Millisecond),
				Reason:       clientpb.RedirectReason_REDIRECT_REASON_SERVER_BUSY,
			},
		}
	})
}

// SendServerBusyRedirect sends the Redirect{SERVER_BUSY} envelope through
// send. It is the first leg of the reject sequence: the caller closes the
// sequence by disconnecting the client with DisconnectServerBusy (3515) —
// the transport renders that close as the coded Error envelope
// (framing.DisconnectMessage) on transports without a close frame, or as a
// 3515 close frame on WebSocket, always AFTER the Redirect this helper
// wrote. The send error is returned for logging; a client that cannot
// receive the guidance is closed regardless.
func SendServerBusyRedirect(send func(*clientpb.OutboundMessage) error, replyID string, retryAfter time.Duration) error {
	if send == nil {
		return nil
	}
	return send(ServerBusyRedirect(replyID, retryAfter))
}

// DrainRedirect builds the Redirect{DRAIN} envelope of the fixed S1M-15
// drain sequence (design §3.3:304-313): the Redirect goes out FIRST and
// carries retry_after_ms, then the disconnect code (3516) arrives and the
// transport closes. The reconnect jitter is entirely the client's job — it
// waits retry_after_ms before dialing again — so the server picks a
// per-session uniform value in [0, drain_window) and does not stagger the
// sends itself. replyID echoes the triggering inbound message id so the
// client can correlate; an empty replyID gets a fresh server-generated id.
func DrainRedirect(replyID string, retryAfter time.Duration) *clientpb.OutboundMessage {
	return newWireMessage(replyID, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_Redirect{
			Redirect: &clientpb.Redirect{
				// No alternate endpoint: DRAIN steers the client's reconnect
				// timing, not its destination (cell routing is S1M-19's
				// WRONG_CELL path).
				Endpoint:     "",
				RetryAfterMs: uint32(retryAfter / time.Millisecond),
				Reason:       clientpb.RedirectReason_REDIRECT_REASON_DRAIN,
			},
		}
	})
}

// SendDrainRedirect sends the Redirect{DRAIN} envelope through send. It is
// the first leg of the drain sequence: the caller closes the sequence by
// disconnecting the client with DisconnectServerDraining (3516) — rendered
// as the coded Error envelope or a 3516 close frame, always AFTER the
// Redirect this helper wrote. The send error is returned for logging; a
// client that cannot receive the guidance is closed regardless.
func SendDrainRedirect(send func(*clientpb.OutboundMessage) error, replyID string, retryAfter time.Duration) error {
	if send == nil {
		return nil
	}
	return send(DrainRedirect(replyID, retryAfter))
}

// WrongCellRedirect builds the Redirect{WRONG_CELL} envelope of the S1M-19
// cell routing rejects (design §3.6:393-394): unlike SERVER_BUSY/DRAIN —
// which steer the client's reconnect timing — WRONG_CELL steers its
// DESTINATION, so the envelope carries the owning cell's endpoint address
// for the connection's transport (Redirect.endpoint is non-empty when the
// cell entry configures that transport; an empty endpoint means "wrong
// place, retry your entry point"). There is no retry_after guidance: the
// client dials the endpoint at once. replyID echoes the triggering inbound
// message id so the client can correlate; an empty replyID gets a fresh
// server-generated id. The caller closes the sequence with 3516 — the same
// Redirect-first-then-disconnect discipline as the S1M-14/15 sequences.
func WrongCellRedirect(replyID, endpoint string) *clientpb.OutboundMessage {
	return newWireMessage(replyID, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_Redirect{
			Redirect: &clientpb.Redirect{
				Endpoint: endpoint,
				Reason:   clientpb.RedirectReason_REDIRECT_REASON_WRONG_CELL,
			},
		}
	})
}

// SendWrongCellRedirect sends the Redirect{WRONG_CELL} envelope through
// send. It is the first leg of the wrong-cell reject: the caller closes the
// sequence by disconnecting the client with DisconnectServerDraining (3516)
// — rendered as the coded Error envelope or a 3516 close frame, always
// AFTER the Redirect this helper wrote. The send error is returned for
// logging; a client that cannot receive the guidance is closed regardless.
func SendWrongCellRedirect(send func(*clientpb.OutboundMessage) error, replyID, endpoint string) error {
	if send == nil {
		return nil
	}
	return send(WrongCellRedirect(replyID, endpoint))
}

// newWireMessage builds an outbound envelope with the reply id (or a fresh
// UUID for server-initiated pushes), mirroring session.MakeOutboundMessage
// without importing the session package (framing already imports this
// package, so the dependency would cycle).
func newWireMessage(replyID string, body func(out *clientpb.OutboundMessage)) *clientpb.OutboundMessage {
	id := replyID
	if id == "" {
		id = uuid.NewString()
	}
	out := &clientpb.OutboundMessage{
		Id:   id,
		Time: uint64(time.Now().UnixMilli()),
	}
	body(out)
	return out
}
