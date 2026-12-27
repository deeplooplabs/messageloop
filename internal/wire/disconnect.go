// Package protocol holds the leaf protocol contracts (the Disconnect type
// and its 3000-3516 code table, plus the protocol-generation gate) sunk from
// the root package in PR-KA-D11 (KD-K26 phase one; target layout:
// docs/v2/kernel-architecture.md :173-191).
package protocol

import "fmt"

type Disconnect struct {
	// Code is a disconnect code.
	Code uint32 `json:"code,omitempty"`
	// Reason is a short description of disconnect code for humans.
	Reason string `json:"reason"`
}

// String representation.
func (d Disconnect) String() string {
	return fmt.Sprintf("code: %d, reason: %s", d.Code, d.Reason)
}

// Error implements the error interface so Disconnect can be used as an error
// to signal that a client must be disconnected with the corresponding Code and Reason.
func (d Disconnect) Error() string {
	return d.String()
}

// DisconnectConnectionClosed is a special Disconnect object used when
// client connection was closed without any advice from a server side.
// This can be a clean disconnect, or temporary disconnect of the client
// due to internet connection loss. Server can not distinguish the actual
// reason of disconnect.
var DisconnectConnectionClosed = Disconnect{
	Code:   3000,
	Reason: "connection closed",
}

// The codes below are built-in terminal codes.
var (
	// DisconnectInvalidToken issued when client came with invalid token.
	DisconnectInvalidToken = Disconnect{
		Code:   3500,
		Reason: "invalid token",
	}
	// DisconnectBadRequest issued when client uses malformed protocol frames.
	DisconnectBadRequest = Disconnect{
		Code:   3501,
		Reason: "bad request",
	}
	// DisconnectStale is issued when the session's ownership has moved
	// elsewhere: a cross-node takeover command fences the old connection,
	// self-audit fences a local attachment whose lease moved to another
	// owner, and a resume that loses the lease claim is refused.
	DisconnectStale = Disconnect{
		Code:   3502,
		Reason: "stale",
	}
	// DisconnectForceNoReconnect is reserved for a no-reconnect disconnect
	// explicitly requested through the Server API Disconnect call. No
	// server-internal path issues it (the drain path deliberately avoids
	// it); shutdown draining uses 3516.
	DisconnectForceNoReconnect = Disconnect{
		Code:   3503,
		Reason: "force disconnect",
	}
	// DisconnectConnectionLimit can be issued when client connection exceeds a
	// configured connection limit (per user ID or due to other rule).
	DisconnectConnectionLimit = Disconnect{
		Code:   3504,
		Reason: "connection limit",
	}
	// DisconnectChannelLimit can be issued when client connection exceeds a
	// configured channel limit.
	DisconnectChannelLimit = Disconnect{
		Code:   3505,
		Reason: "channel limit",
	}
	// DisconnectInappropriateProtocol is kept for protocol compatibility;
	// no path in this server issues it.
	DisconnectInappropriateProtocol = Disconnect{
		Code:   3506,
		Reason: "inappropriate protocol",
	}
	// DisconnectPermissionDenied is kept for protocol compatibility; no path
	// in this server issues it.
	DisconnectPermissionDenied = Disconnect{
		Code:   3507,
		Reason: "permission denied",
	}
	// DisconnectNotAvailable is kept for protocol compatibility; no path in
	// this server issues it.
	DisconnectNotAvailable = Disconnect{
		Code:   3508,
		Reason: "not available",
	}
	// DisconnectTooManyErrors is kept for protocol compatibility; no path in
	// this server issues it.
	DisconnectTooManyErrors = Disconnect{
		Code:   3509,
		Reason: "too many errors",
	}
	// DisconnectIdleTimeout may be issued when client connection is idle for too long.
	DisconnectIdleTimeout = Disconnect{
		Code:   3511,
		Reason: "idle timeout",
	}
	// DisconnectSlowConsumer may be issued when client can't consume messages fast enough.
	DisconnectSlowConsumer = Disconnect{
		Code:   3512,
		Reason: "slow consumer",
	}
	// DisconnectInternal may be issued when a server-side failure prevents a
	// connection from being established (e.g. cluster state synchronization
	// failed), leaving the server unable to serve the session. The client
	// should reconnect rather than retry on the same connection.
	DisconnectInternal = Disconnect{
		Code:   3513,
		Reason: "internal error",
	}
	// DisconnectUnsupportedVersion is issued when the client's Connect carries a
	// protocol version whose generation the server does not support. The client
	// must not reconnect in place: upgrade the SDK to a supported protocol
	// generation before dialing again.
	DisconnectUnsupportedVersion = Disconnect{
		Code:   3514,
		Reason: "unsupported version",
	}
	// DisconnectServerBusy is issued when admission control rejects the connect.
	// The client may reconnect; when a Redirect envelope precedes this
	// disconnect, it must follow that Redirect's retry_after_ms.
	DisconnectServerBusy = Disconnect{
		Code:   3515,
		Reason: "server busy",
	}
	// DisconnectServerDraining is issued when the server drains for shutdown or
	// when the session's namespace belongs to another cell. The client may
	// reconnect; when a Redirect envelope precedes this disconnect, it must
	// follow that Redirect's retry_after_ms.
	DisconnectServerDraining = Disconnect{
		Code:   3516,
		Reason: "server draining",
	}
)
