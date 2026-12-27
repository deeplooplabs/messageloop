package ws

import (
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/deeplooplabs/messageloop/internal/session"
	"github.com/deeplooplabs/messageloop/internal/wire"
)

// ErrTransportClosed is returned by Healthy and Write after the transport has
// been closed locally.
var ErrTransportClosed = errors.New("ws transport is closed")

// msgTypeFromSubprotocol returns the WebSocket message type for the given negotiated subprotocol.
// "messageloop+proto" uses binary frames; all others use text frames.
func msgTypeFromSubprotocol(subprotocol string) int {
	if subprotocol == "messageloop+proto" {
		return websocket.BinaryMessage
	}
	return websocket.TextMessage
}

type Transport struct {
	conn         *websocket.Conn
	msgType      int
	writeMu      sync.Mutex
	writeTimeout time.Duration
	// closed records a local Close. It backs Healthy, which Attach uses to
	// reject an attachment whose transport is already gone before starting a
	// writer on it.
	closed atomic.Bool
	// headers and query carry the HTTP upgrade handshake of this connection
	// (captured in ServeHTTP). headers keys are canonical MIME header form and
	// repeated headers took the first value; query is the raw query string
	// without the leading '?'. They feed AuthenticateProxyRequest.Headers /
	// .Query through the session.RequestMetadata optional interface.
	headers map[string]string
	query   string
}

func newTransport(conn *websocket.Conn, msgType int, writeTimeout time.Duration, headers map[string]string, query string) *Transport {
	return &Transport{conn: conn, msgType: msgType, writeTimeout: writeTimeout, headers: headers, query: query}
}

// RequestHeaders implements session.RequestMetadata: it returns the HTTP
// handshake headers in canonical key form (repeated headers already collapsed
// to their first value at capture time).
func (t *Transport) RequestHeaders() map[string]string {
	return t.headers
}

// RequestQuery implements session.RequestMetadata: it returns the raw HTTP
// handshake query string without the leading '?'.
func (t *Transport) RequestQuery() string {
	return t.query
}

func (t *Transport) RemoteAddr() string {
	return t.conn.RemoteAddr().String()
}

func (t *Transport) Write(msg []byte) error {
	return t.WriteMany(msg)
}

func (t *Transport) WriteMany(msgs ...[]byte) error {
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	if t.closed.Load() {
		return ErrTransportClosed
	}
	for _, msg := range msgs {
		if t.closed.Load() {
			return ErrTransportClosed
		}
		if t.writeTimeout > 0 {
			_ = t.conn.SetWriteDeadline(time.Now().Add(t.writeTimeout))
		}
		if err := t.conn.WriteMessage(t.msgType, msg); err != nil {
			if t.closed.Load() {
				return ErrTransportClosed
			}
			return wrapPeerGone(err)
		}
		if t.closed.Load() {
			return ErrTransportClosed
		}
	}
	if t.writeTimeout > 0 {
		_ = t.conn.SetWriteDeadline(time.Time{})
	}
	return nil
}

// Healthy reports whether the transport is still usable. Only a local Close is
// observable synchronously; peer-side death is detected by the first write or
// by the heartbeat.
func (t *Transport) Healthy() error {
	if t.closed.Load() {
		return ErrTransportClosed
	}
	return nil
}

func (t *Transport) Close(disconnect protocol.Disconnect) error {
	// gorilla/websocket documents WriteControl (and Close) as safe to call
	// concurrently with every other method, so Close must NOT take writeMu:
	// a writerLoop stuck in WriteMessage (a write deadline of zero is
	// constructible in tests) would otherwise block Close — and the deferred
	// conn.Close — indefinitely. The 5s WriteControl deadline bounds the
	// close-frame attempt; closing the conn afterwards unblocks any stuck
	// writer and the read loop, which owns all reads on this connection
	// (gorilla/websocket requires a single reader, so Close must not drain
	// frames itself).
	if !t.closed.CompareAndSwap(false, true) {
		// Already closed: stay idempotent instead of writing a second close
		// frame onto a dead connection.
		return nil
	}
	defer func() { _ = t.conn.Close() }()

	// Interrupt an in-flight WriteMessage before attempting the control frame.
	// Without this, a peer that stopped reading can keep the data write
	// blocked until its full budget while Close waits on the connection.
	// gorilla's SetWriteDeadline only updates the deadline used by the next
	// frame; the underlying socket deadline is what unblocks the current one.
	_ = t.conn.UnderlyingConn().SetWriteDeadline(time.Now())

	deadline := time.Now().Add(5 * time.Second)
	return t.conn.WriteControl(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(closeCode(disconnect), disconnect.Reason),
		deadline,
	)
}

var _ session.Transport = (*Transport)(nil)
var _ session.RequestMetadata = (*Transport)(nil)

// captureRequestMetadata snapshots the HTTP upgrade request for the
// AuthenticateProxyRequest: header keys in canonical form, the first value of
// any repeated header, and the raw query string without the leading '?'.
func captureRequestMetadata(r *http.Request) (map[string]string, string) {
	headers := make(map[string]string, len(r.Header))
	for key, vals := range r.Header {
		if len(vals) == 0 {
			continue
		}
		headers[http.CanonicalHeaderKey(key)] = vals[0]
	}
	return headers, r.URL.RawQuery
}

// closeCode returns the WebSocket close code for the given Disconnect.
// A zero Code is reserved by RFC 6455 ("no status code") but is used for
// normal closures by the server core, so it falls back to 1000
// (CloseNormalClosure) to keep the reason string deliverable.
func closeCode(disconnect protocol.Disconnect) int {
	if disconnect.Code == 0 {
		return websocket.CloseNormalClosure
	}
	return int(disconnect.Code)
}

// wrapPeerGone marks the WebSocket peer-gone error shapes (normal closure /
// going away) with session.ErrPeerGone so the session's write-error
// classification sees them without importing gorilla/websocket. Other error
// shapes pass through unchanged.
func wrapPeerGone(err error) error {
	if err == nil {
		return nil
	}
	if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
		return errors.Join(session.ErrPeerGone, err)
	}
	return err
}
