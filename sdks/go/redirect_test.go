package messageloopgo

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// TestAddrScheme pins the transport-scheme classifier used to decide whether
// a Redirect endpoint may be followed: WebSocket URLs (with http/https
// aliases), explicit quic/kcp/grpc prefixes, and bare host:port as the gRPC
// dial form. Unclassifiable addresses must never be followed.
func TestAddrScheme(t *testing.T) {
	cases := []struct {
		addr string
		want string
	}{
		{"ws://alt.example:8080/ws", "ws"},
		{"wss://alt.example/mloop", "wss"},
		{"http://alt.example:8080", "ws"},
		{"https://alt.example", "wss"},
		{"grpc://alt.example:7100", "grpc"},
		{"quic://alt.example:7100", "quic"},
		{"kcp://alt.example:7100", "kcp"},
		{"alt.example:7100", "grpc"},   // bare host:port is the gRPC form
		{"127.0.0.1:7100", "grpc"},     // IPv4 literal
		{"  ws://alt.example  ", "ws"}, // surrounding space tolerated
		{"", ""},
		{"   ", ""},
		{"ftp://alt.example", ""}, // unknown scheme never followed
	}
	for _, tc := range cases {
		if got := addrScheme(tc.addr); got != tc.want {
			t.Errorf("addrScheme(%q) = %q, want %q", tc.addr, got, tc.want)
		}
	}
}

// TestRedirectedDialAddress pins the endpoint-following decision (S1M-06):
// follow only when allowRedirect is on, the endpoint is non-empty and its
// scheme equals the current connection's; a mismatched scheme is ignored the
// same as allowRedirect=false. The original address is never part of the
// answer: "" always means "keep the original".
func TestRedirectedDialAddress(t *testing.T) {
	build := func() *client {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		c := newClient(ctx, cancel, newFakeTransport(), defaultOptions())
		return c
	}

	t.Run("websocket same scheme follows", func(t *testing.T) {
		c := build()
		c.dialURL = "ws://original.example:8080/ws"
		if got := c.redirectedDialAddress("ws://redirect.example:8080/ws"); got != "ws://redirect.example:8080/ws" {
			t.Fatalf("same-scheme endpoint must be followed, got %q", got)
		}
	})
	t.Run("websocket secure same scheme follows", func(t *testing.T) {
		c := build()
		c.dialURL = "wss://original.example/mloop"
		if got := c.redirectedDialAddress("wss://redirect.example/mloop"); got != "wss://redirect.example/mloop" {
			t.Fatalf("wss to wss must be followed, got %q", got)
		}
	})
	t.Run("websocket scheme mismatch refused", func(t *testing.T) {
		c := build()
		c.dialURL = "ws://original.example:8080/ws"
		if got := c.redirectedDialAddress("wss://redirect.example/mloop"); got != "" {
			t.Fatalf("ws to wss must not follow, got %q", got)
		}
	})
	t.Run("websocket refuses bare endpoint", func(t *testing.T) {
		c := build()
		c.dialURL = "ws://original.example:8080/ws"
		// A bare host:port classifies as gRPC and must not steer a ws dial.
		if got := c.redirectedDialAddress("redirect.example:7100"); got != "" {
			t.Fatalf("bare endpoint must not steer a websocket dial, got %q", got)
		}
	})
	t.Run("grpc same form follows", func(t *testing.T) {
		c := build()
		c.dialAddr = "original.example:7100"
		if got := c.redirectedDialAddress("redirect.example:7100"); got != "redirect.example:7100" {
			t.Fatalf("grpc to bare endpoint must be followed, got %q", got)
		}
	})
	t.Run("grpc refuses websocket endpoint", func(t *testing.T) {
		c := build()
		c.dialAddr = "original.example:7100"
		if got := c.redirectedDialAddress("ws://redirect.example:8080/ws"); got != "" {
			t.Fatalf("grpc to ws must not follow, got %q", got)
		}
	})
	t.Run("quic needs explicit scheme", func(t *testing.T) {
		c := build()
		c.dialQUIC = "original.example:7100"
		// Bare host:port is gRPC: a QUIC connection must not be steered by it.
		if got := c.redirectedDialAddress("redirect.example:7100"); got != "" {
			t.Fatalf("bare endpoint must not steer a QUIC dial, got %q", got)
		}
		if got := c.redirectedDialAddress("quic://redirect.example:7100"); got != "quic://redirect.example:7100" {
			t.Fatalf("quic to quic must be followed, got %q", got)
		}
	})
	t.Run("disabled by option", func(t *testing.T) {
		c := build()
		c.dialURL = "ws://original.example:8080/ws"
		c.opts.AllowRedirect = false
		if got := c.redirectedDialAddress("ws://redirect.example:8080/ws"); got != "" {
			t.Fatalf("allowRedirect=false must ignore the endpoint, got %q", got)
		}
	})
	t.Run("empty endpoint is a no-op", func(t *testing.T) {
		c := build()
		c.dialURL = "ws://original.example:8080/ws"
		if got := c.redirectedDialAddress(""); got != "" {
			t.Fatalf("empty endpoint must keep the original address, got %q", got)
		}
	})
}

// TestSynthesizeReconnectDelay pins the delay composition (S1M-06):
// max(jitter, retry_after) when a Redirect is pending, the plain jitter
// otherwise. retry_after is a server instruction and deliberately outranks
// ReconnectMaxDelay — the caller must not re-cap the synthesized value.
func TestSynthesizeReconnectDelay(t *testing.T) {
	cases := []struct {
		name        string
		jitter      time.Duration
		retryAfter  time.Duration
		hasRedirect bool
		want        time.Duration
	}{
		{"retry_after wins when larger", 1 * time.Second, 5 * time.Second, true, 5 * time.Second},
		{"jitter wins when larger", 5 * time.Second, 2 * time.Second, true, 5 * time.Second},
		{"equal takes jitter value", 3 * time.Second, 3 * time.Second, true, 3 * time.Second},
		{"no redirect is pure jitter", 7 * time.Second, 5 * time.Second, false, 7 * time.Second},
		{"zero retry_after never lowers jitter", 2 * time.Second, 0, true, 2 * time.Second},
		{"zero jitter follows retry_after", 0, 4 * time.Second, true, 4 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := synthesizeReconnectDelay(tc.jitter, tc.retryAfter, tc.hasRedirect)
			if got != tc.want {
				t.Fatalf("synthesize(%v, %v, %v) = %v, want %v", tc.jitter, tc.retryAfter, tc.hasRedirect, got, tc.want)
			}
		})
	}
}

// TestHandleRedirectRecordsWithoutError verifies the envelope reception rule
// (S1M-06 §2.a): a Redirect frame is recorded as reconnect guidance but is
// not an error, does not change the connection state and does not invoke any
// handler. Without a following disconnect the record is retained (the
// abnormal-ordering case) until the next reconnect consumes it.
func TestHandleRedirectRecordsWithoutError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := newClient(ctx, cancel, newFakeTransport(), defaultOptions())
	c.connected.Store(true)

	errorsSeen := make(chan error, 4)
	c.OnError(func(err error) { errorsSeen <- err })

	msg := &clientpb.OutboundMessage{
		Id: "redirect-1",
		Envelope: &clientpb.OutboundMessage_Redirect{
			Redirect: &clientpb.Redirect{
				Endpoint:     "wss://redirect.example/mloop",
				RetryAfterMs: 2500,
				Reason:       clientpb.RedirectReason_REDIRECT_REASON_DRAIN,
			},
		},
	}
	c.handleMessage(msg, c.generation.Load())

	c.mu.RLock()
	r := c.redirect
	c.mu.RUnlock()
	if r == nil {
		t.Fatal("the Redirect envelope must be recorded")
	}
	if r.GetEndpoint() != "wss://redirect.example/mloop" || r.GetRetryAfterMs() != 2500 {
		t.Fatalf("recorded redirect endpoint/retry_after wrong: %+v", r)
	}
	// The reason is recorded (deliberately unused, S1M-06 §5).
	if r.GetReason() != clientpb.RedirectReason_REDIRECT_REASON_DRAIN {
		t.Fatalf("reason must be recorded verbatim, got %v", r.GetReason())
	}
	if !c.connected.Load() {
		t.Fatal("a Redirect must not change the connection state")
	}
	select {
	case err := <-errorsSeen:
		t.Fatalf("a Redirect must not surface as an error, got %v", err)
	default:
	}
}

// TestReconnectLoop_DelayFollowsRetryAfter proves the wiring end to end: with
// a pending Redirect the first reconnect attempt waits at least
// retry_after_ms even though the jittered delay is far smaller, and the
// record is consumed by that one attempt.
func TestReconnectLoop_DelayFollowsRetryAfter(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := newClient(ctx, cancel, newFakeTransport(), defaultOptions())
	c.opts.AutoReconnect = true
	c.opts.ReconnectMaxAttempts = 1
	c.opts.ReconnectInitialDelay = time.Millisecond
	c.opts.ReconnectMaxDelay = 5 * time.Millisecond // jitter stays below retry_after
	c.handleRedirect(&clientpb.Redirect{RetryAfterMs: 80})

	failing := newFakeTransport()
	failing.sendErr = errors.New("connect rejected")
	var dialedAt time.Time
	c.newTransport = func() (transport, error) {
		dialedAt = time.Now()
		return failing, nil
	}
	c.OnError(func(error) {})

	start := time.Now()
	c.reconnectLoop()
	elapsed := dialedAt.Sub(start)
	if elapsed+2*time.Millisecond < 80*time.Millisecond {
		t.Fatalf("first attempt must wait for retry_after_ms (80ms), dialed after %v", elapsed)
	}
	if _, _, ok := c.takeRedirect(); ok {
		t.Fatal("the Redirect record must be consumed by the attempt that used it")
	}
}

// TestReconnectLoop_NoRedirectPureJitter guards the inverse (and the
// behavior-unchanged gate): without a Redirect record the attempt must not
// wait for any retry_after, however large a stale value would suggest.
func TestReconnectLoop_NoRedirectPureJitter(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := newClient(ctx, cancel, newFakeTransport(), defaultOptions())
	c.opts.AutoReconnect = true
	c.opts.ReconnectMaxAttempts = 1
	c.opts.ReconnectInitialDelay = time.Millisecond
	c.opts.ReconnectMaxDelay = 5 * time.Millisecond

	failing := newFakeTransport()
	failing.sendErr = errors.New("connect rejected")
	var dialedAt time.Time
	c.newTransport = func() (transport, error) {
		dialedAt = time.Now()
		return failing, nil
	}
	c.OnError(func(error) {})

	start := time.Now()
	c.reconnectLoop()
	if elapsed := dialedAt.Sub(start); elapsed > 100*time.Millisecond {
		t.Fatalf("without a Redirect the delay is pure jitter (<=5ms), dialed after %v", elapsed)
	}
}

// TestReconnectLoop_FollowsEndpointThenRestores runs a full redirected
// reconnect: the guidance is consumed, the Connect carries the echoed cell
// id, and a successful connection clears the record — so the next reconnect
// dials the original address again (following lasts one dial only).
func TestReconnectLoop_FollowsEndpointThenRestores(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := newClient(ctx, cancel, newFakeTransport(), defaultOptions())
	c.opts.AutoReconnect = true
	c.opts.ReconnectInitialDelay = time.Millisecond
	c.opts.ReconnectMaxDelay = 2 * time.Millisecond
	c.dialAddr = "original.example:7100"
	c.sessionID = "sess-1"
	c.cellID = "cell-a"
	c.handleRedirect(&clientpb.Redirect{Endpoint: "redirect.example:7100", RetryAfterMs: 5})

	// The decision helper would steer this dial to the endpoint.
	if got := c.redirectedDialAddress("redirect.example:7100"); got != "redirect.example:7100" {
		t.Fatalf("same-form grpc endpoint must be followed, got %q", got)
	}

	ok := newFakeTransport()
	ok.push(&clientpb.OutboundMessage{
		Id: "connected-1",
		Envelope: &clientpb.OutboundMessage_Connected{
			Connected: &clientpb.Connected{
				SessionId: "sess-1",
				CellId:    "cell-a",
			},
		},
	})
	c.newTransport = func() (transport, error) { return ok, nil }

	c.reconnectLoop()

	sent := ok.lastSent()
	if sent == nil {
		t.Fatal("the reconnect never sent a Connect")
	}
	conn := sent.GetConnect()
	if conn == nil {
		t.Fatal("the sent message is not a Connect envelope")
	}
	if conn.GetSessionId() != "sess-1" {
		t.Fatalf("resume must carry the session id, got %q", conn.GetSessionId())
	}
	if conn.GetCellId() != "cell-a" {
		t.Fatalf("resume must echo Connect.cell_id=cell-a, got %q", conn.GetCellId())
	}
	c.mu.RLock()
	gotCell := c.cellID
	c.mu.RUnlock()
	if gotCell != "cell-a" {
		t.Fatalf("Connected.cell_id must be recorded, got %q", gotCell)
	}
	// Success cleared the guidance: the next attempt consumes nothing and
	// therefore dials the original address again.
	if _, _, ok := c.takeRedirect(); ok {
		t.Fatal("a successful connection must clear the Redirect record")
	}
}

// TestConnectMessage_CellIdEcho pins the cell_id echo rule (S1M-06 §2.d): a
// resume Connect carries the recorded cell id; a fresh-session Connect never
// does — including a resume whose session id was dropped after a refused
// resume (3500), which is a fresh session in every other sense too.
func TestConnectMessage_CellIdEcho(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := newClient(ctx, cancel, newFakeTransport(), defaultOptions())
	c.cellID = "cell-a"

	fresh := c.buildConnectMessage(false)
	if got := fresh.GetConnect().GetCellId(); got != "" {
		t.Fatalf("a fresh-session Connect must not carry cell_id, got %q", got)
	}

	c.sessionID = "sess-1"
	resume := c.buildConnectMessage(true)
	if got := resume.GetConnect().GetCellId(); got != "cell-a" {
		t.Fatalf("a resume Connect must echo cell_id=cell-a, got %q", got)
	}

	// 3500 dropped the session: the next Connect is a fresh session again.
	c.sessionID = ""
	dropped := c.buildConnectMessage(true)
	if got := dropped.GetConnect().GetCellId(); got != "" {
		t.Fatalf("a fresh session after a dropped resume must not carry cell_id, got %q", got)
	}
}

// TestDisconnect_3515_3516_NotTerminal asserts the S1M-05 code table from
// the reconnect side: 3515 (server busy) and 3516 (server draining) are
// transient — the loop must attempt a reconnect instead of reporting a
// terminal verdict.
func TestDisconnect_3515_3516_NotTerminal(t *testing.T) {
	for _, code := range []uint32{DisconnectServerBusy, DisconnectServerDraining} {
		t.Run(fmt.Sprintf("%d", code), func(t *testing.T) {
			dis := &DisconnectError{Code: code}
			if dis.Terminal() {
				t.Fatalf("code %d must not be terminal", code)
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			c := newClient(ctx, cancel, newFakeTransport(), defaultOptions())
			c.opts.AutoReconnect = true
			c.opts.ReconnectMaxAttempts = 1
			c.opts.ReconnectInitialDelay = time.Millisecond

			dialed := make(chan struct{}, 1)
			failing := newFakeTransport()
			failing.sendErr = errors.New("connect rejected")
			c.newTransport = func() (transport, error) {
				dialed <- struct{}{}
				return failing, nil
			}
			c.OnError(func(error) {})

			// The server closed with the code before the loop started.
			c.rememberDisconnect(&DisconnectError{Code: code, Reason: "test"})
			c.reconnectLoop()

			select {
			case <-dialed:
			default:
				t.Fatalf("code %d must trigger a reconnect attempt", code)
			}
		})
	}
}
