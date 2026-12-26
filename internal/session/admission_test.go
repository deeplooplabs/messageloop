package session

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/proxy"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// countingAuthProxy authenticates every token as a fixed identity and counts
// the calls, so the tests can pin the S1M-14 invariant: a connection the
// admission gate rejects never reaches the auth backend, and a resume
// rejected at the budget point consulted it exactly once.
type countingAuthProxy struct {
	proxy.Proxy
	user string
	ns   string

	mu    sync.Mutex
	calls int
}

func (p *countingAuthProxy) Authenticate(_ context.Context, _ *proxy.AuthenticateProxyRequest) (*proxy.AuthenticateProxyResponse, error) {
	p.mu.Lock()
	p.calls++
	p.mu.Unlock()
	return &proxy.AuthenticateProxyResponse{UserInfo: &proxy.UserInfo{ID: p.user, Namespace: p.ns}}, nil
}

// OnConnected satisfies the connect-time hook so a full connect (which
// finishConnect drives) works against this stub.
func (p *countingAuthProxy) OnConnected(_ context.Context, _ *proxy.OnConnectedProxyRequest) (*proxy.OnConnectedProxyResponse, error) {
	return &proxy.OnConnectedProxyResponse{}, nil
}

func (p *countingAuthProxy) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// requireServerBusyRedirect asserts the first wire frame of a reject is the
// Redirect{SERVER_BUSY} envelope carrying the expected retry guidance.
func requireServerBusyRedirect(t *testing.T, transport *mockTransport, wantRetry time.Duration) {
	t.Helper()
	require.Equal(t, 1, transport.getMessageCount(), "only the Redirect envelope must precede the coded close")
	var out clientpb.OutboundMessage
	require.NoError(t, JSONMarshaler{}.Unmarshal(transport.getMessage(0), &out))
	redirect := out.GetRedirect()
	require.NotNil(t, redirect, "first frame must be a Redirect envelope")
	assert.Equal(t, clientpb.RedirectReason_REDIRECT_REASON_SERVER_BUSY, redirect.GetReason())
	if wantRetry == 0 {
		retryMs := redirect.GetRetryAfterMs()
		assert.GreaterOrEqual(t, retryMs, uint32(time.Second/time.Millisecond))
		assert.LessOrEqual(t, retryMs, uint32((5*time.Second)/time.Millisecond))
	} else {
		assert.Equal(t, uint32(wantRetry/time.Millisecond), redirect.GetRetryAfterMs())
	}
}

// requireServerBusyClose asserts the transport closed with the coded 3515.
func requireServerBusyClose(t *testing.T, transport *mockTransport) {
	t.Helper()
	transport.mu.Lock()
	closeReason := transport.closeReason
	transport.mu.Unlock()
	require.Equal(t, uint32(3515), closeReason.Code, "transport must close with DisconnectServerBusy")
}

// TestNewClient_AdmissionRejected_SendsRedirectThenCloses pins the S1M-14
// reject sequence on a connection no session exists for (design §3.3 准入
// 控制): the Redirect{SERVER_BUSY} envelope goes out first, the transport
// then closes with the coded 3515, and no Session is built — the auth
// backend is never consulted.
func TestNewClient_AdmissionRejected_SendsRedirectThenCloses(t *testing.T) {
	rt := newFakeRuntime()
	rt.admitDenied.Store(true)
	rt.admitRetryAfter = 3 * time.Second
	auth := &countingAuthProxy{user: "user-1", ns: "ns"}
	rt.authProxy = auth

	transport := &mockTransport{}
	client, closeFn, err := NewClient(context.Background(), rt, transport, JSONMarshaler{})
	require.Error(t, err)
	require.Nil(t, client)
	require.Nil(t, closeFn)

	var busy *ServerBusyError
	require.ErrorAs(t, err, &busy)
	require.Equal(t, 3*time.Second, busy.RetryAfter)

	requireServerBusyRedirect(t, transport, 3*time.Second)
	requireServerBusyClose(t, transport)
	assert.Equal(t, 0, auth.callCount(), "a rejected connection must not consume the auth backend")
	assert.Equal(t, int32(1), rt.admitCalls.Load())
}

// TestHandleConnect_ResumeBusy_SendsRedirectAnd3515 pins the resume
// fast-fail rendering on a live session: the runtime layer's ServerBusyError
// becomes Redirect{SERVER_BUSY, retry_after} → 3515 → transport close, and
// the auth backend was consulted exactly once (the reject happens after
// authentication, at the resume budget point).
func TestHandleConnect_ResumeBusy_SendsRedirectAnd3515(t *testing.T) {
	ctx := context.Background()
	rt := newFakeRuntime()
	rt.requireAuth = true
	rt.serverNamespace = "ns"
	auth := &countingAuthProxy{user: "user-1", ns: "ns"}
	rt.authProxy = auth
	rt.resumeBusyAfter = 3 * time.Second

	transport := &mockTransport{}
	sess, closeFn, err := NewClient(ctx, rt, transport, JSONMarshaler{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })

	err = sess.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:   "2.0.0",
			ClientId:  "client-x",
			Token:     "tok",
			SessionId: "sess-remote",
		}},
	})
	require.NoError(t, err, "HandleMessage consumes the Disconnect and closes")

	assert.Equal(t, 1, auth.callCount(), "exactly one auth call before the resume reject")
	requireServerBusyRedirect(t, transport, 3*time.Second)
	requireServerBusyClose(t, transport)
}

// TestHandleConnect_PendingWindow tracks the S1M-14 pending slot across the
// connect: admitted (+1 pending, +1 total), Connected sent (−1 pending,
// total held), connection teardown (−1 total).
func TestHandleConnect_PendingWindow(t *testing.T) {
	ctx := context.Background()
	rt := newFakeRuntime()
	transport := &mockTransport{}
	sess, closeFn, err := NewClient(ctx, rt, transport, JSONMarshaler{})
	require.NoError(t, err)

	pending, total := rt.admissionSlotCounts()
	assert.Equal(t, 1, pending, "admission must hold the pending slot")
	assert.Equal(t, 1, total, "admission must hold the total slot")

	require.NoError(t, sess.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:  "2.0.0",
			ClientId: "client-x",
		}},
	}))

	pending, total = rt.admissionSlotCounts()
	assert.Equal(t, 0, pending, "Connected must release the pending slot")
	assert.Equal(t, 1, total, "the total slot lives until the connection closes")

	require.NoError(t, closeFn())
	pending, total = rt.admissionSlotCounts()
	assert.Equal(t, 0, pending)
	assert.Equal(t, 0, total, "the close func backstop must release the total slot")
}

// TestNewClient_AdmissionBackstop_CloseWithoutConnect pins the backstop: a
// connection admitted but abandoned before Connect releases both slots when
// its close func (read-loop exit) runs.
func TestNewClient_AdmissionBackstop_CloseWithoutConnect(t *testing.T) {
	rt := newFakeRuntime()
	transport := &mockTransport{}
	_, closeFn, err := NewClient(context.Background(), rt, transport, JSONMarshaler{})
	require.NoError(t, err)

	pending, total := rt.admissionSlotCounts()
	assert.Equal(t, 1, pending)
	assert.Equal(t, 1, total)

	require.NoError(t, closeFn())
	pending, total = rt.admissionSlotCounts()
	assert.Equal(t, 0, pending)
	assert.Equal(t, 0, total)
}

// TestNewClient_RepeatedConnections_PendingAlwaysReleased admits several
// connections and completes a connect on each: every Connected releases its
// pending slot while every total slot stays held until its close func runs,
// so the counters never drift (0 = unlimited on the runtime side is pinned
// by internal/runtime's admission tests).
func TestNewClient_RepeatedConnections_PendingAlwaysReleased(t *testing.T) {
	ctx := context.Background()
	rt := newFakeRuntime()
	var closeFns []func() error
	t.Cleanup(func() {
		for _, fn := range closeFns {
			_ = fn()
		}
	})

	for i := 0; i < 10; i++ {
		sess, closeFn, err := NewClient(ctx, rt, &mockTransport{}, JSONMarshaler{})
		require.NoError(t, err)
		closeFns = append(closeFns, closeFn)
		require.NoError(t, sess.HandleMessage(ctx, &clientpb.InboundMessage{
			Id: "connect-1",
			Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
				Version:  "2.0.0",
				ClientId: "client-x",
			}},
		}))
		pending, total := rt.admissionSlotCounts()
		assert.Equal(t, 0, pending, "each Connected must release its pending slot")
		assert.Equal(t, i+1, total, "each live connection holds exactly one total slot")
	}
}

// TestHandleConnect_LocalResumeTicketLifetime pins the S1M-14 ticket
// ownership across a local takeover: the resuming connection's pending slot
// ends at its Connected frame and its total slot at its own close func; the
// OLD connection's close func must release the OLD connection's ticket —
// never the resuming connection's. A ticket moved onto the resumed session
// object would overwrite the old connection's still-held ticket (leaking
// its total slot forever under max_connections) and then be released early
// by the old connection's close func, so every local takeover would
// permanently eat one admission slot.
func TestHandleConnect_LocalResumeTicketLifetime(t *testing.T) {
	ctx := context.Background()
	rt := newFakeRuntime()
	rt.requireAuth = true
	rt.serverNamespace = "ns"
	auth := &countingAuthProxy{user: "user-1", ns: "ns"}
	rt.authProxy = auth

	first, closeFirst, err := NewClient(ctx, rt, &mockTransport{}, JSONMarshaler{})
	require.NoError(t, err)
	require.NoError(t, first.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:  "2.0.0",
			ClientId: "client-old",
			Token:    "tok",
		}},
	}))
	sessionID := first.SessionID()

	// A second connection resumes the first's session (local takeover).
	// Both connections still hold their total slots here: the old one's
	// close func has not run yet (its transport was only Detached).
	second, closeSecond, err := NewClient(ctx, rt, &mockTransport{}, JSONMarshaler{})
	require.NoError(t, err)
	require.NoError(t, second.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-2",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:   "2.0.0",
			ClientId:  "client-new",
			Token:     "tok",
			SessionId: sessionID,
		}},
	}))
	pending, total := rt.admissionSlotCounts()
	require.Zero(t, pending, "each Connected released its own pending slot")
	require.Equal(t, 2, total, "both connections' total slots are still held")

	// Both connections' lifetimes end: the old connection's close func
	// releases the OLD ticket, the resuming connection's its own — a local
	// takeover must neither leak nor misattribute a slot.
	require.NoError(t, closeFirst())
	require.NoError(t, closeSecond())
	pending, total = rt.admissionSlotCounts()
	assert.Zero(t, pending)
	assert.Zero(t, total, "both tickets must be back: neither the old nor the resuming connection's slot may leak")
}
