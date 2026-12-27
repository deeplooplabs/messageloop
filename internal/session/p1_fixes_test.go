package session

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"

	"github.com/deeplooplabs/messageloop/internal/proxy"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// failingAuthProxy rejects every authentication with a transport-style error.
type failingAuthProxy struct {
	proxy.Proxy
}

func (p *failingAuthProxy) Authenticate(context.Context, *proxy.AuthenticateProxyRequest) (*proxy.AuthenticateProxyResponse, error) {
	return nil, errors.New("backend unavailable")
}

// fixedAuthProxy authenticates every token as a fixed user+namespace.
type fixedAuthProxy struct {
	proxy.Proxy
	user string
	ns   string
}

func (p *fixedAuthProxy) Authenticate(_ context.Context, _ *proxy.AuthenticateProxyRequest) (*proxy.AuthenticateProxyResponse, error) {
	return &proxy.AuthenticateProxyResponse{UserInfo: &proxy.UserInfo{ID: p.user, Namespace: p.ns}}, nil
}

// recordingDisconnectProxy records every OnDisconnected session id the
// session layer forwards to the backend.
type recordingDisconnectProxy struct {
	proxy.Proxy
	mu    sync.Mutex
	calls []string
}

func (p *recordingDisconnectProxy) OnDisconnected(_ context.Context, req *proxy.OnDisconnectedProxyRequest) (*proxy.OnDisconnectedProxyResponse, error) {
	p.mu.Lock()
	p.calls = append(p.calls, req.Identity.SessionID)
	p.mu.Unlock()
	return &proxy.OnDisconnectedProxyResponse{}, nil
}

func (p *recordingDisconnectProxy) sessionIDs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.calls...)
}

// TestSession_AuthFailureNeverForwardsClientSessionID pins the P1-2 fix: a
// connect that fails authentication must close with the server-generated
// session id. Before the fix the client-supplied id was staged into
// c.session before authentication, so every early failure path forwarded an
// arbitrary attacker-chosen session id to the backend's OnDisconnected —
// any connect-capable client could make the backend believe any session
// "disconnected".
func TestSession_AuthFailureNeverForwardsClientSessionID(t *testing.T) {
	ctx := context.Background()
	rt := newFakeRuntime()
	rt.requireAuth = true
	rt.serverNamespace = "ns"
	rt.authProxy = &failingAuthProxy{}
	disc := &recordingDisconnectProxy{}
	rt.disconnectProxy = disc

	transport := &mockTransport{}
	sess, _, err := NewClient(ctx, rt, transport, JSONMarshaler{})
	require.NoError(t, err)
	serverID := sess.SessionID()
	require.NotEqual(t, "victim-sess", serverID)

	err = sess.handleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:   "2.0.0",
			ClientId:  "client-x",
			Token:     "whatever",
			SessionId: "victim-sess",
		}},
	})
	require.ErrorIs(t, err, DisconnectInvalidToken, "a failed authentication must fail the connect")

	// D8: the AUTH_ERROR envelope carries the fixed copy — the proxy failure
	// text ("backend unavailable") stays in the server log.
	require.Equal(t, 1, transport.getMessageCount(), "exactly one AUTH_ERROR envelope precedes the close")
	var out clientpb.OutboundMessage
	require.NoError(t, (JSONMarshaler{}).Unmarshal(transport.getMessage(0), &out))
	authErr := out.GetError()
	require.NotNil(t, authErr, "the pre-close frame must be the AUTH_ERROR envelope")
	assert.Equal(t, "AUTH_ERROR", authErr.GetCode())
	assert.Equal(t, "authentication failed", authErr.GetMessage())
	assert.NotContains(t, authErr.GetMessage(), "backend unavailable",
		"the raw proxy error must never reach the wire")
	assert.Equal(t, "connect-1", out.Id, "the AUTH_ERROR envelope must echo the request ID")

	require.NotContains(t, disc.sessionIDs(), "victim-sess",
		"the forged session id must never reach the backend's OnDisconnected")
	assert.Equal(t, serverID, sess.SessionID(), "the session keeps its server-generated id")
}

// TestSession_TakeoverDenialNeverForwardsVictimSessionID pins the P1-2
// fix's second half: an authenticated user denied a cross-user takeover
// must not hand the victim's session id to the backend either — the denial
// path closes THIS connection, not the victim's session, and the backend
// must not be told the victim session "disconnected".
func TestSession_TakeoverDenialNeverForwardsVictimSessionID(t *testing.T) {
	ctx := context.Background()
	rt := newFakeRuntime()
	rt.requireAuth = true
	rt.serverNamespace = "ns"
	rt.authProxy = &fixedAuthProxy{user: "user-attacker", ns: "ns"}
	disc := &recordingDisconnectProxy{}
	rt.disconnectProxy = disc

	// The victim's session lives in the hub, owned by another user.
	victimTransport := &mockTransport{}
	victim, _, err := NewClient(ctx, rt, victimTransport, JSONMarshaler{})
	require.NoError(t, err)
	victim.ForceTestIDs("victim-sess", "user-victim", "client-victim")
	require.NoError(t, rt.hub.Add(victim))

	transport := &mockTransport{}
	attacker, _, err := NewClient(ctx, rt, transport, JSONMarshaler{})
	require.NoError(t, err)

	err = attacker.handleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-2",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:   "2.0.0",
			ClientId:  "client-attacker",
			Token:     "token",
			SessionId: "victim-sess",
		}},
	})
	require.ErrorIs(t, err, DisconnectInvalidToken, "a cross-user takeover must be denied")

	require.NotContains(t, disc.sessionIDs(), "victim-sess",
		"the victim's session id must never reach the backend's OnDisconnected via the denial path")
	// The victim session is untouched: still attached, still in the hub.
	assert.Equal(t, victim, rt.hub.LookupSession("victim-sess"))
	assert.False(t, victimTransport.closed, "the victim's transport must not be torn down by the denied takeover")
}

// TestSession_TakeoverDisarmsStalePingDeadline pins the P1-3 fix: Detach and
// Attach must disarm the ping deadline. Before the fix a local resume that
// completed within the old deadline's window left the stale timer standing;
// it fired against the freshly attached connection and killed it with 3511
// before any inbound frame or new ping could disarm it.
func TestSession_TakeoverDisarmsStalePingDeadline(t *testing.T) {
	ctx := context.Background()
	rt := newFakeRuntime()

	transport := &mockTransport{}
	sess, _, err := NewClient(ctx, rt, transport, JSONMarshaler{})
	require.NoError(t, err)
	sess.ForceTestIDs("sess-ping", "user-1", "client-1")

	// The old heartbeat's armed deadline (as the ping loop leaves it).
	// armPingDeadline takes c.mu itself.
	sess.armPingDeadline(80 * time.Millisecond)
	sess.mu.RLock()
	require.NotNil(t, sess.pingDeadline)
	sess.mu.RUnlock()

	// The takeover sequence: Detach (old attachment torn) then Attach (new).
	sess.Detach(Disconnect{})
	sess.mu.RLock()
	require.Nil(t, sess.pingDeadline, "Detach must disarm the ping deadline")
	sess.mu.RUnlock()

	newTransport := &mockTransport{}
	require.NoError(t, sess.Attach(&Attachment{Transport: newTransport, Marshaler: JSONMarshaler{}}))

	// The stale deadline's window elapses: the fresh connection must stay up.
	time.Sleep(150 * time.Millisecond)
	sess.mu.RLock()
	state := sess.state
	sess.mu.RUnlock()
	require.NotEqual(t, SessionClosed, state, "the stale ping deadline must not kill the resumed session")
	newTransport.mu.Lock()
	closes := newTransport.closeCount
	newTransport.mu.Unlock()
	require.Equal(t, 0, closes, "no 3511 close may reach the resumed attachment")
}

// TestSession_IdentityRaceFreeOnSurveyPresenceAndLimiter extends the
// identitySnapshot regression (P1-1): the survey and presence-query ACL
// reads went through c.user unlocked, and the publish limiter pointer was
// read unlocked — all three raced a local resume's identity rewrite. Under
// -race this fails on the pre-fix code.
func TestSession_IdentityRaceFreeOnSurveyPresenceAndLimiter(t *testing.T) {
	ctx := context.Background()
	rt := newFakeRuntime()
	transport := &mockTransport{}
	c, _, err := NewClient(ctx, rt, transport, JSONMarshaler{})
	require.NoError(t, err)
	c.ForceTestIDs("sess-race", "user-1", "client-1")
	c.MarkAuthenticated()
	require.NoError(t, rt.hub.Add(c))
	c.mu.Lock()
	c.namespace = "ns"
	c.mu.Unlock()
	_, err = rt.hub.AddSub("ns:ch", Subscriber{Session: c})
	require.NoError(t, err)

	stop := make(chan struct{})
	var writer sync.WaitGroup
	writer.Add(1)
	go func() {
		defer writer.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			// The resume path's write shape: identity triple, namespace and
			// the per-user publish limiter, all under c.mu.
			c.mu.Lock()
			c.client = "client-2"
			c.session = "sess-race-2"
			c.user = "user-2"
			c.namespace = "ns"
			c.publishLimiter = rate.NewLimiter(rate.Limit(1000), 1000)
			c.mu.Unlock()
			time.Sleep(time.Microsecond)
		}
	}()

	for i := 0; i < 120; i++ {
		_ = c.HandleMessage(ctx, &clientpb.InboundMessage{
			Id: fmt.Sprintf("pub-%d", i),
			Envelope: &clientpb.InboundMessage_Publish{Publish: &clientpb.Publish{
				Channel: "ns:ch",
				Payload: &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "x"}},
			}},
		})
		_ = c.HandleMessage(ctx, &clientpb.InboundMessage{
			Id: fmt.Sprintf("survey-%d", i),
			Envelope: &clientpb.InboundMessage_SurveyRequest{SurveyRequest: &clientpb.SurveyRequest{
				Channel: "ns:ch",
			}},
		})
		_ = c.HandleMessage(ctx, &clientpb.InboundMessage{
			Id: fmt.Sprintf("presence-%d", i),
			Envelope: &clientpb.InboundMessage_PresenceQuery{PresenceQuery: &clientpb.PresenceQuery{
				Channel: "ns:ch",
			}},
		})
	}
	close(stop)
	writer.Wait()
}

// --- PRR-06: proxy hook explicit identity, $on_* routing methods and
// --- Authenticate request metadata -----------------------------------------
//
// The stubs and tests below pin the PRR-06 contract: every lifecycle hook
// request carries the explicit SessionIdentity block, the routed hooks use
// their own $on_* methods (an ACL-routed proxy no longer receives hook
// traffic), OnDisconnected carries the disconnect code/reason, and the
// Authenticate request forwards the transport's optional RequestMetadata
// (HTTP handshake headers/query; empty on transports without one).

// hookRecordingProxy records every hook request it receives. It doubles as
// the auth proxy so OnConnected (which always reaches the authenticating
// proxy) lands in the same recorder. Embedded Proxy provides the remaining
// interface methods as nil-backed stubs — only the methods a test drives are
// ever called.
type hookRecordingProxy struct {
	proxy.Proxy
	mu                sync.Mutex
	authCalls         []*proxy.AuthenticateProxyRequest
	connectedCalls    []*proxy.OnConnectedProxyRequest
	subscribedCalls   []*proxy.OnSubscribedProxyRequest
	unsubCalls        []*proxy.OnUnsubscribedProxyRequest
	disconnectedCalls []*proxy.OnDisconnectedProxyRequest
	// authUser/authNs decide the Authenticate answer.
	authUser string
	authNs   string
}

func (p *hookRecordingProxy) Authenticate(_ context.Context, req *proxy.AuthenticateProxyRequest) (*proxy.AuthenticateProxyResponse, error) {
	p.mu.Lock()
	p.authCalls = append(p.authCalls, req)
	p.mu.Unlock()
	return &proxy.AuthenticateProxyResponse{UserInfo: &proxy.UserInfo{ID: p.authUser, Namespace: p.authNs}}, nil
}

func (p *hookRecordingProxy) OnConnected(_ context.Context, req *proxy.OnConnectedProxyRequest) (*proxy.OnConnectedProxyResponse, error) {
	p.mu.Lock()
	p.connectedCalls = append(p.connectedCalls, req)
	p.mu.Unlock()
	return &proxy.OnConnectedProxyResponse{}, nil
}

func (p *hookRecordingProxy) OnSubscribed(_ context.Context, req *proxy.OnSubscribedProxyRequest) (*proxy.OnSubscribedProxyResponse, error) {
	p.mu.Lock()
	p.subscribedCalls = append(p.subscribedCalls, req)
	p.mu.Unlock()
	return &proxy.OnSubscribedProxyResponse{}, nil
}

func (p *hookRecordingProxy) OnUnsubscribed(_ context.Context, req *proxy.OnUnsubscribedProxyRequest) (*proxy.OnUnsubscribedProxyResponse, error) {
	p.mu.Lock()
	p.unsubCalls = append(p.unsubCalls, req)
	p.mu.Unlock()
	return &proxy.OnUnsubscribedProxyResponse{}, nil
}

func (p *hookRecordingProxy) OnDisconnected(_ context.Context, req *proxy.OnDisconnectedProxyRequest) (*proxy.OnDisconnectedProxyResponse, error) {
	p.mu.Lock()
	p.disconnectedCalls = append(p.disconnectedCalls, req)
	p.mu.Unlock()
	return &proxy.OnDisconnectedProxyResponse{}, nil
}

// metadataTransport wraps mockTransport with the session.RequestMetadata
// optional interface, mimicking the WebSocket transport's HTTP handshake.
type metadataTransport struct {
	mockTransport
	headers map[string]string
	query   string
}

func (t *metadataTransport) RequestHeaders() map[string]string { return t.headers }
func (t *metadataTransport) RequestQuery() string              { return t.query }

// TestSession_ProxyHooksCarryExplicitIdentityAndOnMethods pins the PRR-06
// contract end to end on the session layer: the four hook requests carry the
// full SessionIdentity (OnConnected's user_id is the authenticated user, no
// longer the client id), the routed hooks resolve under $on_* (an ACL route
// method never receives them), and OnDisconnected carries the disconnect
// code and reason of the close.
func TestSession_ProxyHooksCarryExplicitIdentityAndOnMethods(t *testing.T) {
	ctx := context.Background()
	rt := newFakeRuntime()
	rt.requireAuth = true
	rt.serverNamespace = "ns"
	hooks := &hookRecordingProxy{authUser: "user-1", authNs: "ns"}
	rt.authProxy = hooks       // OnConnected receiver + $authenticate route
	rt.disconnectProxy = hooks // $on_disconnected route
	rt.hookProxy = hooks       // $on_subscribed / $on_unsubscribed routes

	sess, _, err := NewClient(ctx, rt, &mockTransport{}, JSONMarshaler{})
	require.NoError(t, err)

	err = sess.handleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:    "2.0.0",
			ClientId:   "client-9",
			ClientType: "web",
			Token:      "tok",
		}},
	})
	require.NoError(t, err)

	// OnConnected: full identity; user_id must be the authenticated user,
	// NOT connect.client_id (the pre-PRR-06 shape misfiled the client id).
	require.Len(t, hooks.connectedCalls, 1, "OnConnected fires for a token-carrying connect")
	assert.Equal(t, proxy.SessionIdentity{
		SessionID:  sess.SessionID(),
		UserID:     "user-1",
		ClientID:   "client-9",
		ClientType: "web",
		Namespace:  "ns",
	}, hooks.connectedCalls[0].Identity)
	assert.NotEqual(t, hooks.connectedCalls[0].Identity.ClientID, hooks.connectedCalls[0].Identity.UserID)

	// Subscribe → OnSubscribed under $on_subscribed with the same identity.
	err = sess.handleMessage(ctx, &clientpb.InboundMessage{
		Id: "sub-1",
		Envelope: &clientpb.InboundMessage_Subscribe{Subscribe: &clientpb.Subscribe{
			Subscriptions: []*clientpb.Subscription{{Channel: "ns:room"}},
		}},
	})
	require.NoError(t, err)
	require.Len(t, hooks.subscribedCalls, 1)
	assert.Equal(t, "ns:room", hooks.subscribedCalls[0].Channel)
	assert.Equal(t, proxy.SessionIdentity{
		SessionID:  sess.SessionID(),
		UserID:     "user-1",
		ClientID:   "client-9",
		ClientType: "web",
		Namespace:  "ns",
	}, hooks.subscribedCalls[0].Identity)

	// Unsubscribe → OnUnsubscribed under $on_unsubscribed.
	err = sess.handleMessage(ctx, &clientpb.InboundMessage{
		Id: "unsub-1",
		Envelope: &clientpb.InboundMessage_Unsubscribe{Unsubscribe: &clientpb.Unsubscribe{
			Channels: []string{"ns:room"},
		}},
	})
	require.NoError(t, err)
	require.Len(t, hooks.unsubCalls, 1)
	assert.Equal(t, "ns:room", hooks.unsubCalls[0].Channel)
	assert.Equal(t, "user-1", hooks.unsubCalls[0].Identity.UserID)

	// Close with a coded Disconnect → OnDisconnected carries code and reason.
	require.NoError(t, sess.Close(Disconnect{Code: 3504, Reason: "connection limit"}))
	require.Len(t, hooks.disconnectedCalls, 1, "OnDisconnected fires unconditionally on close")
	assert.Equal(t, uint32(3504), hooks.disconnectedCalls[0].Code)
	assert.Equal(t, "connection limit", hooks.disconnectedCalls[0].Reason)
	assert.Equal(t, proxy.SessionIdentity{
		SessionID:  sess.SessionID(),
		UserID:     "user-1",
		ClientID:   "client-9",
		ClientType: "web",
		Namespace:  "ns",
	}, hooks.disconnectedCalls[0].Identity)

	// Route discrimination: the hooks resolved under their $on_* methods and
	// no lookup ever used the legacy "disconnect" name; the subscribe method
	// is reserved for the ACL check.
	var methods []string
	for _, call := range rt.proxyCalls() {
		methods = append(methods, call.method)
	}
	assert.Contains(t, methods, SystemMethodOnSubscribed)
	assert.Contains(t, methods, SystemMethodOnUnsubscribed)
	assert.Contains(t, methods, SystemMethodOnDisconnected)
	assert.NotContains(t, methods, "disconnect", "the legacy disconnect route name is gone")
	assert.Contains(t, methods, "subscribe", "the subscribe method still serves the ACL check")
}

// TestSession_AuthenticateCarriesRequestMetadata pins the PRR-06 transport
// contract: a transport implementing session.RequestMetadata feeds the HTTP
// handshake into AuthenticateProxyRequest.Headers/.Query; a transport without
// the interface (gRPC/QUIC/KCP shape) contributes empty metadata.
func TestSession_AuthenticateCarriesRequestMetadata(t *testing.T) {
	ctx := context.Background()

	newRuntime := func() *fakeRuntime {
		rt := newFakeRuntime()
		rt.requireAuth = true
		rt.serverNamespace = "ns"
		return rt
	}

	t.Run("with RequestMetadata", func(t *testing.T) {
		rt := newRuntime()
		hooks := &hookRecordingProxy{authUser: "user-1", authNs: "ns"}
		rt.authProxy = hooks
		tr := &metadataTransport{
			headers: map[string]string{"Cookie": "session=abc", "User-Agent": "ml-test/1"},
			query:   "token=q-1&flag",
		}
		sess, _, err := NewClient(ctx, rt, tr, JSONMarshaler{})
		require.NoError(t, err)
		err = sess.handleMessage(ctx, &clientpb.InboundMessage{
			Id: "connect-1",
			Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
				Version: "2.0.0", ClientId: "client-1", Token: "tok",
			}},
		})
		require.NoError(t, err)
		require.Len(t, hooks.authCalls, 1)
		assert.Equal(t, map[string]string{"Cookie": "session=abc", "User-Agent": "ml-test/1"}, hooks.authCalls[0].Headers)
		assert.Equal(t, "token=q-1&flag", hooks.authCalls[0].Query)
	})

	t.Run("without RequestMetadata", func(t *testing.T) {
		rt := newRuntime()
		hooks := &hookRecordingProxy{authUser: "user-1", authNs: "ns"}
		rt.authProxy = hooks
		sess, _, err := NewClient(ctx, rt, &mockTransport{}, JSONMarshaler{})
		require.NoError(t, err)
		err = sess.handleMessage(ctx, &clientpb.InboundMessage{
			Id: "connect-1",
			Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
				Version: "2.0.0", ClientId: "client-1", Token: "tok",
			}},
		})
		require.NoError(t, err)
		require.Len(t, hooks.authCalls, 1)
		assert.Empty(t, hooks.authCalls[0].Headers, "a transport without the optional interface contributes no headers")
		assert.Empty(t, hooks.authCalls[0].Query, "a transport without the optional interface contributes no query")
	})
}
