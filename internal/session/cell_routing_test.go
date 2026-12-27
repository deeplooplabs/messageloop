package session

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/config"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// cellRoutingFixture is the standard two-cell table used by the S1M-19 tests:
// cell-a owns "alpha" and every "shared-" namespace, cell-b owns "beta" —
// this process is cell-a.
func cellRoutingFixture() CellRouting {
	return CellRouting{
		CellID: "cell-a",
		Cells: []config.CellConfig{
			{
				CellID:     "cell-a",
				Namespaces: []string{"alpha", "shared-*"},
				Endpoints:  config.CellEndpointsConfig{WebSocket: "cell-a-ws:8080", GRPC: "cell-a-grpc:8081"},
			},
			{
				CellID:     "cell-b",
				Namespaces: []string{"beta"},
				// quic/kcp stay unconfigured: the endpoint-follows-transport
				// test pins the empty-endpoint redirect form.
				Endpoints: config.CellEndpointsConfig{WebSocket: "cell-b-ws:9080", GRPC: "cell-b-grpc:9081"},
			},
		},
	}
}

// installCellRouting installs r and restores the unset (no routing) state
// when the test finishes, so the package-level snapshot never leaks between
// tests.
func installCellRouting(t *testing.T, r CellRouting) {
	t.Helper()
	SetCellRouting(r)
	t.Cleanup(func() { SetCellRouting(CellRouting{}) })
}

// requireWrongCellReject pins the full S1M-19 reject sequence on a live
// session: exactly one frame — the Redirect{WRONG_CELL} envelope carrying
// the owning cell's endpoint — then the coded 3516 close, and the
// redirects_sent_total{reason="wrong_cell"} counter advanced by n.
func requireWrongCellReject(t *testing.T, transport *mockTransport, wantEndpoint string, rt *fakeRuntime) {
	t.Helper()
	require.Equal(t, 1, transport.getMessageCount(), "only the Redirect envelope must precede the coded close")
	var out clientpb.OutboundMessage
	require.NoError(t, JSONMarshaler{}.Unmarshal(transport.getMessage(0), &out))
	redirect := out.GetRedirect()
	require.NotNil(t, redirect, "first frame must be a Redirect envelope")
	assert.Equal(t, clientpb.RedirectReason_REDIRECT_REASON_WRONG_CELL, redirect.GetReason())
	assert.Equal(t, wantEndpoint, redirect.GetEndpoint())
	transport.mu.Lock()
	closeReason := transport.closeReason
	transport.mu.Unlock()
	assert.Equal(t, uint32(3516), closeReason.Code, "the wrong-cell reject closes with DisconnectServerDraining")
	assert.Equal(t, 1.0, testutil.ToFloat64(rt.metrics.RedirectsSent.WithLabelValues("wrong_cell")),
		"the send point must count redirects_sent_total{reason=\"wrong_cell\"}")
}

// TestHandleConnect_WrongCellNamespaceRedirect pins the connect routing
// checkpoint (design §3.6:393): a connect whose auth-resolved namespace
// belongs to another cell gets Redirect{WRONG_CELL, endpoint = that cell's
// address for THIS connection's transport} and then the 3516 close — no
// Connected frame, no session state change.
func TestHandleConnect_WrongCellNamespaceRedirect(t *testing.T) {
	ctx := context.Background()
	installCellRouting(t, cellRoutingFixture())
	rt := newFakeRuntime()
	rt.requireAuth = true
	rt.authProxy = &countingAuthProxy{user: "user-1", ns: "beta"}

	transport := &mockTransport{}
	sess, closeFn, err := NewClient(ctx, rt, transport, JSONMarshaler{}, WithProtocol("ws"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })

	err = sess.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:  "2.0.0",
			ClientId: "client-x",
			Token:    "tok",
		}},
	})
	require.NoError(t, err, "HandleMessage consumes the 3516 disconnect and closes")

	requireWrongCellReject(t, transport, "cell-b-ws:9080", rt)
	transport.mu.Lock()
	closed := transport.closed
	transport.mu.Unlock()
	assert.True(t, closed, "the transport must be closed")
}

// TestHandleConnect_WrongCellEndpointFollowsTransport pins the endpoint
// selection: the Redirect carries the owning cell's address for the
// connection's own transport protocol (grpc here), and an entry without that
// transport's address redirects with an empty endpoint.
func TestHandleConnect_WrongCellEndpointFollowsTransport(t *testing.T) {
	ctx := context.Background()
	installCellRouting(t, cellRoutingFixture())
	rt := newFakeRuntime()
	rt.requireAuth = true
	rt.authProxy = &countingAuthProxy{user: "user-1", ns: "beta"}

	transport := &mockTransport{}
	sess, closeFn, err := NewClient(ctx, rt, transport, JSONMarshaler{}, WithProtocol("grpc"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })

	err = sess.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:  "2.0.0",
			ClientId: "client-x",
			Token:    "tok",
		}},
	})
	require.NoError(t, err, "HandleMessage consumes the 3516 disconnect and closes")
	requireWrongCellReject(t, transport, "cell-b-grpc:9081", rt)

	// cell-b's entry has no quic address: a quic connection into cell-b's
	// namespace still redirects, with an empty endpoint.
	rt2 := newFakeRuntime()
	rt2.requireAuth = true
	rt2.authProxy = &countingAuthProxy{user: "user-1", ns: "beta"}
	transport2 := &mockTransport{}
	sess2, closeFn2, err := NewClient(ctx, rt2, transport2, JSONMarshaler{}, WithProtocol("quic"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn2() })
	err = sess2.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-2",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:  "2.0.0",
			ClientId: "client-x",
			Token:    "tok",
		}},
	})
	require.NoError(t, err, "HandleMessage consumes the 3516 disconnect and closes")
	requireWrongCellReject(t, transport2, "", rt2)
}

// TestHandleConnect_OwnCellNamespaceConnects pins the pass-through half of
// the connect checkpoint: a namespace this cell owns (exact and prefix glob
// forms) connects normally, and the Connected frame echoes this process's
// cell identity.
func TestHandleConnect_OwnCellNamespaceConnects(t *testing.T) {
	for _, ns := range []string{"alpha", "shared-team1"} {
		ctx := context.Background()
		installCellRouting(t, cellRoutingFixture())
		rt := newFakeRuntime()
		rt.requireAuth = true
		rt.authProxy = &countingAuthProxy{user: "user-1", ns: ns}

		transport := &mockTransport{}
		sess, closeFn, err := NewClient(ctx, rt, transport, JSONMarshaler{})
		require.NoError(t, err)
		t.Cleanup(func() { _ = closeFn() })

		require.NoError(t, sess.HandleMessage(ctx, &clientpb.InboundMessage{
			Id: "connect-1",
			Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
				Version:  "2.0.0",
				ClientId: "client-x",
				Token:    "tok",
			}},
		}))
		require.Equal(t, 1, transport.getMessageCount(), "an in-cell connect sends Connected alone")
		var out clientpb.OutboundMessage
		require.NoError(t, JSONMarshaler{}.Unmarshal(transport.getMessage(0), &out))
		connected := out.GetConnected()
		require.NotNil(t, connected)
		assert.Equal(t, "cell-a", connected.GetCellId(), "Connected echoes cluster.cell_id")
		assert.Equal(t, 0.0, testutil.ToFloat64(rt.metrics.RedirectsSent.WithLabelValues("wrong_cell")))
	}
}

// TestHandleConnect_UnclaimedNamespaceFollowsTodayPath pins the no-match
// semantics (design §3.6:393 "沿用现有的命名空间拒绝路径"): with a table
// configured, a namespace no entry claims is not cell-routed — the connect
// follows today's path (which has no connect-face namespace allow-list; the
// per-channel session boundary guards stay the rejection path).
func TestHandleConnect_UnclaimedNamespaceFollowsTodayPath(t *testing.T) {
	ctx := context.Background()
	installCellRouting(t, cellRoutingFixture())
	rt := newFakeRuntime()
	rt.requireAuth = true
	rt.authProxy = &countingAuthProxy{user: "user-1", ns: "gamma"}

	transport := &mockTransport{}
	sess, closeFn, err := NewClient(ctx, rt, transport, JSONMarshaler{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })

	require.NoError(t, sess.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:  "2.0.0",
			ClientId: "client-x",
			Token:    "tok",
		}},
	}))
	require.Equal(t, 1, transport.getMessageCount(), "an unclaimed namespace connects normally")
	assert.NotNil(t, JSONUnmarshalConnected(t, transport), "the frame is Connected")
	assert.Equal(t, 0.0, testutil.ToFloat64(rt.metrics.RedirectsSent.WithLabelValues("wrong_cell")))
}

// TestHandleConnect_RollbackNoCellsPassthrough pins the rollback invariant
// (design §3.6:696): with cluster.cells unconfigured (the empty snapshot),
// both a foreign-namespace connect and a foreign-cell resume pass through
// exactly as before S1M-19.
func TestHandleConnect_RollbackNoCellsPassthrough(t *testing.T) {
	ctx := context.Background()
	// Install an identity but NO table — the rollback form (cells empty).
	installCellRouting(t, CellRouting{CellID: "cell-a"})
	rt := newFakeRuntime()
	rt.requireAuth = true
	rt.authProxy = &countingAuthProxy{user: "user-1", ns: "beta"}

	// Foreign-namespace connect: no table, no routing, normal connect.
	transport := &mockTransport{}
	sess, closeFn, err := NewClient(ctx, rt, transport, JSONMarshaler{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })
	require.NoError(t, sess.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:  "2.0.0",
			ClientId: "client-x",
			Token:    "tok",
		}},
	}))
	require.Equal(t, 1, transport.getMessageCount())
	assert.NotNil(t, JSONUnmarshalConnected(t, transport))
	assert.Equal(t, 0.0, testutil.ToFloat64(rt.metrics.RedirectsSent.WithLabelValues("wrong_cell")))

	// Foreign-cell resume echo: no table, normal resume flow (the session is
	// unknown → the remote-resume path runs; the fake's resume stub returns
	// not-resumed and the connect proceeds as fresh).
	rt2 := newFakeRuntime()
	rt2.requireAuth = true
	rt2.authProxy = &countingAuthProxy{user: "user-1", ns: "beta"}
	transport2 := &mockTransport{}
	sess2, closeFn2, err := NewClient(ctx, rt2, transport2, JSONMarshaler{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn2() })
	require.NoError(t, sess2.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-2",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:   "2.0.0",
			ClientId:  "client-x",
			Token:     "tok",
			SessionId: "sess-remote-1",
			CellId:    "cell-b",
		}},
	}))
	require.Equal(t, 1, transport2.getMessageCount())
	assert.NotNil(t, JSONUnmarshalConnected(t, transport2), "an unconfigured table never redirects a resume")
	assert.Equal(t, 0.0, testutil.ToFloat64(rt2.metrics.RedirectsSent.WithLabelValues("wrong_cell")))
}

// TestHandleConnect_NeverInstalledSnapshotEchoesDefault pins the Connected
// echo's fallback: a session plane with no installed snapshot (unit tests,
// runtimes without cmd wiring) still carries the config.DefaultCellID
// identity.
func TestHandleConnect_NeverInstalledSnapshotEchoesDefault(t *testing.T) {
	ctx := context.Background()
	installCellRouting(t, CellRouting{})
	rt := newFakeRuntime()
	transport := &mockTransport{}
	sess, closeFn, err := NewClient(ctx, rt, transport, JSONMarshaler{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })

	require.NoError(t, sess.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:  "2.0.0",
			ClientId: "client-x",
		}},
	}))
	connected := JSONUnmarshalConnected(t, transport)
	require.NotNil(t, connected)
	assert.Equal(t, "default", connected.GetCellId(), "the echo defaults to config.DefaultCellID")
}

// TestHandleConnect_ResumeForeignCellRedirects pins the resume routing
// checkpoint (design §3.6:394): a resume echoing a foreign cell id the table
// knows redirects home — before any hub lookup or takeover traffic. The
// echo-carrying session stays untouched.
func TestHandleConnect_ResumeForeignCellRedirects(t *testing.T) {
	ctx := context.Background()
	installCellRouting(t, cellRoutingFixture())
	rt := newFakeRuntime()
	rt.requireAuth = true
	rt.authProxy = &countingAuthProxy{user: "user-1", ns: "alpha"}

	// The session being resumed lives in the hub, owned by this cell.
	victimTransport := &mockTransport{}
	victim, _, err := NewClient(ctx, rt, victimTransport, JSONMarshaler{})
	require.NoError(t, err)
	victim.ForceTestIDs("sess-victim", "user-1", "client-1")
	require.NoError(t, rt.hub.Add(victim))

	transport := &mockTransport{}
	sess, closeFn, err := NewClient(ctx, rt, transport, JSONMarshaler{}, WithProtocol("ws"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })

	err = sess.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:   "2.0.0",
			ClientId:  "client-x",
			Token:     "tok",
			SessionId: "sess-victim",
			CellId:    "cell-b",
		}},
	})
	require.NoError(t, err, "HandleMessage consumes the 3516 disconnect and closes")

	requireWrongCellReject(t, transport, "cell-b-ws:9080", rt)
	// No takeover traffic reached the victim: still attached, still in the
	// hub, its transport never closed.
	assert.Equal(t, victim, rt.hub.LookupSession("sess-victim"))
	victimTransport.mu.Lock()
	victimClosed := victimTransport.closed
	victimTransport.mu.Unlock()
	assert.False(t, victimClosed, "the resumed session's transport must not be torn down")
}

// TestHandleConnect_ResumeForeignCellUnknownToTableResumes pins the
// not-a-target form: a foreign cell id the table does not list follows the
// normal resume flow (design §3.6:394 — "otherwise ... the normal resume
// flow"). The table-local resume proceeds and the Connected echo carries the
// own identity.
func TestHandleConnect_ResumeForeignCellUnknownToTableResumes(t *testing.T) {
	ctx := context.Background()
	installCellRouting(t, cellRoutingFixture())
	rt := newFakeRuntime()
	rt.requireAuth = true
	rt.authProxy = &countingAuthProxy{user: "user-1", ns: "alpha"}

	victimTransport := &mockTransport{}
	victim, _, err := NewClient(ctx, rt, victimTransport, JSONMarshaler{})
	require.NoError(t, err)
	victim.ForceTestIDs("sess-victim", "user-1", "client-1")
	require.NoError(t, rt.hub.Add(victim))

	transport := &mockTransport{}
	sess, closeFn, err := NewClient(ctx, rt, transport, JSONMarshaler{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })

	require.NoError(t, sess.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:   "2.0.0",
			ClientId:  "client-1",
			Token:     "tok",
			SessionId: "sess-victim",
			CellId:    "cell-zzz",
		}},
	}))
	connected := JSONUnmarshalConnected(t, transport)
	require.NotNil(t, connected)
	assert.True(t, connected.GetResumed(), "an unknown cell id resumes normally (local takeover)")
	assert.Equal(t, "cell-a", connected.GetCellId())
	assert.Equal(t, 0.0, testutil.ToFloat64(rt.metrics.RedirectsSent.WithLabelValues("wrong_cell")))
}

// TestHandleConnect_ResumeOwnCellAndEmptyEchoResume pins the pass-through
// forms of the resume checkpoint: an own-cell echo and an empty echo both
// follow the normal (local) resume flow.
func TestHandleConnect_ResumeOwnCellAndEmptyEchoResume(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cellID string
	}{
		{name: "own cell echo", cellID: "cell-a"},
		{name: "empty echo (fresh-connect form)", cellID: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			installCellRouting(t, cellRoutingFixture())
			rt := newFakeRuntime()
			rt.requireAuth = true
			rt.authProxy = &countingAuthProxy{user: "user-1", ns: "alpha"}

			victimTransport := &mockTransport{}
			victim, _, err := NewClient(ctx, rt, victimTransport, JSONMarshaler{})
			require.NoError(t, err)
			victim.ForceTestIDs("sess-victim", "user-1", "client-1")
			require.NoError(t, rt.hub.Add(victim))

			transport := &mockTransport{}
			sess, closeFn, err := NewClient(ctx, rt, transport, JSONMarshaler{})
			require.NoError(t, err)
			t.Cleanup(func() { _ = closeFn() })

			require.NoError(t, sess.HandleMessage(ctx, &clientpb.InboundMessage{
				Id: "connect-1",
				Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
					Version:   "2.0.0",
					ClientId:  "client-1",
					Token:     "tok",
					SessionId: "sess-victim",
					CellId:    tc.cellID,
				}},
			}))
			connected := JSONUnmarshalConnected(t, transport)
			require.NotNil(t, connected)
			assert.True(t, connected.GetResumed(), "the normal local resume flow ran")
			assert.Equal(t, "cell-a", connected.GetCellId())
			assert.Equal(t, 0.0, testutil.ToFloat64(rt.metrics.RedirectsSent.WithLabelValues("wrong_cell")))
		})
	}
}

// TestHandleConnect_WrongCellBeatsForeignCellResume pins the checkpoint
// order: a resume that both resolves a foreign namespace AND echoes a
// foreign cell id hits the connect routing checkpoint first (namespace
// ownership is the stronger invariant; the connect checkpoint precedes the
// resume block). The endpoint comes from the namespace owner's entry.
func TestHandleConnect_WrongCellBeatsForeignCellResume(t *testing.T) {
	ctx := context.Background()
	installCellRouting(t, cellRoutingFixture())
	rt := newFakeRuntime()
	rt.requireAuth = true
	rt.authProxy = &countingAuthProxy{user: "user-1", ns: "beta"}

	transport := &mockTransport{}
	sess, closeFn, err := NewClient(ctx, rt, transport, JSONMarshaler{}, WithProtocol("ws"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })

	err = sess.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version:   "2.0.0",
			ClientId:  "client-x",
			Token:     "tok",
			SessionId: "sess-anywhere",
			CellId:    "cell-b",
		}},
	})
	require.NoError(t, err, "HandleMessage consumes the 3516 disconnect and closes")
	requireWrongCellReject(t, transport, "cell-b-ws:9080", rt)
}

// JSONUnmarshalConnected decodes the first frame on the transport and
// returns its Connected envelope (nil when it is not one).
func JSONUnmarshalConnected(t *testing.T, transport *mockTransport) *clientpb.Connected {
	t.Helper()
	require.Equal(t, 1, transport.getMessageCount())
	var out clientpb.OutboundMessage
	require.NoError(t, JSONMarshaler{}.Unmarshal(transport.getMessage(0), &out))
	return out.GetConnected()
}
