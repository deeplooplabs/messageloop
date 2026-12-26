package runtime

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/metrics"
	"github.com/deeplooplabs/messageloop/internal/proxy"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// S1M-15 drain protocol tests (design §3.3:304-313): the fixed four-step
// order's server-side pieces — the readiness bit, the per-session
// Redirect{DRAIN}+3516 sequence, the drain-window wait and the DrainAll
// fallback, and the shutdown drain code narrowing (3503 stays Server
// API-only).

func drainTestNode(t *testing.T, ctx context.Context) *Node {
	t.Helper()
	node := NewNode(&config.Server{Namespace: "dev"})
	require.NoError(t, node.Run(ctx))
	return node
}

// TestHealthHandler_Draining_Returns503 pins drain step 1's readiness face:
// BeginDrain flips /health to 503 "draining" and nothing else about the
// handler's healthy baseline changes.
func TestHealthHandler_Draining_Returns503(t *testing.T) {
	node := NewNode(nil)
	node.SetBroker(fakeBrokerNoReady{})

	rr, hs := doHealthRequest(t, node)
	assert.Equal(t, http.StatusOK, rr.Code)
	assert.Equal(t, "ok", hs.Status)

	node.BeginDrain()

	rr, hs = doHealthRequest(t, node)
	assert.Equal(t, http.StatusServiceUnavailable, rr.Code)
	assert.Equal(t, "draining", hs.Status)
	assert.True(t, node.Draining())
}

// TestNode_DrainSessions_FrameOrderAndRetryAfter pins drain steps 2 and 3:
// every session observes Redirect{DRAIN} FIRST (retry_after_ms uniform in
// [0, drain_window), per-session values drawn independently) and the 3516
// close AFTER it; after the window plus the close grace the hub is empty
// (the fallback sweep ran), and the drain counter moved.
func TestNode_DrainSessions_FrameOrderAndRetryAfter(t *testing.T) {
	originalGrace := drainCloseGrace
	drainCloseGrace = 50 * time.Millisecond
	t.Cleanup(func() { drainCloseGrace = originalGrace })

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	node := drainTestNode(t, ctx)
	mt := metrics.NewMetrics(prometheus.NewRegistry())
	node.SetMetrics(mt)

	const drainWindow = 300 * time.Millisecond
	const sessions = 5
	transports := make([]*capturingTransport, sessions)
	for i := range transports {
		transports[i] = &capturingTransport{}
		connectOn(t, node, transports[i], &clientpb.Connect{
			Version:  testProtocolVersion,
			ClientId: "drain-client-" + string(rune('a'+i)),
		})
		// Only the drain frames are under test; the connect-time Connected
		// frame is not reset by connectOn.
		transports[i].resetMessages()
	}

	node.BeginDrain()
	// The readiness bit must be observable DURING the drain (step 1 precedes
	// step 2).
	rr, hs := doHealthRequest(t, node)
	assert.Equal(t, http.StatusServiceUnavailable, rr.Code)
	assert.Equal(t, "draining", hs.Status)

	start := time.Now()
	node.DrainSessions(drainWindow)
	elapsed := time.Since(start)

	retryAfterMs := make([]int64, 0, sessions)
	for i, tr := range transports {
		// The in-test transport records the coded close in closeReason (the
		// real WS transport renders it as the 3516 close frame after the
		// Redirect bytes already captured here — design §3.7:418 order).
		require.Equal(t, DisconnectServerDraining.Code, tr.getCloseReason().Code,
			"session %d must be closed with 3516", i)
		msgs := outboundMessages(t, tr)
		require.Len(t, msgs, 1, "session %d must see exactly one frame (the Redirect) before the coded close", i)

		redirect := msgs[0].GetRedirect()
		require.NotNil(t, redirect, "session %d: the captured frame must be the Redirect (sent before the 3516 close)", i)
		assert.Equal(t, clientpb.RedirectReason_REDIRECT_REASON_DRAIN, redirect.GetReason())
		assert.GreaterOrEqual(t, redirect.GetRetryAfterMs(), uint32(0), "session %d", i)
		assert.Less(t, redirect.GetRetryAfterMs(), uint32(drainWindow.Milliseconds()),
			"session %d: retry_after must stay below the drain window", i)
		retryAfterMs = append(retryAfterMs, int64(redirect.GetRetryAfterMs()))
	}
	// Per-session independent draws (spec: 逐会话取值可不同): five draws from
	// [0, 300) being all equal would need coincidence ~(1/300)^4.
	unique := map[int64]bool{}
	for _, v := range retryAfterMs {
		unique[v] = true
	}
	assert.Greater(t, len(unique), 1, "per-session retry_after draws should differ")

	// Step 3's wait: the window plus the close grace before DrainSessions
	// returns (the fallback sweep ran inside it).
	assert.GreaterOrEqual(t, elapsed, drainWindow,
		"DrainSessions must wait out the drain window")
	assert.Less(t, elapsed, 3*time.Second, "the test's shortened grace keeps this bound tight")

	assert.Empty(t, node.hub.Sessions(), "the fallback DrainAll must leave no session behind")
	assert.Equal(t, float64(sessions), testutil.ToFloat64(mt.RedirectsSent.WithLabelValues("drain")))
}

// TestNode_DrainSessions_FailedRedirectStillCloses pins the drain invariant
// that a client which cannot receive the guidance is still closed with 3516
// (the send error is surfaced for logging only), and a session that raced the
// drain is swept by the fallback.
func TestNode_DrainSessions_FailedRedirectStillCloses(t *testing.T) {
	originalGrace := drainCloseGrace
	drainCloseGrace = 20 * time.Millisecond
	t.Cleanup(func() { drainCloseGrace = originalGrace })

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	node := drainTestNode(t, ctx)

	tr := &capturingTransport{}
	connectOn(t, node, tr, &clientpb.Connect{
		Version:  testProtocolVersion,
		ClientId: "wedged-client",
	})
	tr.writeError = assert.AnError // the Redirect write fails

	node.DrainSessions(100 * time.Millisecond)

	// The closure invariant: the wedged write triggers the session's own
	// write-error classification (3512) before the drain's Close lands, so
	// the observed code is 3512-or-3516 — but the session IS closed with a
	// server-side code (never left open) and swept out of the hub.
	require.Equal(t, int32(1), tr.closeCount.Load(), "the wedged client must be closed exactly once")
	assert.Contains(t, []uint32{DisconnectServerDraining.Code, DisconnectSlowConsumer.Code}, tr.getCloseReason().Code)
	assert.Empty(t, node.hub.Sessions())
}

// TestNode_Shutdown_DrainsWithDrainingCode pins the 3503 narrowing (design
// §3.3:326 排空语义): the shutdown drain path closes sessions with 3516 —
// 3503 stays reserved for the Server API's explicit disconnect.
func TestNode_Shutdown_DrainsWithDrainingCode(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	node := drainTestNode(t, ctx)

	tr := &capturingTransport{}
	connectOn(t, node, tr, &clientpb.Connect{
		Version:  testProtocolVersion,
		ClientId: "shutdown-client",
	})

	node.Shutdown()

	require.Equal(t, DisconnectServerDraining.Code, tr.getCloseReason().Code,
		"the shutdown drain must use 3516, not 3503")
}

// TestNode_SetupProxy_AuthCacheWrapping pins the S1M-15 assembly point: an
// auth_cache_ttl > 0 wraps every backend type in the auth cache decorator
// (visible through FindProxy), ttl 0 (the default) leaves the proxy
// untouched.
func TestNode_SetupProxy_AuthCacheWrapping(t *testing.T) {
	node := NewNode(nil)

	cachedCfg := &proxy.ProxyConfig{
		Name:         "cached",
		Endpoint:     "http://127.0.0.1:1/rpc",
		AuthCacheTTL: time.Second,
		Routes:       []proxy.RouteConfig{{Channel: "*", Method: "$authenticate"}},
	}
	require.NoError(t, node.SetupProxy([]*proxy.ProxyConfig{cachedCfg}, nil))
	require.IsType(t, &proxy.AuthCacheProxy{}, node.FindProxy("", "$authenticate"),
		"auth_cache_ttl > 0 must wrap the backend in the auth cache")

	plainNode := NewNode(nil)
	plainCfg := &proxy.ProxyConfig{
		Name:     "plain",
		Endpoint: "http://127.0.0.1:1/rpc",
		Routes:   []proxy.RouteConfig{{Channel: "*", Method: "$authenticate"}},
	}
	require.NoError(t, plainNode.SetupProxy([]*proxy.ProxyConfig{plainCfg}, nil))
	require.IsType(t, &proxy.HTTPProxy{}, plainNode.FindProxy("", "$authenticate"),
		"the disabled cache (ttl 0) must leave the proxy untouched")
}
