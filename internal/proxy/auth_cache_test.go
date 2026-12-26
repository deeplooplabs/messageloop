package proxy

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/metrics"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// countingAuthProxy is a base Proxy whose Authenticate counts backend calls
// and answers with a per-token user id (or a scripted error / rejection).
type countingAuthProxy struct {
	name string
	// hold, when set, blocks every backend call until released (the
	// single-flight test uses it to pile concurrent callers onto one flight).
	hold chan struct{}
	mu   sync.Mutex
	auth struct {
		calls   int
		tokens  []string
		fail    error
		reject  bool
		userIDs map[string]string
	}
}

func newCountingAuthProxy() *countingAuthProxy {
	p := &countingAuthProxy{name: "counting-auth"}
	p.auth.userIDs = make(map[string]string)
	return p
}

func (p *countingAuthProxy) Authenticate(_ context.Context, req *AuthenticateProxyRequest) (*AuthenticateProxyResponse, error) {
	if p.hold != nil {
		select {
		case <-p.hold:
		case <-context.Background().Done():
		}
	}
	p.mu.Lock()
	p.auth.calls++
	token := ""
	if req != nil {
		token = req.Token
	}
	p.auth.tokens = append(p.auth.tokens, token)
	fail, reject := p.auth.fail, p.auth.reject
	p.mu.Unlock()
	if fail != nil {
		return nil, fail
	}
	if reject {
		return &AuthenticateProxyResponse{Error: &sharedv2.Error{Code: "AUTH_FAILED"}}, nil
	}
	user := proxyTestUserInfo(token)
	return &AuthenticateProxyResponse{UserInfo: &user}, nil
}

func proxyTestUserInfo(token string) UserInfo {
	return UserInfo{ID: "user-" + token, Namespace: "ns1"}
}

func (p *countingAuthProxy) callsMade() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.auth.calls
}

func (p *countingAuthProxy) setFail(err error) {
	p.mu.Lock()
	p.auth.fail = err
	p.mu.Unlock()
}

func (p *countingAuthProxy) setReject(v bool) {
	p.mu.Lock()
	p.auth.reject = v
	p.mu.Unlock()
}

func (p *countingAuthProxy) RPC(context.Context, *RPCProxyRequest) (*RPCProxyResponse, error) {
	return &RPCProxyResponse{}, nil
}

func (p *countingAuthProxy) SubscribeAcl(context.Context, *SubscribeAclProxyRequest) (*SubscribeAclProxyResponse, error) {
	return &SubscribeAclProxyResponse{}, nil
}

func (p *countingAuthProxy) PublishAcl(context.Context, *PublishAclProxyRequest) (*PublishAclProxyResponse, error) {
	return &PublishAclProxyResponse{}, nil
}

func (p *countingAuthProxy) OnConnected(context.Context, *OnConnectedProxyRequest) (*OnConnectedProxyResponse, error) {
	return &OnConnectedProxyResponse{}, nil
}

func (p *countingAuthProxy) OnSubscribed(context.Context, *OnSubscribedProxyRequest) (*OnSubscribedProxyResponse, error) {
	return &OnSubscribedProxyResponse{}, nil
}

func (p *countingAuthProxy) OnUnsubscribed(context.Context, *OnUnsubscribedProxyRequest) (*OnUnsubscribedProxyResponse, error) {
	return &OnUnsubscribedProxyResponse{}, nil
}

func (p *countingAuthProxy) OnDisconnected(context.Context, *OnDisconnectedProxyRequest) (*OnDisconnectedProxyResponse, error) {
	return &OnDisconnectedProxyResponse{}, nil
}

func (p *countingAuthProxy) AuthenticateAPIKey(context.Context, *AuthenticateAPIKeyProxyRequest) (*AuthenticateAPIKeyProxyResponse, error) {
	return &AuthenticateAPIKeyProxyResponse{}, nil
}

func (p *countingAuthProxy) Name() string { return p.name }

func (p *countingAuthProxy) Close() error { return nil }

func authReq(token string) *AuthenticateProxyRequest {
	return &AuthenticateProxyRequest{ClientID: "c1", Token: token, ClientType: "ws"}
}

// TestAuthCacheProxy_SingleBackendCallPerTTL pins the core S1M-15 property
// (design §3.3:326, :681): within the TTL, repeated authentications of the
// same token hit the cache, so the auth backend sees ONE call per token per
// window instead of one per connect.
func TestAuthCacheProxy_SingleBackendCallPerTTL(t *testing.T) {
	base := newCountingAuthProxy()
	mt := metrics.NewMetrics(prometheus.NewRegistry())
	cached := NewAuthCacheProxy(base, 200*time.Millisecond, mt)
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		resp, err := cached.Authenticate(ctx, authReq("token-a"))
		require.NoError(t, err)
		require.NotNil(t, resp.UserInfo)
		assert.Equal(t, "user-token-a", resp.UserInfo.ID)
	}
	assert.Equal(t, 1, base.callsMade(), "the backend must see exactly one call inside the TTL")
	assert.Equal(t, float64(4), testutil.ToFloat64(mt.AuthCacheHits))
	assert.Equal(t, float64(1), testutil.ToFloat64(mt.AuthCacheMisses))

	// A different token is an independent key.
	_, err := cached.Authenticate(ctx, authReq("token-b"))
	require.NoError(t, err)
	assert.Equal(t, 2, base.callsMade())

	// After the TTL lapses, the token re-hits the backend.
	time.Sleep(250 * time.Millisecond)
	_, err = cached.Authenticate(ctx, authReq("token-a"))
	require.NoError(t, err)
	assert.Equal(t, 3, base.callsMade(), "an expired entry must re-hit the backend")
}

// TestAuthCacheProxy_FailuresAreNeverCached pins the fail-closed contract
// (design §3.3:326): transport errors AND backend rejections are never
// cached — every attempt re-hits the backend until it answers successfully,
// so a revoked token cannot ride a cached success and a backend outage
// cannot be masked by stale entries.
func TestAuthCacheProxy_FailuresAreNeverCached(t *testing.T) {
	base := newCountingAuthProxy()
	cached := NewAuthCacheProxy(base, time.Minute, nil)
	ctx := context.Background()

	// Transport error: never cached.
	boom := errors.New("backend unreachable")
	base.setFail(boom)
	for i := 0; i < 3; i++ {
		_, err := cached.Authenticate(ctx, authReq("token-fail"))
		require.ErrorIs(t, err, boom)
	}
	assert.Equal(t, 3, base.callsMade(), "an error must re-hit the backend every time")

	// Backend rejection: never cached either.
	base.setFail(nil)
	base.setReject(true)
	for i := 0; i < 3; i++ {
		resp, err := cached.Authenticate(ctx, authReq("token-reject"))
		require.NoError(t, err)
		require.NotNil(t, resp.Error)
		assert.Equal(t, "AUTH_FAILED", resp.Error.Code)
	}
	assert.Equal(t, 6, base.callsMade(), "a rejection must re-hit the backend every time")

	// Success after the failures is cached from then on.
	base.setReject(false)
	resp, err := cached.Authenticate(ctx, authReq("token-reject"))
	require.NoError(t, err)
	require.NotNil(t, resp.UserInfo)
	assert.Equal(t, 7, base.callsMade())
	_, err = cached.Authenticate(ctx, authReq("token-reject"))
	require.NoError(t, err)
	assert.Equal(t, 7, base.callsMade(), "a success after failures must be cached")
}

// TestAuthCacheProxy_SingleFlightMergesConcurrentMisses pins the
// single-flight merge (design §3.3:326): N concurrent authentications of the
// same token on a cache miss share ONE backend call.
func TestAuthCacheProxy_SingleFlightMergesConcurrentMisses(t *testing.T) {
	base := newCountingAuthProxy()
	// Hold the backend call so all goroutines pile onto one flight.
	release := make(chan struct{})
	base.hold = release

	cached := NewAuthCacheProxy(base, time.Minute, nil)
	ctx := context.Background()

	const n = 16
	var wg sync.WaitGroup
	var userIDs mutexStrings
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := cached.Authenticate(ctx, authReq("storm-token"))
			assert.NoError(t, err)
			if resp != nil && resp.UserInfo != nil {
				userIDs.append(resp.UserInfo.ID)
			}
		}()
	}
	// Let the goroutines reach the backend, then release the flight.
	time.Sleep(100 * time.Millisecond)
	close(release)
	wg.Wait()

	assert.Equal(t, 1, base.callsMade(), "concurrent same-token misses must merge into one backend call")
	ids := userIDs.snapshot()
	require.Len(t, ids, n)
	for _, id := range ids {
		assert.Equal(t, "user-storm-token", id, "every merged caller must observe the same identity")
	}
}

// mutexStrings is a small concurrency-safe string collector for the
// single-flight assertions.
type mutexStrings struct {
	mu sync.Mutex
	v  []string
}

func (m *mutexStrings) append(s string) {
	m.mu.Lock()
	m.v = append(m.v, s)
	m.mu.Unlock()
}

func (m *mutexStrings) snapshot() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.v...)
}

// TestAuthCacheProxy_LRUBound pins the 100k-entry LRU bound (design
// §3.3:326): inserting beyond the bound evicts the least recently used
// entries instead of growing the cache without limit. The production bound
// is exercised through a smaller injected bound via the shared helper.
func TestAuthCacheProxy_LRUBound(t *testing.T) {
	base := newCountingAuthProxy()
	mt := metrics.NewMetrics(prometheus.NewRegistry())
	cached := NewAuthCacheProxy(base, time.Minute, mt)
	cached.cache.maxEntry = 8

	ctx := context.Background()
	for i := 0; i < 32; i++ {
		_, err := cached.Authenticate(ctx, authReq(fmt.Sprintf("token-%d", i)))
		require.NoError(t, err)
	}
	cached.cache.mu.Lock()
	size := len(cached.cache.entries)
	cached.cache.mu.Unlock()
	assert.Equal(t, 8, size, "the LRU bound must hold the cache at maxEntry entries")

	// The most recent key survives; the oldest was evicted.
	_, err := cached.Authenticate(ctx, authReq("token-31"))
	require.NoError(t, err)
	assert.Equal(t, 32, base.callsMade(), "the newest key must still be cached")
	_, err = cached.Authenticate(ctx, authReq("token-0"))
	require.NoError(t, err)
	assert.Equal(t, 33, base.callsMade(), "the oldest key must have been evicted")
}

// TestAuthCacheProxy_DisabledIsPassthrough pins the default-off behavior:
// ttl 0 (the documented default) is a zero-change path — every call hits the
// backend, no counters move.
func TestAuthCacheProxy_DisabledIsPassthrough(t *testing.T) {
	base := newCountingAuthProxy()
	mt := metrics.NewMetrics(prometheus.NewRegistry())
	cached := NewAuthCacheProxy(base, 0, mt)
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		resp, err := cached.Authenticate(ctx, authReq("token-a"))
		require.NoError(t, err)
		require.NotNil(t, resp.UserInfo)
	}
	assert.Equal(t, 3, base.callsMade(), "a disabled cache must forward every call")
	assert.Equal(t, float64(0), testutil.ToFloat64(mt.AuthCacheHits))
	assert.Equal(t, float64(0), testutil.ToFloat64(mt.AuthCacheMisses))
}

// TestAuthCacheProxy_FailClosedUnchanged pins the fail-closed contract end to
// end: the decorated Authenticate surfaces the base error verbatim (the
// session layer's 3500-on-error path needs no changes), and a nil request is
// forwarded untouched.
func TestAuthCacheProxy_FailClosedUnchanged(t *testing.T) {
	base := newCountingAuthProxy()
	boom := errors.New("auth backend down")
	base.setFail(boom)
	cached := NewAuthCacheProxy(base, time.Minute, nil)

	_, err := cached.Authenticate(context.Background(), authReq("t"))
	require.ErrorIs(t, err, boom)

	// A nil request is forwarded untouched (no cache side effects).
	base.setFail(nil)
	resp, err := cached.Authenticate(context.Background(), nil)
	require.NoError(t, err)
	require.NotNil(t, resp)
}

// TestAuthCacheProxy_ForwardsOtherMethodsAndMetrics pins the decorator
// surface: Name/Close forward, SetMetrics reaches the wrapped proxy, and
// cache counters switch to the new Metrics instance.
func TestAuthCacheProxy_ForwardsOtherMethodsAndMetrics(t *testing.T) {
	base := newCountingAuthProxy()
	cached := NewAuthCacheProxy(base, time.Minute, nil)
	assert.Equal(t, "counting-auth", cached.Name())
	require.NoError(t, cached.Close())

	mt := metrics.NewMetrics(prometheus.NewRegistry())
	cached.SetMetrics(mt)
	_, err := cached.Authenticate(context.Background(), authReq("t"))
	require.NoError(t, err)
	assert.Equal(t, float64(1), testutil.ToFloat64(mt.AuthCacheMisses), "SetMetrics must rewire the counters")
}

// TestAuthCacheKeyNeverCarriesToken pins the key derivation: the cache key
// is sha256(token) — never the token itself (design §3.3:326).
func TestAuthCacheKeyNeverCarriesToken(t *testing.T) {
	key := authCacheKey("super-secret-token")
	assert.Len(t, key, 64, "sha256 hex digest")
	assert.NotContains(t, key, "super-secret-token")
	assert.Equal(t, authCacheKey("super-secret-token"), key, "same token, same key")
	assert.NotEqual(t, authCacheKey("super-secret-tokens"), key, "different token, different key")
}
