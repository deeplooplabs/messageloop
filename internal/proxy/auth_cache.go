package proxy

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/deeplooplabs/messageloop/internal/metrics"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// DefaultAuthCacheMaxEntries is the LRU bound of the optional auth result
// cache (S1M-15, design §3.3:326): 100k entries — comfortably above the
// distinct-token population of a reconnect storm on a single node, small
// enough that the memory ceiling stays predictable.
const DefaultAuthCacheMaxEntries = 100000

// authCacheKey derives the cache key from the presented token with SHA-256:
// the raw token never becomes a map key or a cache entry (design §3.3:326),
// so a memory dump of the cache cannot replay credentials.
func authCacheKey(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// authCacheEntry is one cached successful authentication and its expiry.
type authCacheEntry struct {
	resp      *AuthenticateProxyResponse
	expiresAt time.Time
}

// authCache is a bounded LRU of successful authenticate responses with lazy
// per-entry expiry. Safe for concurrent use; the hot paths (hit / miss /
// insert) take the mutex, which is cheap relative to the backend round trip
// the cache exists to avoid.
type authCache struct {
	mu       sync.Mutex
	maxEntry int
	ttl      time.Duration
	entries  map[string]*list.Element
	order    *list.List // front = most recently used
}

type lruItem struct {
	key   string
	entry authCacheEntry
}

func newAuthCache(ttl time.Duration, maxEntries int) *authCache {
	if maxEntries <= 0 {
		maxEntries = DefaultAuthCacheMaxEntries
	}
	return &authCache{
		maxEntry: maxEntries,
		ttl:      ttl,
		entries:  make(map[string]*list.Element, maxEntries/16),
		order:    list.New(),
	}
}

// get returns a cached entry that is still live, marking it recently used.
// An expired entry is evicted on sight: lazily, without a background reaper.
func (c *authCache) get(key string) (*AuthenticateProxyResponse, bool) {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	item := elem.Value.(*lruItem)
	if now.After(item.entry.expiresAt) {
		c.order.Remove(elem)
		delete(c.entries, key)
		return nil, false
	}
	c.order.MoveToFront(elem)
	return item.entry.resp, true
}

// put stores a successful response and evicts the least recently used entry
// (or the oldest expired ones first) when the bound would be exceeded.
func (c *authCache) put(key string, resp *AuthenticateProxyResponse) {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.entries[key]; ok {
		item := elem.Value.(*lruItem)
		item.entry = authCacheEntry{resp: resp, expiresAt: now.Add(c.ttl)}
		c.order.MoveToFront(elem)
		return
	}
	c.entries[key] = c.order.PushFront(&lruItem{key: key, entry: authCacheEntry{resp: resp, expiresAt: now.Add(c.ttl)}})
	for len(c.entries) > c.maxEntry {
		// Prefer dropping an already-expired tail entry; otherwise drop the
		// least recently used one.
		evicted := false
		for elem := c.order.Back(); elem != nil; elem = elem.Prev() {
			item := elem.Value.(*lruItem)
			if now.After(item.entry.expiresAt) {
				c.order.Remove(elem)
				delete(c.entries, item.key)
				evicted = true
				break
			}
		}
		if !evicted {
			elem := c.order.Back()
			if elem == nil {
				return
			}
			item := elem.Value.(*lruItem)
			c.order.Remove(elem)
			delete(c.entries, item.key)
		}
	}
}

// authFlight is one in-flight cache fill shared by concurrent callers of the
// same key (single-flight, design §3.3:326). Hand-rolled instead of pulling
// golang.org/x/sync: the group needs no context plumbing, and the repo's
// go.mod deliberately stays unchanged for one small type.
type authFlight struct {
	wg   sync.WaitGroup
	resp *AuthenticateProxyResponse
	err  error
}

// authSingleFlight merges concurrent same-key fills into one backend call.
type authSingleFlight struct {
	mu       sync.Mutex
	inFlight map[string]*authFlight
}

// do runs fn for the key, merging concurrent callers onto the first fill.
// All merged callers observe the same result (and the same error — the
// merged error path matches what each caller would have gotten on its own
// backend attempt, and errors are never cached).
func (g *authSingleFlight) do(key string, fn func() (*AuthenticateProxyResponse, error)) (*AuthenticateProxyResponse, error) {
	g.mu.Lock()
	if g.inFlight == nil {
		g.inFlight = make(map[string]*authFlight)
	}
	if flight, ok := g.inFlight[key]; ok {
		g.mu.Unlock()
		flight.wg.Wait()
		return flight.resp, flight.err
	}
	flight := &authFlight{}
	flight.wg.Add(1)
	g.inFlight[key] = flight
	g.mu.Unlock()

	flight.resp, flight.err = fn()

	flight.wg.Done()
	g.mu.Lock()
	delete(g.inFlight, key)
	g.mu.Unlock()
	return flight.resp, flight.err
}

// AuthCacheProxy decorates a Proxy with the optional S1M-15 auth result
// cache on the Authenticate method only. Only successful responses are
// cached (transport errors and backend rejections always re-hit the
// backend), the key is sha256(token) so the token itself is never stored,
// concurrent same-key calls share one backend round trip (single-flight),
// and the store is an LRU bounded at DefaultAuthCacheMaxEntries. The
// fail-closed contract is untouched: a cache disabled (ttl 0) or a miss
// behaves exactly like the undecorated proxy. Every other Proxy method is
// forwarded verbatim via the embedded interface.
type AuthCacheProxy struct {
	Proxy
	base   Proxy
	ttl    time.Duration
	cache  *authCache
	flight authSingleFlight
	hits   func() // nil-tolerant no-ops when metrics are not wired
	misses func()
}

// NewAuthCacheProxy wraps base with the auth result cache for ttl > 0.
// mt (optional) wires the auth_cache_hits_total / auth_cache_misses_total
// counters; a nil Metrics counts nothing.
func NewAuthCacheProxy(base Proxy, ttl time.Duration, mt *metrics.Metrics) *AuthCacheProxy {
	p := &AuthCacheProxy{
		Proxy: base,
		base:  base,
		ttl:   ttl,
		cache: newAuthCache(ttl, DefaultAuthCacheMaxEntries),
	}
	if mt != nil {
		p.hits = mt.AuthCacheHits.Inc
		p.misses = mt.AuthCacheMisses.Inc
	}
	return p
}

// Authenticate implements Proxy.Authenticate with the result cache in front
// of the wrapped proxy.
func (p *AuthCacheProxy) Authenticate(ctx context.Context, req *AuthenticateProxyRequest) (*AuthenticateProxyResponse, error) {
	if p.ttl <= 0 || req == nil {
		return p.base.Authenticate(ctx, req)
	}
	key := authCacheKey(req.Token)
	if cached, ok := p.cache.get(key); ok {
		if p.hits != nil {
			p.hits()
		}
		return cloneAuthResponse(cached), nil
	}
	if p.misses != nil {
		p.misses()
	}
	resp, err := p.flight.do(key, func() (*AuthenticateProxyResponse, error) {
		// The cache may have been filled between the outer miss and this
		// flight acquiring the key (or by a previous flight that just
		// finished): the inner check keeps the backend call count at one per
		// TTL window per token.
		if cached, ok := p.cache.get(key); ok {
			return cached, nil
		}
		r, err := p.base.Authenticate(ctx, req)
		if err != nil {
			// Transport failure: never cached (fail-closed, design §3.3:326).
			return nil, err
		}
		if r != nil && r.Error != nil {
			// Backend rejection: never cached — a failed token must re-hit
			// the backend until the backend itself says otherwise.
			return r, nil
		}
		p.cache.put(key, cloneAuthResponse(r))
		return r, nil
	})
	if err != nil {
		return nil, err
	}
	return cloneAuthResponse(resp), nil
}

// SetMetrics forwards the optional metrics injection to the wrapped proxy
// (the same interface detection Node.SetupProxy performs).
func (p *AuthCacheProxy) SetMetrics(mt *metrics.Metrics) {
	if mt != nil {
		p.hits = mt.AuthCacheHits.Inc
		p.misses = mt.AuthCacheMisses.Inc
	}
	if aware, ok := p.base.(interface{ SetMetrics(*metrics.Metrics) }); ok {
		aware.SetMetrics(mt)
	}
}

// cloneAuthResponse deep-copies a response so cache hits and single-flight
// sharers cannot observe each other's mutation (Error is a mutable protobuf
// message; the UserInfo struct itself is copy-safe).
func cloneAuthResponse(resp *AuthenticateProxyResponse) *AuthenticateProxyResponse {
	if resp == nil {
		return nil
	}
	out := &AuthenticateProxyResponse{UserInfo: resp.UserInfo}
	if resp.Error != nil {
		out.Error = proto.Clone(resp.Error).(*sharedv2.Error)
	}
	return out
}
