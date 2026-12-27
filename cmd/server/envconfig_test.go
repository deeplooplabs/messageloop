package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lynxland/lynx"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/proxy"
)

// newTestConfigSource builds a config source the same way lynx does in
// initConfigure and runs bindConfigWithEnv against a parsed --config flag.
// The runner calls ReadInConfig on its internal viper instance after
// BindConfigFunc; the ConfigSource interface does not expose it, so the
// test reads the file through the same underlying viper.
func newTestConfigSource(t *testing.T, yaml string) lynx.ConfigSource {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(yaml), 0o600))

	f := pflag.NewFlagSet("test", pflag.ContinueOnError)
	f.String("config", "", "config file path")
	require.NoError(t, f.Parse([]string{"--config", path}))

	v := viper.New()
	require.NoError(t, bindConfigWithEnv(f, lynx.NewViperConfig(v)))
	require.NoError(t, v.ReadInConfig())
	return lynx.NewViperConfig(v)
}

func TestBindConfigWithEnvOverridesFile(t *testing.T) {
	t.Setenv("MESSAGELOOP_SERVER_NAMESPACE", "from-env")
	t.Setenv("MESSAGELOOP_SERVER_REQUIRE_AUTH", "true")
	t.Setenv("MESSAGELOOP_BROKER_REDIS_STREAM_MAX_LENGTH", "5000")
	t.Setenv("MESSAGELOOP_TRANSPORT_WEBSOCKET_ADDR", "0.0.0.0:1234")

	source := newTestConfigSource(t, `
server:
  namespace: from-file
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
broker:
  type: memory
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	assert.Equal(t, "from-env", cfg.Server.Namespace)
	assert.True(t, cfg.Server.RequireAuth)
	assert.Equal(t, int64(5000), cfg.Broker.Redis.StreamMaxLength)
	assert.Equal(t, "0.0.0.0:1234", cfg.Transport.WebSocket.Addr)
	// The untouched file value survives.
	assert.Equal(t, "/ws", cfg.Transport.WebSocket.Path)
	assert.Equal(t, "memory", cfg.Broker.Type)
}

// TestBindConfigWithEnvS1M14AdmissionAndResumeKeys pins the S1M-14 env
// bindings: the admission limits (pointer ints — an env override must
// produce a set pointer, not silently stay on the default) and the resume
// storm keys reach the config through the BindEnv table.
func TestBindConfigWithEnvS1M14AdmissionAndResumeKeys(t *testing.T) {
	t.Setenv("MESSAGELOOP_SERVER_LIMITS_MAX_PENDING_CONNECTIONS", "8000")
	t.Setenv("MESSAGELOOP_SERVER_LIMITS_MAX_CONNECTS_PER_SECOND", "2000")
	t.Setenv("MESSAGELOOP_CLUSTER_TAKEOVER_TIMEOUT", "1500ms")
	t.Setenv("MESSAGELOOP_CLUSTER_MAX_CONCURRENT_RESUMES", "500")
	t.Setenv("MESSAGELOOP_CLUSTER_RESUME_REPLAY_RATE", "12345")

	source := newTestConfigSource(t, `
server:
  namespace: from-file
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
broker:
  type: memory
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	require.NotNil(t, cfg.Server.Limits.MaxPendingConnections, "the env override must set the pointer key")
	assert.Equal(t, 8000, *cfg.Server.Limits.MaxPendingConnections)
	require.NotNil(t, cfg.Server.Limits.MaxConnectsPerSecond)
	assert.Equal(t, 2000, *cfg.Server.Limits.MaxConnectsPerSecond)
	assert.Equal(t, "1500ms", cfg.Cluster.TakeoverTimeout)
	assert.Equal(t, 500, cfg.Cluster.MaxConcurrentResumes)
	assert.Equal(t, 12345, cfg.Cluster.ResumeReplayRate)
}

// TestBindConfigWithEnvS1M15DrainAndAuthCacheKeys pins the two S1M-15
// bindings: server.shutdown.drain_window (a scalar key resolved by the env
// layer directly) and proxy.auth_cache_ttl (a list-element key consumed in
// ToProxyConfig like proxy.auth_timeout).
func TestBindConfigWithEnvS1M15DrainAndAuthCacheKeys(t *testing.T) {
	t.Setenv("MESSAGELOOP_SERVER_SHUTDOWN_DRAIN_WINDOW", "15s")
	t.Setenv("MESSAGELOOP_PROXY_AUTH_CACHE_TTL", "20s")

	source := newTestConfigSource(t, `
server:
  namespace: from-file
  shutdown:
    drain_window: 10s
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
proxy:
  - name: explicit
    endpoint: "http://127.0.0.1:8001/rpc"
    auth_cache_ttl: 30s
  - name: unconfigured
    endpoint: "http://127.0.0.1:8002/rpc"
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	require.Len(t, cfg.Proxy, 2)
	assert.Equal(t, "15s", cfg.Server.Shutdown.DrainWindow, "the env value wins over the file")
	assert.Equal(t, "30s", cfg.Proxy[0].AuthCacheTTL, "the file value parses untouched")
	assert.Empty(t, cfg.Proxy[1].AuthCacheTTL)

	explicit, err := cfg.Proxy[0].ToProxyConfig()
	require.NoError(t, err)
	assert.Equal(t, 20*time.Second, explicit.AuthCacheTTL, "the env override wins over the file value")

	unconfigured, err := cfg.Proxy[1].ToProxyConfig()
	require.NoError(t, err)
	assert.Equal(t, 20*time.Second, unconfigured.AuthCacheTTL, "the override reaches entries without auth_cache_ttl")
}

func TestBindConfigWithEnvFileFallback(t *testing.T) {
	source := newTestConfigSource(t, `
server:
  namespace: from-file
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
broker:
  type: memory
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	assert.Equal(t, "from-file", cfg.Server.Namespace)
	assert.Equal(t, ":9080", cfg.Transport.WebSocket.Addr)
	assert.False(t, cfg.Server.RequireAuth)
}

func TestBindConfigWithEnvOnlyKey(t *testing.T) {
	// broker.redis.addr is absent from the file; the BindEnv table is what
	// makes the environment value visible to Unmarshal.
	t.Setenv("MESSAGELOOP_BROKER_REDIS_ADDR", "redis:6379")
	t.Setenv("MESSAGELOOP_BROKER_TYPE", "redis")
	t.Setenv("MESSAGELOOP_BROKER_REDIS_STREAM_APPROXIMATE", "true")

	source := newTestConfigSource(t, `
server:
  namespace: from-file
  api:
    addr: "127.0.0.1:9091"
    allow_insecure: true
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
  grpc:
    addr: ":9090"
broker:
  type: memory
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	assert.Equal(t, "redis", cfg.Broker.Type)
	assert.Equal(t, "redis:6379", cfg.Broker.Redis.Addr)
	assert.True(t, cfg.Broker.Redis.StreamApproximate)
	require.NoError(t, cfg.Validate())
}

func TestBindConfigWithEnvStringSlice(t *testing.T) {
	// Registered keys decode comma-separated environment values into string
	// slices (viper's StringToSliceHookFunc).
	t.Setenv("MESSAGELOOP_TRANSPORT_WEBSOCKET_ALLOWED_ORIGINS", "https://a.example.com,https://b.example.com")

	source := newTestConfigSource(t, `
server:
  namespace: from-file
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
broker:
  type: memory
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	assert.Equal(t,
		[]string{"https://a.example.com", "https://b.example.com"},
		cfg.Transport.WebSocket.AllowedOrigins)
}

func TestBindConfigWithEnvRedisClusterAddrs(t *testing.T) {
	t.Setenv("MESSAGELOOP_BROKER_REDIS_CLUSTER", "true")
	t.Setenv("MESSAGELOOP_BROKER_REDIS_ADDRS", "127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002")

	source := newTestConfigSource(t, `
server:
  namespace: from-file
  api:
    addr: "127.0.0.1:9091"
    allow_insecure: true
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
  grpc:
    addr: ":9090"
broker:
  type: redis
  redis:
    db: 0
    stream_approximate: true
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	require.True(t, cfg.Broker.Redis.Cluster)
	require.Equal(t,
		[]string{"127.0.0.1:7000", "127.0.0.1:7001", "127.0.0.1:7002"},
		cfg.Broker.Redis.Addrs)
	require.NoError(t, cfg.Validate())
}

func TestBindConfigWithEnvAPIAuthTokens(t *testing.T) {
	// The Server API token list overrides via the plural env key (design D28):
	// comma-separated values decode into server.api.auth_tokens, and
	// the cache TTL binding parses as a plain string.
	t.Setenv("MESSAGELOOP_SERVER_API_AUTH_TOKENS", "token-one-0123456789abcdef,token-two-0123456789abcdef")
	t.Setenv("MESSAGELOOP_SERVER_API_AUTH_CACHE_TTL", "45s")

	source := newTestConfigSource(t, `
server:
  namespace: from-file
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
broker:
  type: memory
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	assert.Equal(t,
		[]string{"token-one-0123456789abcdef", "token-two-0123456789abcdef"},
		cfg.Server.API.AuthTokens)
	assert.Equal(t, "45s", cfg.Server.API.AuthCacheTTL)
}

func TestBindConfigWithEnvIgnoresUnregisteredKey(t *testing.T) {
	// server.authorizer is not in the BindEnv table; an env var cannot
	// conjure an authorization rule that the config file does not define.
	t.Setenv("MESSAGELOOP_SERVER_AUTHORIZER_DEFAULT_HISTORY", "false")

	source := newTestConfigSource(t, `
server:
  namespace: from-file
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
broker:
  type: memory
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	assert.Nil(t, cfg.Server.Authorizer.Default.History)
}

func TestBindConfigWithEnvProxyAuthTimeout(t *testing.T) {
	// proxy.auth_timeout is bound (S1M-03). The proxy section is a list of
	// structs and the env layer cannot merge into list ELEMENTS, so the
	// bound value is consumed by config resolution (ToProxyConfig) as one
	// override for every entry: the explicit file value and the unconfigured
	// entry both resolve to the env value.
	t.Setenv("MESSAGELOOP_PROXY_AUTH_TIMEOUT", "7s")

	source := newTestConfigSource(t, `
proxy:
  - name: explicit
    endpoint: "http://127.0.0.1:8001/rpc"
    auth_timeout: 9s
  - name: unconfigured
    endpoint: "http://127.0.0.1:8002/rpc"
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	require.Len(t, cfg.Proxy, 2)
	assert.Equal(t, "9s", cfg.Proxy[0].AuthTimeout, "the file value parses untouched")
	assert.Empty(t, cfg.Proxy[1].AuthTimeout)

	explicit, err := cfg.Proxy[0].ToProxyConfig()
	require.NoError(t, err)
	assert.Equal(t, 7*time.Second, explicit.AuthTimeout, "the env override wins over the file value")

	unconfigured, err := cfg.Proxy[1].ToProxyConfig()
	require.NoError(t, err)
	assert.Equal(t, 7*time.Second, unconfigured.AuthTimeout, "the override reaches entries without auth_timeout")
	assert.NotEqual(t, proxy.DefaultRPCTimeout, unconfigured.AuthTimeout,
		"the auth window must not silently fall back to the RPC timeout")
}

// TestBindConfigWithEnvMaxConnections pins the server.limits.max_connections
// binding (S1M-04): the MESSAGELOOP_-prefixed env key overrides the file
// value, and a config that omits the key keeps 0 (unlimited) and validates.
func TestBindConfigWithEnvMaxConnections(t *testing.T) {
	t.Setenv("MESSAGELOOP_SERVER_LIMITS_MAX_CONNECTIONS", "25000")

	source := newTestConfigSource(t, `
server:
  namespace: from-file
  limits:
    max_connections: 1000
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
broker:
  type: memory
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	assert.Equal(t, 25000, cfg.Server.Limits.MaxConnections,
		"the environment override must win over the file value")
}

func TestBindConfigWithEnvMaxConnectionsDefaultZero(t *testing.T) {
	source := newTestConfigSource(t, `
server:
  namespace: from-file
  api:
    addr: "127.0.0.1:9091"
    allow_insecure: true
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
  grpc:
    addr: ":9090"
broker:
  type: memory
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	assert.Equal(t, 0, cfg.Server.Limits.MaxConnections, "omitting the key must keep 0 (unlimited)")
	require.NoError(t, cfg.Validate())
}

// S1M-16: broker.redis.live_connections is env-bindable
// (MESSAGELOOP_BROKER_REDIS_LIVE_CONNECTIONS) and its YAML key parses into
// the RedisConfig field — the live-bus connection count rides the same
// env-injection contract as pool_size.
func TestBindConfigWithEnvLiveConnections(t *testing.T) {
	t.Setenv("MESSAGELOOP_BROKER_REDIS_POOL_SIZE", "48")
	t.Setenv("MESSAGELOOP_BROKER_REDIS_LIVE_CONNECTIONS", "8")

	source := newTestConfigSource(t, `
server:
  namespace: from-file
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
broker:
  type: memory
  redis:
    pool_size: 20
    live_connections: 2
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	assert.Equal(t, 48, cfg.Broker.Redis.PoolSize, "the env override wins over the file value")
	assert.Equal(t, 8, cfg.Broker.Redis.LiveConnections, "the env override wins over the file value")
}

func TestLiveConnectionsYAMLKeyParses(t *testing.T) {
	source := newTestConfigSource(t, `
server:
  namespace: from-file
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
broker:
  type: memory
  redis:
    live_connections: 6
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	assert.Equal(t, 6, cfg.Broker.Redis.LiveConnections, "the YAML key must parse into the field")
}

// S1M-10: cluster.resume_window is env-bindable (MESSAGELOOP_CLUSTER_RESUME_WINDOW)
// and its YAML key parses into the ClusterConfig field.
func TestBindConfigWithEnvClusterResumeWindow(t *testing.T) {
	t.Setenv("MESSAGELOOP_CLUSTER_RESUME_WINDOW", "2m")

	source := newTestConfigSource(t, `
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
broker:
  type: memory
cluster:
  resume_window: 10m
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	assert.Equal(t, "2m", cfg.Cluster.ResumeWindow, "the env override wins over the file value")
}

func TestClusterResumeWindowYAMLKeyParses(t *testing.T) {
	source := newTestConfigSource(t, `
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
  grpc:
    addr: ":9082"
broker:
  type: memory
server:
  namespace: dev
cluster:
  resume_window: 90s
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	assert.Equal(t, "90s", cfg.Cluster.ResumeWindow)
}

// S1M-11: the control-plane period/window keys are env-bindable
// (MESSAGELOOP_CLUSTER_*) and their YAML keys parse into the ClusterConfig
// fields — the same "resolved keys must be injectable" contract the
// resume_window binding pinned in S1M-10.
func TestBindConfigWithEnvClusterControlPlaneKeys(t *testing.T) {
	t.Setenv("MESSAGELOOP_CLUSTER_NODE_LEASE_TTL", "15s")
	t.Setenv("MESSAGELOOP_CLUSTER_MEMBERSHIP_INTERVAL", "3s")
	t.Setenv("MESSAGELOOP_CLUSTER_RECONCILE_INTERVAL", "45s")
	t.Setenv("MESSAGELOOP_CLUSTER_PRESENCE_GRACE", "90s")
	t.Setenv("MESSAGELOOP_CLUSTER_OFFSET_FLUSH_INTERVAL", "120s")
	t.Setenv("MESSAGELOOP_CLUSTER_PROJECTION_FLUSH_INTERVAL", "5s")
	t.Setenv("MESSAGELOOP_CLUSTER_LEAVE_RATE", "5000")

	source := newTestConfigSource(t, `
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
broker:
  type: memory
cluster:
  node_lease_ttl: 20s
  membership_interval: 2s
  reconcile_interval: 30s
  presence_grace: 60s
  offset_flush_interval: 60s
  projection_flush_interval: 2s
  leave_rate: 2000
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	assert.Equal(t, "15s", cfg.Cluster.NodeLeaseTTL, "the env override wins over the file value")
	assert.Equal(t, "3s", cfg.Cluster.MembershipInterval)
	assert.Equal(t, "45s", cfg.Cluster.ReconcileInterval)
	assert.Equal(t, "90s", cfg.Cluster.PresenceGrace)
	assert.Equal(t, "120s", cfg.Cluster.OffsetFlushInterval, "S1M-13: the offsets flush period is env-bindable")
	assert.Equal(t, "5s", cfg.Cluster.ProjectionFlushInterval, "S1M-18: the projection flush period is env-bindable")
	assert.Equal(t, 5000, cfg.Cluster.LeaveRate)
}

// S1M-18: server.broadcast.enabled is env-bindable so container deployments
// can switch batching off without a config-file change (MESSAGELOOP_
// SERVER_BROADCAST_ENABLED). The bare key only exists when a broadcast block
// exists, so the YAML seeds an empty one and the env binds into it.
func TestBindConfigWithEnvBroadcastEnabled(t *testing.T) {
	t.Setenv("MESSAGELOOP_SERVER_BROADCAST_ENABLED", "false")

	source := newTestConfigSource(t, `
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
broker:
  type: memory
server:
  broadcast:
    max_delay: 8ms
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	require.NotNil(t, cfg.Server.Broadcast, "the broadcast block must parse")
	require.NotNil(t, cfg.Server.Broadcast.Enabled, "the enabled switch must bind from env")
	assert.False(t, *cfg.Server.Broadcast.Enabled, "the env override wins over the file value")
}

// S1M-22: the presence batching keys are env-bindable (MESSAGELOOP_SERVER_
// PRESENCE_BATCHING_MAX_DELAY and friends) so container deployments can tune
// the per-channel batching without a config-file change. The bare keys only
// exist when the YAML seeds the block — the block itself stays config-file
// only, and a nil block means batching stays off.
func TestBindConfigWithEnvPresenceBatching(t *testing.T) {
	t.Setenv("MESSAGELOOP_SERVER_PRESENCE_BATCHING_MAX_DELAY", "250ms")
	t.Setenv("MESSAGELOOP_SERVER_PRESENCE_BATCHING_MAX_EVENTS", "16")
	t.Setenv("MESSAGELOOP_SERVER_PRESENCE_BATCHING_MAX_BATCH_BYTES", "8192")

	source := newTestConfigSource(t, `
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
broker:
  type: memory
server:
  presence_batching:
    max_delay: 100ms
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	require.NotNil(t, cfg.Server.PresenceBatching, "the presence_batching block must parse")
	assert.Equal(t, "250ms", cfg.Server.PresenceBatching.MaxDelay, "the env override wins over the file value")
	assert.Equal(t, 16, cfg.Server.PresenceBatching.MaxEvents)
	assert.Equal(t, 8192, cfg.Server.PresenceBatching.MaxBatchBytes)

	s, err := cfg.Server.PresenceBatching.Resolve()
	require.NoError(t, err)
	assert.Equal(t, 250*time.Millisecond, s.MaxDelay)
	assert.Equal(t, 16, s.MaxEvents)
	assert.Equal(t, 8192, s.MaxBatchBytes)
}

// S1M-19: cluster.cell_id is env-bindable (MESSAGELOOP_CLUSTER_CELL_ID) and
// its YAML key parses into the ClusterConfig field. cluster.cells (the
// routing table — a list of structs) is deliberately NOT env-bindable, like
// the authorizer rules and proxy backends: it stays config-file only.
func TestBindConfigWithEnvClusterCellID(t *testing.T) {
	t.Setenv("MESSAGELOOP_CLUSTER_CELL_ID", "cell-42")

	source := newTestConfigSource(t, `
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
broker:
  type: memory
cluster:
  cell_id: cell-from-file
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	assert.Equal(t, "cell-42", cfg.Cluster.CellID, "the env override wins over the file value")
	assert.Equal(t, "cell-42", cfg.Cluster.ResolveCellID())
}

func TestClusterCellYAMLKeysParse(t *testing.T) {
	source := newTestConfigSource(t, `
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
broker:
  type: memory
cluster:
  cell_id: cell-a
  cells:
    - cell_id: cell-a
      namespaces: ["alpha", "shared-*"]
      endpoints:
        websocket: "cell-a-ws:8080"
    - cell_id: cell-b
      namespaces: ["beta"]
      endpoints:
        websocket: "cell-b-ws:9080"
`)
	var cfg config.Config
	require.NoError(t, source.Unmarshal(&cfg))
	assert.Equal(t, "cell-a", cfg.Cluster.CellID)
	require.Len(t, cfg.Cluster.Cells, 2)
	assert.Equal(t, "cell-b", cfg.Cluster.Cells[1].CellID)
	assert.Equal(t, "cell-b-ws:9080", cfg.Cluster.Cells[1].Endpoints.WebSocket)
}
