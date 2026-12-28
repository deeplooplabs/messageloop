package config

import (
	"os"

	igcfg "github.com/deeplooplabs/igniti/contrib/config"
)

// Option configures Load. It aliases igniti contrib/config's Option so the
// call site reads exactly like the framework documentation
// (config.Load(config.Config{}, config.WithFile(path))).
type Option = igcfg.Option

// WithFile declares the config file path. A non-empty path must exist and is
// decoded with unknown-key rejection (a typo'd key is a startup error, never
// a silent no-op — igniti contrib/config semantics); an empty path means
// pure defaults + environment (no implicit "." search).
func WithFile(path string) Option { return igcfg.WithFile(path) }

// Load merges defaults, the config file (WithFile) and the environment into
// one Config value. The precedence is a single sentence: defaults < file <
// environment.
//
// File decoding (existence, format by extension, unknown-key rejection and
// YAML ${VAR} / ${VAR:-default} value placeholders) and env-tag overrides are
// delegated to igniti contrib/config unchanged (v0.2.0+). That includes
// pointer scalar leaves (*int / *bool — the value allocates a fresh pointer)
// and pointer struct blocks (server.broadcast / server.presence_batching —
// an env var may override the leaves of a file-seeded block but can never
// conjure the block itself; nil stays nil, which is the blocks' documented
// config-file-only switch).
//
// The only env bindings kept in this package are the 10 TLS variables
// (applyTLSEnv): TLSConfig is shared across five config paths and igniti's
// env tag names a single variable, so TLS bindings live in an explicit
// per-path table (migration doc §6.1b).
//
// Structures without any env tag (server.authorizer, proxy backends,
// cluster.cells, registry.*) stay config-file-only: an env var cannot
// conjure policy the config file never defines.
func Load(defaults Config, opts ...Option) (Config, error) {
	cfg, err := igcfg.Load(defaults, opts...)
	if err != nil {
		return cfg, err
	}
	applyTLSEnv(&cfg)
	return cfg, nil
}

// applyTLSEnv applies the 10 per-path TLS environment variables. Every name
// follows the same MESSAGELOOP_<UPPERCASE_PATH> rule as the struct tags and
// is mirrored in EnvConfigKeys; each variable writes only its own TLS block.
func applyTLSEnv(cfg *Config) {
	bindEnv("MESSAGELOOP_SERVER_API_TLS_CERT_FILE", &cfg.Server.API.TLS.CertFile)
	bindEnv("MESSAGELOOP_SERVER_API_TLS_KEY_FILE", &cfg.Server.API.TLS.KeyFile)
	bindEnv("MESSAGELOOP_TRANSPORT_WEBSOCKET_TLS_CERT_FILE", &cfg.Transport.WebSocket.TLS.CertFile)
	bindEnv("MESSAGELOOP_TRANSPORT_WEBSOCKET_TLS_KEY_FILE", &cfg.Transport.WebSocket.TLS.KeyFile)
	bindEnv("MESSAGELOOP_TRANSPORT_GRPC_TLS_CERT_FILE", &cfg.Transport.GRPC.TLS.CertFile)
	bindEnv("MESSAGELOOP_TRANSPORT_GRPC_TLS_KEY_FILE", &cfg.Transport.GRPC.TLS.KeyFile)
	bindEnv("MESSAGELOOP_TRANSPORT_QUIC_TLS_CERT_FILE", &cfg.Transport.QUIC.TLS.CertFile)
	bindEnv("MESSAGELOOP_TRANSPORT_QUIC_TLS_KEY_FILE", &cfg.Transport.QUIC.TLS.KeyFile)
	bindEnv("MESSAGELOOP_TRANSPORT_KCP_TLS_CERT_FILE", &cfg.Transport.KCP.TLS.CertFile)
	bindEnv("MESSAGELOOP_TRANSPORT_KCP_TLS_KEY_FILE", &cfg.Transport.KCP.TLS.KeyFile)
}

func bindEnv(name string, dst *string) {
	if raw, ok := os.LookupEnv(name); ok {
		*dst = raw
	}
}

// EnvConfigKeys lists every deployment-relevant config path that is visible
// to the environment, i.e. every key a MESSAGELOOP_-prefixed variable can
// override. It is the documentation mirror of the `env:"..."` struct tags in
// this package plus the TLS table above (config.go's TLSConfig leaves carry
// env:"-") — cmd/server's consistency test asserts the three stay aligned,
// so a key added without a manifest entry (or vice versa) is a test failure,
// not a silent drift. The mapping is prefix + dotted path with dots replaced
// by underscores: broker.redis.addr → MESSAGELOOP_BROKER_REDIS_ADDR. String
// slices take comma-separated values; environment values win over the file.
//
// The two proxy.* entries are the deliberate exceptions without a struct
// tag: the proxy section is a list of structs the env layer cannot merge
// into element-by-element, so their values are consumed by ToProxyConfig
// (see envProxyAuthTimeout / envProxyAuthCacheTTL below). Complex nested
// structures (server.authorizer rules, proxy backends, cluster.cells,
// registry.*) are deliberately absent: they stay config-file-only; mount or
// bake a custom YAML for those.
var EnvConfigKeys = []string{
	// server
	"server.http.addr",
	"server.http.auth_token",
	"server.api.addr",
	"server.api.auth_tokens",
	"server.api.auth_cache_ttl",
	"server.api.allow_insecure",
	"server.api.tls.cert_file",
	"server.api.tls.key_file",
	"server.heartbeat.idle_timeout",
	"server.heartbeat.ping_interval",
	"server.heartbeat.ping_timeout",
	"server.rpc_timeout",
	"server.require_auth",
	"server.namespace",
	"server.broadcast.enabled",
	// The presence batching keys are env-bindable so container deployments
	// can tune (or effectively disable, via a tiny window) the per-channel
	// batching without a config-file change. Like server.broadcast the bare
	// keys only exist when the YAML seeds the block — the block itself stays
	// config-file-only (nil = batching off).
	"server.presence_batching.max_delay",
	"server.presence_batching.max_events",
	"server.presence_batching.max_batch_bytes",
	"server.shutdown.drain_window",
	"server.limits.max_connections",
	"server.limits.max_connections_per_user",
	"server.limits.max_subscriptions_per_client",
	"server.limits.max_publishes_per_second",
	"server.limits.max_message_size",
	"server.limits.max_pending_connections",
	"server.limits.max_connects_per_second",
	// transport: websocket
	"transport.websocket.addr",
	"transport.websocket.path",
	"transport.websocket.allow_all_origins",
	"transport.websocket.allowed_origins",
	"transport.websocket.compression",
	"transport.websocket.read_timeout",
	"transport.websocket.write_timeout",
	"transport.websocket.tls.cert_file",
	"transport.websocket.tls.key_file",
	// transport: grpc
	"transport.grpc.addr",
	"transport.grpc.write_timeout",
	"transport.grpc.tls.cert_file",
	"transport.grpc.tls.key_file",
	// transport: quic
	"transport.quic.addr",
	"transport.quic.insecure",
	"transport.quic.read_timeout",
	"transport.quic.write_timeout",
	"transport.quic.tls.cert_file",
	"transport.quic.tls.key_file",
	// transport: kcp
	"transport.kcp.addr",
	"transport.kcp.insecure",
	"transport.kcp.data_shards",
	"transport.kcp.parity_shards",
	"transport.kcp.read_timeout",
	"transport.kcp.write_timeout",
	"transport.kcp.tls.cert_file",
	"transport.kcp.tls.key_file",
	// proxy (consumed by ToProxyConfig, not struct tags)
	"proxy.auth_timeout",
	"proxy.auth_cache_ttl",
	// broker
	"broker.type",
	"broker.redis.cluster",
	"broker.redis.addrs",
	"broker.redis.addr",
	"broker.redis.password",
	"broker.redis.db",
	"broker.redis.pool_size",
	"broker.redis.live_connections",
	"broker.redis.min_idle_conns",
	"broker.redis.max_retries",
	"broker.redis.dial_timeout",
	"broker.redis.read_timeout",
	"broker.redis.write_timeout",
	"broker.redis.stream_max_length",
	"broker.redis.stream_approximate",
	"broker.redis.history_ttl",
	// cluster
	"cluster.enabled",
	"cluster.node_id",
	"cluster.backend",
	"cluster.resume_window",
	"cluster.node_lease_ttl",
	"cluster.membership_interval",
	"cluster.reconcile_interval",
	"cluster.presence_grace",
	"cluster.offset_flush_interval",
	"cluster.projection_flush_interval",
	"cluster.leave_rate",
	"cluster.takeover_timeout",
	"cluster.max_concurrent_resumes",
	"cluster.resume_replay_rate",
	// cluster.cell_id is a scalar identity and env-bindable. cluster.cells
	// (the routing table, a list of structs) is deliberately absent like the
	// authorizer rules and proxy backends: a struct list cannot be expressed
	// as env overrides, so it stays config-file only.
	"cluster.cell_id",
	"cluster.hmac_key",
	"cluster.hmac_key_file",
}
