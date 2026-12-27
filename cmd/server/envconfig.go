package main

import (
	"fmt"
	"strings"

	"github.com/lynxland/lynx"
	"github.com/spf13/pflag"
)

// envPrefix is the environment variable prefix for config overrides:
// MESSAGELOOP_SERVER_NAMESPACE overrides server.namespace, and so on.
const envPrefix = "MESSAGELOOP"

// envConfigKeys lists the deployment-relevant config paths that are
// registered as environment-variable bindings. Keys on this list can be
// overridden via MESSAGELOOP_-prefixed variables even when the loaded config
// file omits them — lynx's struct-driven Unmarshal resolves env values only
// for keys bound here (AutomaticEnv is deliberately not enabled, see
// bindConfigWithEnv), so the table is the single source of env visibility.
// Complex nested structures (server.authorizer rules, proxy backends) are
// deliberately absent: they stay config-file-only; mount or bake a custom
// YAML for those.
var envConfigKeys = []string{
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
	// S1M-22: the presence batching keys are env-bindable so container
	// deployments can tune (or effectively disable, via a tiny window) the
	// per-channel batching without a config-file change. Like
	// server.broadcast the bare keys only exist when the YAML seeds the
	// block — the block itself stays config-file-only (nil = batching off).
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
	// proxy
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
	// S1M-19: cluster.cell_id is a scalar identity and env-bindable.
	// cluster.cells (the routing table, a list of structs) is deliberately
	// absent like the authorizer rules and proxy backends: a struct list
	// cannot be expressed under the BindEnv table, so it stays config-file
	// only.
	"cluster.cell_id",
	"cluster.hmac_key",
	"cluster.hmac_key_file",
}

// bindConfigWithEnv extends lynx.DefaultBindConfigFunc with environment
// variable overrides. It is installed via lynx.WithBindConfigFunc so
// container deployments (Dokploy, plain Docker, Kubernetes) can reconfigure
// the baked-in config file without rebuilding the image.
//
// The mapping is prefix + dotted path with dots replaced by underscores:
// broker.redis.addr -> MESSAGELOOP_BROKER_REDIS_ADDR (viper applies the
// replacer when it looks up the variable). Visibility is exactly the
// BindEnv table: lynx's struct-driven Unmarshal consults Get per struct
// leaf, and AutomaticEnv would match every leaf — env vars could then
// conjure authorizer rules or other policy keys the config file never
// defines, so it is deliberately not enabled. String slices take
// comma-separated values. Environment values win over the file.
func bindConfigWithEnv(f *pflag.FlagSet, c lynx.ConfigSource) error {
	if err := lynx.DefaultBindConfigFunc(f, c); err != nil {
		return err
	}
	c.SetEnvPrefix(envPrefix)
	c.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	for _, key := range envConfigKeys {
		if err := c.BindEnv(key); err != nil {
			return fmt.Errorf("bind env override for %s: %w", key, err)
		}
	}
	return nil
}
