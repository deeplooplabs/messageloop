package config

import (
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"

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
// The file half (existence, format by extension, unknown-key rejection) is
// delegated to igniti contrib/config unchanged. The environment half is
// applied here against the `env:"MESSAGELOOP_..."` struct tags — one tag per
// env-visible field, greppable as the single source of env visibility (the
// EnvConfigKeys manifest below mirrors it for tests and docs). The walker
// extends igniti's with the two shapes igniti deliberately leaves out:
// pointer scalar leaves (*int / *bool — the value allocates the pointer) and
// pointer struct blocks (server.broadcast / server.presence_batching — an
// env var may override the leaves of a file-seeded block but can never
// conjure the block itself; nil stays nil, which is the blocks' documented
// config-file-only switch).
//
// The two exceptions share TLSConfig: its leaves sit under five config
// paths, so their tags carry the five alias names and each struct value
// binds only the alias of its own derived path.
//
// Structures without any env tag (server.authorizer, proxy backends,
// cluster.cells, registry.*) stay config-file-only: an env var cannot
// conjure policy the config file never defines.
func Load(defaults Config, opts ...Option) (Config, error) {
	// defaults + file via igniti; the framework's own env pass is switched
	// off — this package's walker replaces it (see the function comment).
	all := append(opts[:len(opts):len(opts)], igcfg.WithoutEnv())
	cfg, err := igcfg.Load(defaults, all...)
	if err != nil {
		return cfg, err
	}
	if err := applyEnv(reflect.ValueOf(&cfg).Elem(), ""); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// EnvConfigKeys lists every deployment-relevant config path that is visible
// to the environment, i.e. every key a MESSAGELOOP_-prefixed variable can
// override. It is the documentation mirror of the `env:"..."` struct tags in
// this package (config.go) — cmd/server's consistency test asserts the two
// stay aligned, so a tag added without a manifest entry (or vice versa) is a
// test failure, not a silent drift. The mapping is prefix + dotted path with
// dots replaced by underscores: broker.redis.addr → MESSAGELOOP_BROKER_REDIS_
// ADDR. String slices take comma-separated values; environment values win
// over the file.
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

var durationType = reflect.TypeOf(time.Duration(0))

// applyEnv walks v and overrides every `env:"MESSAGELOOP_..."`-tagged field
// with the matching environment variable. Untagged struct fields are
// recursed into; untagged pointer-to-struct blocks are recursed into only
// when the file seeded them (non-nil) — see the Load comment for why.
// Untagged slices, maps and nil pointer blocks are skipped.
//
// path is the field's dotted config path: single-name tags are applied as
// named, while a multi-name alias tag (the shared TLSConfig leaves) binds
// only the alias equal to this occurrence's derived name — a shared struct
// value at several paths must pick up its own path's variable, never a
// sibling path's.
func applyEnv(v reflect.Value, path string) error {
	t := v.Type()
	for i := 0; i < t.NumField(); i++ {
		field := t.Field(i)
		fv := v.Field(i)
		if !fv.CanSet() {
			continue
		}
		fieldPath := path
		if fieldPath != "" {
			fieldPath += "."
		}
		if name := field.Tag.Get("yaml"); name != "" && name != "-" {
			fieldPath += strings.Split(name, ",")[0]
		} else {
			fieldPath += field.Name
		}
		tag := field.Tag.Get("env")
		if tag == "" {
			switch fv.Kind() {
			case reflect.Struct:
				if fv.Type() != durationType {
					if err := applyEnv(fv, fieldPath); err != nil {
						return err
					}
				}
			case reflect.Pointer:
				if fv.Type().Elem().Kind() == reflect.Struct && !fv.IsNil() {
					if err := applyEnv(fv.Elem(), fieldPath); err != nil {
						return err
					}
				}
			}
			continue
		}
		names, required := parseEnvTag(tag)
		if len(names) == 0 {
			continue
		}
		name := names[0]
		if len(names) > 1 {
			derived := "MESSAGELOOP_" + strings.ToUpper(strings.ReplaceAll(fieldPath, ".", "_"))
			for _, candidate := range names {
				if candidate == derived {
					name = candidate
					break
				}
			}
		}
		found := false
		if raw, ok := os.LookupEnv(name); ok {
			if err := setEnvField(fv, raw); err != nil {
				return fmt.Errorf("config: env %s: %w", name, err)
			}
			found = true
		}
		if required && !found {
			return fmt.Errorf("config: env %s is required", name)
		}
	}
	return nil
}

// parseEnvTag splits an env tag into its variable names. A single tag names
// one variable; TLSConfig's shared leaves carry a comma-separated alias list
// (one name per config path the struct appears under — the first variable
// present in the environment wins). The trailing ",required" option is
// accepted for shape parity with igniti contrib/config; messageloop tags no
// field as required.
func parseEnvTag(tag string) (names []string, required bool) {
	for _, part := range strings.Split(tag, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if part == "required" {
			required = true
			continue
		}
		names = append(names, part)
	}
	return names, required
}

// setEnvField decodes one environment value into fv. Mirrors igniti
// contrib/config's setFromString (string/bool/int/uint/float/[]string with
// comma separation) and adds pointer leaves: a nil *int / *bool is allocated
// so the override produces a set pointer, not a silently dropped value.
func setEnvField(fv reflect.Value, raw string) error {
	if fv.Kind() == reflect.Pointer {
		if fv.IsNil() {
			fv.Set(reflect.New(fv.Type().Elem()))
		}
		return setEnvField(fv.Elem(), raw)
	}
	switch fv.Kind() {
	case reflect.String:
		fv.SetString(raw)
	case reflect.Bool:
		b, err := strconv.ParseBool(raw)
		if err != nil {
			return err
		}
		fv.SetBool(b)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if fv.Type() == durationType {
			d, err := time.ParseDuration(raw)
			if err != nil {
				return err
			}
			fv.SetInt(int64(d))
			return nil
		}
		n, err := strconv.ParseInt(raw, 10, fv.Type().Bits())
		if err != nil {
			return err
		}
		fv.SetInt(n)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(raw, 10, fv.Type().Bits())
		if err != nil {
			return err
		}
		fv.SetUint(n)
	case reflect.Float32, reflect.Float64:
		f, err := strconv.ParseFloat(raw, fv.Type().Bits())
		if err != nil {
			return err
		}
		fv.SetFloat(f)
	case reflect.Slice:
		if fv.Type().Elem().Kind() != reflect.String {
			return fmt.Errorf("config: unsupported slice element kind %s", fv.Type().Elem().Kind())
		}
		parts := strings.Split(raw, ",")
		out := reflect.MakeSlice(fv.Type(), 0, len(parts))
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p == "" {
				continue
			}
			out = reflect.Append(out, reflect.ValueOf(p).Convert(fv.Type().Elem()))
		}
		fv.Set(out)
	default:
		return fmt.Errorf("config: unsupported kind %s", fv.Kind())
	}
	return nil
}
