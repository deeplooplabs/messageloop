package main

// The config consistency gate, rewritten for the env-tag configuration
// (igniti contrib/config semantics): the `env:"MESSAGELOOP_..."` struct
// tags in internal/config are the runtime's single source of env
// visibility, and config.EnvConfigKeys is the documentation mirror. This
// file pins the two together — bidirectional alignment plus the mechanical
// MESSAGELOOP_<UPPERCASE_PATH> naming rule — and walks every repository
// config through config.Load so an unknown key (now a startup error) can
// never ship.

import (
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/runtime"
)

// envPath returns the MESSAGELOOP_-prefixed environment variable name of a
// dotted config path (the mechanical rule every tag must follow:
// broker.redis.addr → MESSAGELOOP_BROKER_REDIS_ADDR).
func envPath(dotted string) string {
	return "MESSAGELOOP_" + strings.ToUpper(strings.ReplaceAll(dotted, ".", "_"))
}

// walkEnvTags reflect-walks t starting at the dotted config path root. For
// every field carrying an env tag it calls visit with the field's dotted
// path, the raw tag, and whether the field was reached through a slice
// element (list elements are config-file-only by design, so any tag there
// is a bug). Untagged struct and pointer-to-struct fields are recursed
// into; tagged fields terminate the recursion (the tag is the leaf).
func walkEnvTags(t reflect.Type, path string, inSlice bool, visit func(dotted, tag string, inSlice bool)) {
	for i := 0; i < t.NumField(); i++ {
		field := t.Field(i)
		fieldPath := path
		if path != "" {
			fieldPath += "."
		}
		if name := field.Tag.Get("yaml"); name != "" && name != "-" {
			fieldPath += strings.Split(name, ",")[0]
		} else {
			fieldPath += field.Name
		}
		if tag, ok := field.Tag.Lookup("env"); ok {
			visit(fieldPath, tag, inSlice)
			continue
		}
		ft := field.Type
		if ft.Kind() == reflect.Pointer {
			ft = ft.Elem()
		}
		switch ft.Kind() {
		case reflect.Struct:
			walkEnvTags(ft, fieldPath, inSlice, visit)
		case reflect.Slice:
			elem := ft.Elem()
			if elem.Kind() == reflect.Pointer {
				elem = elem.Elem()
			}
			if elem.Kind() == reflect.Struct {
				walkEnvTags(elem, fieldPath, true, visit)
			}
		}
	}
}

// TestEnvTagsMatchManifest pins the two-way alignment between the env tags
// on internal/config's structs and the EnvConfigKeys manifest:
//
//   - every tag name (TLSConfig's shared leaves carry a comma-separated
//     alias list, one name per config path) appears exactly once in the
//     manifest, and every manifest key except the two proxy entries (which
//     are list-element keys consumed by ToProxyConfig, not tags) comes from
//     exactly one tag;
//   - every single-name tag equals MESSAGELOOP_ + the field's dotted YAML
//     path upper-cased with underscores, and every alias list contains the
//     derived name of each config path the field is reachable under;
//   - no tag exists under the config-file-only structures (authorizer,
//     proxy list elements, cluster.cells, registry, server.presence).
func TestEnvTagsMatchManifest(t *testing.T) {
	proxyKeys := map[string]bool{
		"proxy.auth_timeout":   true,
		"proxy.auth_cache_ttl": true,
	}

	tagNames := map[string]bool{}     // every name appearing in any tag
	derivedNames := map[string]bool{} // every path's derived name
	bindCount := map[string]int{}     // name → paths whose derived name it is
	taggedDotted := map[string]bool{}
	taggedInSlice := []string{}

	walkEnvTags(reflect.TypeOf(config.Config{}), "", false, func(dotted, tag string, inSlice bool) {
		if inSlice {
			taggedInSlice = append(taggedInSlice, dotted)
			return
		}
		taggedDotted[dotted] = true
		names := strings.Split(tag, ",")
		for i := range names {
			names[i] = strings.TrimSpace(names[i])
		}
		derived := envPath(dotted)
		if len(names) == 1 {
			assert.Equal(t, derived, names[0],
				"tag on %s must follow the MESSAGELOOP_<UPPERCASE_PATH> rule", dotted)
		} else {
			assert.Contains(t, names, derived,
				"shared-struct field %s must list the derived name of every path it appears under", dotted)
		}
		for _, name := range names {
			tagNames[name] = true
		}
		derivedNames[derived] = true
		bindCount[derived]++
	})
	assert.Empty(t, taggedInSlice,
		"list elements (proxy entries, cluster.cells) must not carry env tags — config-file only")

	// Every env name binds exactly one config path (the path that derives
	// it): no two paths can fight over one variable, and no alias is dead.
	for name, count := range bindCount {
		require.Equal(t, 1, count, "env name %s must bind exactly one config path", name)
	}
	require.Equal(t, tagNames, derivedNames,
		"every tag name must be some path's derived name and vice versa")

	// Two-way alignment with the manifest. The manifest lists dotted config
	// paths; the tags carry env names — aligned through the same mechanical
	// rule the runtime applies.
	manifest := make(map[string]bool, len(config.EnvConfigKeys))
	for _, key := range config.EnvConfigKeys {
		require.False(t, manifest[envPath(key)], "duplicate EnvConfigKeys entry %s", key)
		manifest[envPath(key)] = true
	}
	for name := range tagNames {
		assert.True(t, manifest[name],
			"env tag %s is missing from config.EnvConfigKeys — add it (the manifest is the docs mirror)", name)
	}
	for _, key := range config.EnvConfigKeys {
		if proxyKeys[key] {
			continue
		}
		assert.Contains(t, tagNames, envPath(key),
			"manifest key %s has no env tag on the config structs — tag it or remove the entry", key)
	}
	assert.Len(t, config.EnvConfigKeys, len(tagNames)+len(proxyKeys),
		"manifest size must be tags + the two proxy list-element keys")

	// The policy-bearing structures stay config-file-only: an env var can
	// never conjure an authorization rule, a cell routing entry, a proxy
	// backend, or a registry credential.
	for dotted := range taggedDotted {
		assert.False(t, strings.HasPrefix(dotted, "server.authorizer."),
			"%s must stay config-file-only", dotted)
		assert.False(t, strings.HasPrefix(dotted, "cluster.cells"),
			"%s must stay config-file-only", dotted)
		assert.False(t, strings.HasPrefix(dotted, "registry."),
			"%s must stay config-file-only", dotted)
		assert.NotEqual(t, "server.presence.cluster_emit", dotted)
	}
}

// TestLoadEnvOverridesFileAndEnvOnlyKey pins the Load-level contract the
// former viper BindEnv tests covered: the environment wins over the file,
// and a key absent from the file is still applied from the environment.
func TestLoadEnvOverridesFileAndEnvOnlyKey(t *testing.T) {
	t.Setenv("MESSAGELOOP_SERVER_NAMESPACE", "from-env")
	t.Setenv("MESSAGELOOP_BROKER_TYPE", "redis")
	t.Setenv("MESSAGELOOP_BROKER_REDIS_ADDR", "redis:6379")
	t.Setenv("MESSAGELOOP_BROKER_REDIS_STREAM_APPROXIMATE", "true")
	t.Setenv("MESSAGELOOP_TRANSPORT_WEBSOCKET_ALLOWED_ORIGINS", "https://a.example.com,https://b.example.com")

	yaml := `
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
`
	cfg := writeAndLoad(t, yaml)
	assert.Equal(t, "from-env", cfg.Server.Namespace, "the environment wins over the file")
	assert.Equal(t, "redis", cfg.Broker.Type, "a key absent from the file binds from the environment")
	assert.Equal(t, "redis:6379", cfg.Broker.Redis.Addr)
	assert.True(t, cfg.Broker.Redis.StreamApproximate)
	assert.Equal(t,
		[]string{"https://a.example.com", "https://b.example.com"},
		cfg.Transport.WebSocket.AllowedOrigins, "string slices take comma-separated values")
	assert.Equal(t, "/ws", cfg.Transport.WebSocket.Path, "the untouched file value survives")
	require.NoError(t, cfg.Validate())
}

// TestLoadEnvPointerKeys pins the two pointer admission keys (S1M-14): the
// override must produce a set pointer, not silently stay on the default —
// the shape igniti's own env walker cannot express (load.go extends it).
func TestLoadEnvPointerKeys(t *testing.T) {
	t.Setenv("MESSAGELOOP_SERVER_LIMITS_MAX_PENDING_CONNECTIONS", "8000")
	t.Setenv("MESSAGELOOP_SERVER_LIMITS_MAX_CONNECTS_PER_SECOND", "2000")
	t.Setenv("MESSAGELOOP_CLUSTER_TAKEOVER_TIMEOUT", "1500ms")
	t.Setenv("MESSAGELOOP_CLUSTER_MAX_CONCURRENT_RESUMES", "500")

	cfg := writeAndLoad(t, minimalBootstrapYAML)
	require.NotNil(t, cfg.Server.Limits.MaxPendingConnections, "the env override must set the pointer key")
	assert.Equal(t, 8000, *cfg.Server.Limits.MaxPendingConnections)
	require.NotNil(t, cfg.Server.Limits.MaxConnectsPerSecond)
	assert.Equal(t, 2000, *cfg.Server.Limits.MaxConnectsPerSecond)
	assert.Equal(t, "1500ms", cfg.Cluster.TakeoverTimeout)
	assert.Equal(t, 500, cfg.Cluster.MaxConcurrentResumes)
}

// TestLoadEnvSeededBlocks pins the pointer-block contract: the env layer may
// override the leaves of a file-seeded block (server.broadcast.enabled,
// server.presence_batching.*) but can never conjure the block itself — nil
// stays nil, the blocks' documented config-file-only switch.
func TestLoadEnvSeededBlocks(t *testing.T) {
	t.Setenv("MESSAGELOOP_SERVER_BROADCAST_ENABLED", "false")
	t.Setenv("MESSAGELOOP_SERVER_PRESENCE_BATCHING_MAX_DELAY", "250ms")
	t.Setenv("MESSAGELOOP_SERVER_PRESENCE_BATCHING_MAX_EVENTS", "16")

	seeded := writeAndLoad(t, `
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
broker:
  type: memory
server:
  broadcast:
    max_delay: 8ms
  presence_batching:
    max_delay: 100ms
`)
	require.NotNil(t, seeded.Server.Broadcast)
	require.NotNil(t, seeded.Server.Broadcast.Enabled, "the enabled switch must bind from env")
	assert.False(t, *seeded.Server.Broadcast.Enabled, "the env override wins over the file value")
	require.NotNil(t, seeded.Server.PresenceBatching)
	assert.Equal(t, "250ms", seeded.Server.PresenceBatching.MaxDelay, "the env override wins over the file value")
	assert.Equal(t, 16, seeded.Server.PresenceBatching.MaxEvents)

	// Without a file-seeded block the env vars cannot create it.
	unseeded := writeAndLoad(t, minimalBootstrapYAML)
	assert.Nil(t, unseeded.Server.Broadcast, "the broadcast block stays config-file-only")
	assert.Nil(t, unseeded.Server.PresenceBatching, "the presence_batching block stays config-file-only")
}

// TestLoadEnvSharedTLSAliases pins the shared TLSConfig alias tags: each
// transport's TLS env names land in its own config path.
func TestLoadEnvSharedTLSAliases(t *testing.T) {
	t.Setenv("MESSAGELOOP_TRANSPORT_WEBSOCKET_TLS_CERT_FILE", "/p/ws.crt")
	t.Setenv("MESSAGELOOP_TRANSPORT_WEBSOCKET_TLS_KEY_FILE", "/p/ws.key")

	cfg := writeAndLoad(t, minimalBootstrapYAML)
	assert.Equal(t, "/p/ws.crt", cfg.Transport.WebSocket.TLS.CertFile)
	assert.Equal(t, "/p/ws.key", cfg.Transport.WebSocket.TLS.KeyFile)
	// The sibling paths sharing the struct stay untouched.
	assert.Empty(t, cfg.Transport.GRPC.TLS.CertFile)
	assert.Empty(t, cfg.Server.API.TLS.CertFile)
}

// TestLoadNoFileIsDefaultsPlusEnv pins the flag behavior change: without
// --config the process starts on pure defaults + environment — no implicit
// "." search (explicit over implicit).
func TestLoadNoFileIsDefaultsPlusEnv(t *testing.T) {
	t.Setenv("MESSAGELOOP_BROKER_TYPE", "memory")
	t.Setenv("MESSAGELOOP_TRANSPORT_WEBSOCKET_ADDR", ":9099")
	t.Setenv("MESSAGELOOP_TRANSPORT_WEBSOCKET_PATH", "/ws")

	cfg, err := config.Load(config.Config{})
	require.NoError(t, err)
	assert.Equal(t, ":9099", cfg.Transport.WebSocket.Addr)
	assert.Equal(t, "memory", cfg.Broker.Type)
	assert.Empty(t, cfg.Server.Namespace, "defaults only — no file was read")
}

// TestLoadUnknownKeyRejected pins the igniti file semantics: a non-empty
// config path with an unknown key is a startup error (the former viper
// loader silently ignored typos).
func TestLoadUnknownKeyRejected(t *testing.T) {
	path := t.TempDir() + "/bad.yaml"
	require.NoError(t, os.WriteFile(path, []byte("server:\n  namespace: dev\n  bogus_key: 1\n"), 0o600))
	_, err := config.Load(config.Config{}, config.WithFile(path))
	require.Error(t, err, "unknown keys under a non-empty --config path must fail startup")
}

// TestRepositoryConfigsValidateAndPrebind loads every YAML config shipped in
// the repository through config.Load — the same path startup takes, so an
// unknown key (a startup error since the igniti migration) or a Validate
// regression fails here — and asserts both gRPC listeners (client + admin)
// can be pre-bound on ephemeral ports. This guards against a regression
// where the default config cannot start the server (e.g. a missing
// server.api section).
func TestRepositoryConfigsValidateAndPrebind(t *testing.T) {
	files := []string{
		"../../config.yaml",
		"../../config-example.yaml",
		"../../config-node1.yaml",
		"../../config-node2.yaml",
		"../../configs/cluster-example.yaml",
		"../../configs/test.yaml",
		"../../configs/docker.yaml",
	}
	for _, file := range files {
		t.Run(file, func(t *testing.T) {
			if _, err := os.Stat(file); os.IsNotExist(err) {
				// Local-only configs (e.g. a developer's own config.yaml or
				// cluster node files) are not shipped in the repository; the
				// guard applies to tracked configs only.
				t.Skipf("%s not present in this checkout (untracked local config)", file)
			}
			cfg, err := config.Load(config.Config{}, config.WithFile(file))
			require.NoError(t, err, "config must load (unknown keys are startup errors)")
			require.NoError(t, cfg.Validate(), "config must pass Validate")

			// Rewrite fixed addrs to ephemeral ports so pre-binding cannot
			// collide with a local service, then verify both gRPC listeners
			// can be prepared exactly like startup does.
			cfg.Transport.GRPC.Addr = "127.0.0.1:0"
			cfg.Server.API.Addr = "127.0.0.1:0"

			servers, err := prepareGRPCServers(&cfg, runtime.NewNode(nil), nil, nil)
			require.NoError(t, err, "gRPC servers must pre-bind with the config's addresses")
			servers.Close()
		})
	}
}

// minimalBootstrapYAML is the smallest config that passes Validate: the two
// mandatory addresses and the mandatory namespace.
const minimalBootstrapYAML = `
server:
  namespace: dev
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
broker:
  type: memory
`

// writeAndLoad writes yaml to a temp config file and loads it exactly like
// run() does.
func writeAndLoad(t *testing.T, yaml string) config.Config {
	t.Helper()
	path := t.TempDir() + "/config.yaml"
	require.NoError(t, os.WriteFile(path, []byte(yaml), 0o600))
	cfg, err := config.Load(config.Config{}, config.WithFile(path))
	require.NoError(t, err)
	return cfg
}
