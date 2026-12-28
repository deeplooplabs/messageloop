package main

// The config consistency gate, rewritten for the env-tag configuration
// (igniti contrib/config semantics): the `env:"MESSAGELOOP_..."` struct
// tags in internal/config plus the explicit per-path TLS table in
// internal/config/load.go are the runtime's source of env visibility, and
// config.EnvConfigKeys is the documentation mirror. This file pins them
// together — bidirectional alignment plus the mechanical
// MESSAGELOOP_<UPPERCASE_PATH> naming rule — and walks every repository
// config through config.Load so an unknown key (now a startup error) can
// never ship.

import (
	"os"
	"reflect"
	"sort"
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
// every field carrying a binding env tag (non-empty, not "-") it calls visit
// with the field's dotted path, the raw tag, and whether the field was
// reached through a slice element (list elements are config-file-only by
// design, so any tag there is a bug). Fields with env:"-" and untagged
// struct / pointer-to-struct fields fall through to recursion (or nothing
// for scalar leaves); tagged fields terminate the recursion.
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
		if tag, ok := field.Tag.Lookup("env"); ok && tag != "" && tag != "-" {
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

// TestEnvTagsMatchManifest pins the two-way alignment between env bindings
// and the EnvConfigKeys manifest:
//
//   - every binding name (from struct tags or from the explicit TLS table)
//     appears exactly once in the manifest, and every manifest key except
//     the two proxy entries (which are list-element keys consumed by
//     ToProxyConfig, not tags) comes from exactly one binding;
//   - every tag name equals MESSAGELOOP_ + the field's dotted YAML path
//     upper-cased with underscores, and every TLS leaf carries env:"-" with
//     its derived per-path name bound by the TLS table;
//   - no binding exists under the config-file-only structures (authorizer,
//     proxy list elements, cluster.cells, registry, server.presence).
func TestEnvTagsMatchManifest(t *testing.T) {
	proxyKeys := map[string]bool{
		"proxy.auth_timeout":   true,
		"proxy.auth_cache_ttl": true,
	}
	tlsBlocks := []string{
		"server.api.tls",
		"transport.websocket.tls",
		"transport.grpc.tls",
		"transport.quic.tls",
		"transport.kcp.tls",
	}

	tagNames := map[string]bool{}     // every bound env variable name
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
		assert.Equal(t, []string{derived}, names,
			"tag on %s must be its single derived name (multi-name aliases are not supported by igniti)", dotted)
		for _, name := range names {
			tagNames[name] = true
		}
		derivedNames[derived] = true
		bindCount[derived]++
	})
	assert.Empty(t, taggedInSlice,
		"list elements (proxy entries, cluster.cells) must not carry env tags — config-file only")

	// TLS leaves must carry env:"-" so igniti's tag walker leaves them alone
	// (a tag on the shared TLSConfig would be applied to all five blocks at
	// once); their 10 derived per-path names are bound by applyTLSEnv.
	assertTLSBlocks(t, tlsBlocks)
	for _, block := range tlsBlocks {
		for _, leaf := range []string{"cert_file", "key_file"} {
			dotted := block + "." + leaf
			assert.False(t, taggedDotted[dotted], "TLS leaf %s must not bind via env tag", dotted)
			derived := envPath(dotted)
			tagNames[derived] = true
			derivedNames[derived] = true
			bindCount[derived]++
		}
	}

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
		"manifest size must be bound names + the two proxy list-element keys")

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

// assertTLSBlocks asserts TLSConfig appears at exactly the expected five
// dotted paths and each occurrence's CertFile / KeyFile carries env:"-".
func assertTLSBlocks(t *testing.T, expected []string) {
	t.Helper()
	tlsType := reflect.TypeOf(config.TLSConfig{})
	var found []string
	var walk func(tp reflect.Type, path string)
	walk = func(tp reflect.Type, path string) {
		for i := 0; i < tp.NumField(); i++ {
			f := tp.Field(i)
			fp := f.Name
			if name := f.Tag.Get("yaml"); name != "" && name != "-" {
				fp = strings.Split(name, ",")[0]
			}
			if path != "" {
				fp = path + "." + fp
			}
			ft := f.Type
			if ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			if ft == tlsType {
				found = append(found, fp)
				for _, leaf := range []string{"CertFile", "KeyFile"} {
					lf, ok := ft.FieldByName(leaf)
					require.True(t, ok)
					assert.Equal(t, "-", lf.Tag.Get("env"), "%s %s must carry env:\"-\"", fp, leaf)
				}
				continue
			}
			switch ft.Kind() {
			case reflect.Struct:
				walk(ft, fp)
			case reflect.Slice:
				if el := ft.Elem(); el.Kind() == reflect.Struct {
					walk(el, fp)
				}
			}
		}
	}
	walk(reflect.TypeOf(config.Config{}), "")
	sort.Strings(found)
	want := append([]string(nil), expected...)
	sort.Strings(want)
	assert.Equal(t, want, found, "TLSConfig must appear at exactly the five declared paths")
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
// override must produce a set pointer, not silently stay on the default.
// Native igniti contrib/config v0.2.0 behavior since §6.1b convergence.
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

// TestLoadEnvSharedTLSAliases pins the per-path TLS table: each of the five
// TLS blocks binds only its own variable pair, and never leaks into (or gets
// overwritten from) the other four blocks sharing TLSConfig.
func TestLoadEnvSharedTLSAliases(t *testing.T) {
	t.Run("websocket only leaves all siblings including server.api untouched", func(t *testing.T) {
		t.Setenv("MESSAGELOOP_TRANSPORT_WEBSOCKET_TLS_CERT_FILE", "/p/ws.crt")
		t.Setenv("MESSAGELOOP_TRANSPORT_WEBSOCKET_TLS_KEY_FILE", "/p/ws.key")

		cfg := writeAndLoad(t, minimalBootstrapYAML)
		assert.Equal(t, "/p/ws.crt", cfg.Transport.WebSocket.TLS.CertFile)
		assert.Equal(t, "/p/ws.key", cfg.Transport.WebSocket.TLS.KeyFile)
		assert.Empty(t, cfg.Server.API.TLS.CertFile, "first-name tag leak into server.api")
		assert.Empty(t, cfg.Transport.GRPC.TLS.CertFile)
		assert.Empty(t, cfg.Transport.QUIC.TLS.CertFile)
		assert.Empty(t, cfg.Transport.KCP.TLS.CertFile)
	})

	t.Run("server.api only leaves all four transports untouched", func(t *testing.T) {
		t.Setenv("MESSAGELOOP_SERVER_API_TLS_CERT_FILE", "/p/api.crt")
		t.Setenv("MESSAGELOOP_SERVER_API_TLS_KEY_FILE", "/p/api.key")

		cfg := writeAndLoad(t, minimalBootstrapYAML)
		assert.Equal(t, "/p/api.crt", cfg.Server.API.TLS.CertFile)
		assert.Equal(t, "/p/api.key", cfg.Server.API.TLS.KeyFile)
		assert.Empty(t, cfg.Transport.WebSocket.TLS.CertFile)
		assert.Empty(t, cfg.Transport.GRPC.TLS.CertFile)
		assert.Empty(t, cfg.Transport.QUIC.TLS.CertFile)
		assert.Empty(t, cfg.Transport.KCP.TLS.CertFile)
	})

	t.Run("all ten bind independently", func(t *testing.T) {
		t.Setenv("MESSAGELOOP_SERVER_API_TLS_CERT_FILE", "/p/api.crt")
		t.Setenv("MESSAGELOOP_SERVER_API_TLS_KEY_FILE", "/p/api.key")
		t.Setenv("MESSAGELOOP_TRANSPORT_WEBSOCKET_TLS_CERT_FILE", "/p/ws.crt")
		t.Setenv("MESSAGELOOP_TRANSPORT_WEBSOCKET_TLS_KEY_FILE", "/p/ws.key")
		t.Setenv("MESSAGELOOP_TRANSPORT_GRPC_TLS_CERT_FILE", "/p/grpc.crt")
		t.Setenv("MESSAGELOOP_TRANSPORT_GRPC_TLS_KEY_FILE", "/p/grpc.key")
		t.Setenv("MESSAGELOOP_TRANSPORT_QUIC_TLS_CERT_FILE", "/p/quic.crt")
		t.Setenv("MESSAGELOOP_TRANSPORT_QUIC_TLS_KEY_FILE", "/p/quic.key")
		t.Setenv("MESSAGELOOP_TRANSPORT_KCP_TLS_CERT_FILE", "/p/kcp.crt")
		t.Setenv("MESSAGELOOP_TRANSPORT_KCP_TLS_KEY_FILE", "/p/kcp.key")

		cfg := writeAndLoad(t, minimalBootstrapYAML)
		assert.Equal(t, "/p/api.crt", cfg.Server.API.TLS.CertFile)
		assert.Equal(t, "/p/api.key", cfg.Server.API.TLS.KeyFile)
		assert.Equal(t, "/p/ws.crt", cfg.Transport.WebSocket.TLS.CertFile)
		assert.Equal(t, "/p/ws.key", cfg.Transport.WebSocket.TLS.KeyFile)
		assert.Equal(t, "/p/grpc.crt", cfg.Transport.GRPC.TLS.CertFile)
		assert.Equal(t, "/p/grpc.key", cfg.Transport.GRPC.TLS.KeyFile)
		assert.Equal(t, "/p/quic.crt", cfg.Transport.QUIC.TLS.CertFile)
		assert.Equal(t, "/p/quic.key", cfg.Transport.QUIC.TLS.KeyFile)
		assert.Equal(t, "/p/kcp.crt", cfg.Transport.KCP.TLS.CertFile)
		assert.Equal(t, "/p/kcp.key", cfg.Transport.KCP.TLS.KeyFile)
	})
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

// TestLoadYAMLPlaceholder pins contrib/config v0.2.0's second env entry
// point — ${VAR} / ${VAR:-default} placeholders in YAML values — which stays
// enabled now that Load no longer passes WithoutEnv (migration doc §6.1b).
func TestLoadYAMLPlaceholder(t *testing.T) {
	t.Setenv("MESSAGELOOP_TEST_PH_WS_ADDR", "127.0.0.1:19080")
	t.Setenv("MESSAGELOOP_TEST_PH_RPC_TIMEOUT", "45s")

	cfg := writeAndLoad(t, `
server:
  namespace: dev
  rpc_timeout: ${MESSAGELOOP_TEST_PH_RPC_TIMEOUT}
transport:
  websocket:
    addr: ${MESSAGELOOP_TEST_PH_WS_ADDR}
    path: ${MESSAGELOOP_TEST_PH_UNSET_PATH:-/ws}
  grpc:
    addr: ":9090"
broker:
  type: memory
`)
	assert.Equal(t, "127.0.0.1:19080", cfg.Transport.WebSocket.Addr)
	assert.Equal(t, "45s", cfg.Server.RPCTimeout)
	assert.Equal(t, "/ws", cfg.Transport.WebSocket.Path, "unset placeholder falls back to its default")

	// A placeholder with neither env value nor default fails startup.
	path := t.TempDir() + "/missing.yaml"
	require.NoError(t, os.WriteFile(path, []byte("server:\n  namespace: ${MESSAGELOOP_TEST_PH_UNSET_REQUIRED}\n"), 0o600))
	_, err := config.Load(config.Config{}, config.WithFile(path))
	require.Error(t, err, "an unset ${VAR} placeholder without default must fail startup")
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
