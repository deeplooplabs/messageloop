package main

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/runtime"
)

func TestNewQUICServer_DisabledWhenAddrEmpty(t *testing.T) {
	cfg := &config.Config{}
	server, err := newQUICServer(cfg, runtime.NewNode(nil))
	require.NoError(t, err)
	require.Nil(t, server)
}

func TestNewQUICServer_PrebindsInsecure(t *testing.T) {
	cfg := &config.Config{
		Transport: config.Transport{
			QUIC: config.QUICTransport{Addr: "127.0.0.1:0", Insecure: true},
		},
	}
	server, err := newQUICServer(cfg, runtime.NewNode(nil))
	require.NoError(t, err)
	require.NotNil(t, server)
	require.NotEmpty(t, server.Addr())
	require.NoError(t, server.Close())
}

// TestNewRegistryResolver pins the registry assembly contract (v1.1 PR-A,
// design §4.7): disabled yields nils (no redis client is built), enabled
// yields the node-level Resolver plus the backend and the independent client,
// and all three expose Close. Nothing dials Redis here: redis.NewClient and
// registry.NewResolver are lazy, so no server is needed.
func TestNewRegistryResolver(t *testing.T) {
	disabled := &config.Config{}
	resolver, disc, client, err := newRegistryResolver(disabled)
	require.NoError(t, err)
	require.Nil(t, resolver)
	require.Nil(t, disc)
	require.Nil(t, client)

	enabled := &config.Config{
		Registry: config.RegistryConfig{
			Enabled: true,
			Backend: "redis",
			Redis: config.RegistryRedisConfig{
				Addr:      "127.0.0.1:6379",
				KeyPrefix: config.DefaultRegistryKeyPrefix,
			},
		},
	}
	resolver, disc, client, err = newRegistryResolver(enabled)
	require.NoError(t, err)
	require.NotNil(t, resolver)
	require.NotNil(t, disc)
	require.NotNil(t, client)
	require.NoError(t, resolver.Close())
	require.NoError(t, disc.Close())
	require.NoError(t, client.Close())

	cluster := &config.Config{
		Registry: config.RegistryConfig{
			Enabled: true,
			Backend: "redis",
			Redis: config.RegistryRedisConfig{
				Cluster:   true,
				Addrs:     []string{"127.0.0.1:7000", "127.0.0.1:7001"},
				KeyPrefix: config.DefaultRegistryKeyPrefix,
			},
		},
	}
	resolver, disc, client, err = newRegistryResolver(cluster)
	require.NoError(t, err)
	require.IsType(t, &redis.ClusterClient{}, client)
	require.NoError(t, resolver.Close())
	require.NoError(t, disc.Close())
	require.NoError(t, client.Close())
}

func TestBuildWebSocketOptions_ReadTimeoutApplied(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := &config.Config{
		Transport: config.Transport{
			WebSocket: config.WebSocketTransport{Addr: ":9080", Path: "/ws", ReadTimeout: "75s"},
		},
	}
	opts := buildWebSocketOptions(cfg, logger)
	require.Equal(t, 75*time.Second, opts.ReadTimeout)
}

func TestBuildWebSocketOptions_ReadTimeoutDisabledWithZero(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := &config.Config{
		Transport: config.Transport{
			WebSocket: config.WebSocketTransport{Addr: ":9080", Path: "/ws", ReadTimeout: "0s"},
		},
	}
	opts := buildWebSocketOptions(cfg, logger)
	require.Equal(t, time.Duration(0), opts.ReadTimeout)
}

func TestBuildWebSocketOptions_EmptyReadTimeoutKeepsZero(t *testing.T) {
	// Unconfigured read_timeout must remain zero so the handler falls back
	// to its heartbeat-based default deadline.
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := &config.Config{
		Transport: config.Transport{
			WebSocket: config.WebSocketTransport{Addr: ":9080", Path: "/ws"},
		},
	}
	opts := buildWebSocketOptions(cfg, logger)
	require.Equal(t, time.Duration(0), opts.ReadTimeout)
}
