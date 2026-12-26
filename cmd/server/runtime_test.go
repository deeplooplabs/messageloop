package main

import (
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/runtime"
)

func TestPrepareGRPCServers_CleansUpClientListenerOnAPIFailure(t *testing.T) {
	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := reserved.Addr().String()
	require.NoError(t, reserved.Close())

	cfg := &config.Config{
		Server: config.Server{
			API: config.ServerAPI{Addr: addr},
		},
		Transport: config.Transport{
			GRPC: config.GRPCTransport{Addr: addr},
		},
	}

	_, err = prepareGRPCServers(cfg, runtime.NewNode(nil), nil, nil)
	require.Error(t, err)

	rebound, err := net.Listen("tcp", addr)
	require.NoError(t, err)
	require.NoError(t, rebound.Close())
}

func TestPrepareGRPCServers_RequiresAPIAddr(t *testing.T) {
	cfg := &config.Config{
		Transport: config.Transport{
			GRPC: config.GRPCTransport{Addr: "127.0.0.1:0"},
		},
	}

	_, err := prepareGRPCServers(cfg, runtime.NewNode(nil), nil, nil)
	require.EqualError(t, err, "grpc-api-server addr is required")
}

// TestClusterDurationOrAndLeaveRateOr pin the S1M-11 config-injection
// helpers: every cluster control-plane key reaches its constructor — valid
// values pass through, unset keys keep the runtime default, and (Validate
// already having run) unparsable values fall back to the safe default rather
// than poisoning startup.
func TestClusterDurationOrAndLeaveRateOr(t *testing.T) {
	require.Equal(t, 20*time.Second, clusterDurationOr("20s", 20*time.Second), "a valid value passes through")
	require.Equal(t, 45*time.Second, clusterDurationOr("45s", 20*time.Second), "a non-default value passes through")
	require.Equal(t, 20*time.Second, clusterDurationOr("", 20*time.Second), "unset keeps the default")
	require.Equal(t, 20*time.Second, clusterDurationOr("0s", 20*time.Second), "non-positive falls back (Validate rejects it first)")
	require.Equal(t, 20*time.Second, clusterDurationOr("garbage", 20*time.Second), "unparsable falls back (Validate rejects it first)")

	require.Equal(t, 2000, clusterLeaveRateOr(2000, 2000))
	require.Equal(t, 5000, clusterLeaveRateOr(5000, 2000), "a non-default rate passes through")
	require.Equal(t, 2000, clusterLeaveRateOr(0, 2000), "0 keeps the default")
	require.Equal(t, 2000, clusterLeaveRateOr(-3, 2000), "negative falls back (Validate rejects it first)")
}
