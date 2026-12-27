package main

import (
	"context"
	"fmt"
	"syscall"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/log"
	proxyproxy "github.com/deeplooplabs/messageloop/internal/proxy"
	"github.com/deeplooplabs/messageloop/internal/runtime"
	"github.com/deeplooplabs/messageloop/internal/serverapi"
	"github.com/deeplooplabs/messageloop/pkg/transport/grpc"
)

type preparedGRPCServers struct {
	client *grpc.Server
	admin  *grpc.Server
}

// Units exposes both gRPC servers as igniti units. The grpc.Server's
// Run/Shutdown pair satisfies igniti.Unit structurally (the transport
// package itself imports no framework).
func (s *preparedGRPCServers) Units() []igniti.Unit {
	if s == nil {
		return nil
	}
	return []igniti.Unit{s.client, s.admin}
}

// Close releases both pre-bound gRPC listeners. It is invoked from the drain
// function (step 1) as a defensive measure so listeners cannot leak even if
// a unit fails to start after prepareGRPCServers.
func (s *preparedGRPCServers) Close() {
	if s == nil {
		return
	}
	if s.admin != nil {
		_ = s.admin.Close()
	}
	if s.client != nil {
		_ = s.client.Close()
	}
}

func newGRPCClientServer(cfg *config.Config, node *runtime.Node) (*grpc.Server, error) {
	opts := grpc.Options{
		Addr:           cfg.Transport.GRPC.Addr,
		TLSCertFile:    cfg.Transport.GRPC.TLS.CertFile,
		TLSKeyFile:     cfg.Transport.GRPC.TLS.KeyFile,
		MaxRecvMsgSize: node.MaxMessageSize(),
	}
	if cfg.Transport.GRPC.WriteTimeout != "" {
		if d, err := time.ParseDuration(cfg.Transport.GRPC.WriteTimeout); err == nil {
			opts.WriteTimeout = d
		}
	}
	return grpc.PrepareClientServer(opts, node)
}

func newGRPCAPIServer(cfg *config.Config, node *runtime.Node, adminAuthRequests, adminRPCs *prometheus.CounterVec) (*grpc.Server, error) {
	return serverapi.PrepareServer(grpc.Options{
		Addr:                 cfg.Server.API.Addr,
		TLSCertFile:          cfg.Server.API.TLS.CertFile,
		TLSKeyFile:           cfg.Server.API.TLS.KeyFile,
		AuthTokens:           cfg.Server.API.AuthTokens,
		APIAllowInsecure:     cfg.Server.API.AllowInsecure,
		APIAuthCacheTTL:      apiAuthCacheTTL(cfg),
		APIFindProxy:         apiAuthFindProxy(cfg, node),
		APICapabilityCeiling: cfg.Server.API.Capabilities,
	}, node, adminAuthRequests, adminRPCs)
}

// apiAuthCacheTTL parses server.api.auth_cache_ttl. An empty
// value resolves to 0 (= the resolver's 30s default); unparsable or
// non-positive values cannot occur — config.Validate rejects them — and are
// defensively treated as 0.
func apiAuthCacheTTL(cfg *config.Config) time.Duration {
	if cfg.Server.API.AuthCacheTTL == "" {
		return 0
	}
	d, err := time.ParseDuration(cfg.Server.API.AuthCacheTTL)
	if err != nil || d <= 0 {
		return 0
	}
	return d
}

// apiAuthFindProxy returns the proxy assigned with api_auth: true (at
// most one — config.Validate enforces the uniqueness), or nil when nothing
// is assigned. The instance is resolved by configuration name via
// Router.ByName: the assignment is explicit (design G3), so no glob
// semantics are involved — an earlier broad pattern cannot shadow the
// assigned proxy and a route-less entry stays reachable.
func apiAuthFindProxy(cfg *config.Config, node *runtime.Node) func() proxyproxy.Proxy {
	var assigned *config.ProxyConfig
	for i := range cfg.Proxy {
		if cfg.Proxy[i].APIAuth {
			assigned = &cfg.Proxy[i]
			break
		}
	}
	if assigned == nil {
		return nil
	}
	return func() proxyproxy.Proxy {
		return node.FindProxyByName(assigned.Name)
	}
}

// prepareGRPCServers pre-binds both gRPC listeners. If the admin server fails
// to prepare, the client server is closed so its listener is released.
func prepareGRPCServers(cfg *config.Config, node *runtime.Node, adminAuthRequests, adminRPCs *prometheus.CounterVec) (*preparedGRPCServers, error) {
	clientServer, err := newGRPCClientServer(cfg, node)
	if err != nil {
		return nil, err
	}

	adminServer, err := newGRPCAPIServer(cfg, node, adminAuthRequests, adminRPCs)
	if err != nil {
		_ = clientServer.Close()
		return nil, err
	}

	return &preparedGRPCServers{client: clientServer, admin: adminServer}, nil
}

// fdReserveHeadroom is the connection budget kept spare on top of
// server.limits.max_connections: listeners, Redis/proxy/registry client
// sockets and internal fds must never consume the budget a full connection
// load needs (S1M-04, design §3.5 启动预检).
const fdReserveHeadroom = 1024

// getRLIMITNoFile and setRLIMITNoFile wrap syscall.Get/Setrlimit for
// RLIMIT_NOFILE. They are vars so the fd-preflight tests can inject fake
// limit tables without needing root or a real rlimit bump.
var (
	getRLIMITNoFile = func() (syscall.Rlimit, error) {
		var rl syscall.Rlimit
		if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rl); err != nil {
			return syscall.Rlimit{}, err
		}
		return rl, nil
	}
	setRLIMITNoFile = func(rl syscall.Rlimit) error {
		return syscall.Setrlimit(syscall.RLIMIT_NOFILE, &rl)
	}
)

// fdPreflight resolves the effective RLIMIT_NOFILE for a node configured to
// serve maxConnections authenticated connections (S1M-04). When the soft
// limit is below maxConnections+fdReserveHeadroom it first raises the soft
// limit to the hard limit (never beyond); if even the hard limit cannot cover
// the budget, startup is refused with an actionable error. maxConnections <= 0
// (unlimited) never raises anything: the caller still logs the effective
// limits. Injected get/set keep the branches testable.
func fdPreflight(maxConnections int, get func() (syscall.Rlimit, error), set func(syscall.Rlimit) error) (before, after syscall.Rlimit, raised bool, err error) {
	rl, err := get()
	if err != nil {
		return syscall.Rlimit{}, syscall.Rlimit{}, false, fmt.Errorf("read RLIMIT_NOFILE: %w", err)
	}
	before, after = rl, rl
	if maxConnections <= 0 {
		return before, after, false, nil
	}
	// int64 domain: RLIMIT_NOFILE values fit comfortably and the field types
	// differ per platform (uint64 on Linux, int64 on darwin).
	needed := int64(maxConnections) + int64(fdReserveHeadroom)
	cur, hard := int64(rl.Cur), int64(rl.Max)
	if cur >= needed {
		return before, after, false, nil
	}
	if hard < needed {
		return before, after, false, fmt.Errorf(
			"server.limits.max_connections (%d) requires an RLIMIT_NOFILE soft limit of at least %d, but the hard limit is %d — raise the hard limit first (e.g. systemd LimitNOFILE, Docker ulimits, or ulimit -Hn) or lower max_connections",
			maxConnections, needed, hard)
	}
	raisedLimit := rl
	raisedLimit.Cur = rl.Max
	if err := set(raisedLimit); err != nil {
		return before, after, false, fmt.Errorf("raise RLIMIT_NOFILE soft limit to the hard limit (%d): %w", hard, err)
	}
	return before, raisedLimit, true, nil
}

// fdPreflightLogMessage renders the one always-on startup log line: the
// effective fd limits, whether the soft limit was raised, and the GOMEMLIMIT
// sizing advice. Extracted as a pure function so the print branch is testable.
func fdPreflightLogMessage(maxConnections int, before, after syscall.Rlimit, raised bool) string {
	if raised {
		return fmt.Sprintf(
			"fd preflight: raised RLIMIT_NOFILE soft limit %d → %d (hard %d) for server.limits.max_connections=%d; set GOMEMLIMIT (e.g. GOMEMLIMIT=6GiB) to bound the Go GC when serving large connection counts",
			int64(before.Cur), int64(after.Cur), int64(after.Max), maxConnections)
	}
	return fmt.Sprintf(
		"fd preflight: RLIMIT_NOFILE soft %d hard %d (server.limits.max_connections=%d); set GOMEMLIMIT (e.g. GOMEMLIMIT=6GiB) to bound the Go GC when serving large connection counts",
		int64(after.Cur), int64(after.Max), maxConnections)
}

// preflightFileDescriptors runs the fd preflight and always logs the one
// effective-limits line with the GOMEMLIMIT advice. It returns an error (and
// the caller refuses startup) when the configured max_connections cannot be
// covered even by the hard limit.
func preflightFileDescriptors(maxConnections int) error {
	before, after, raised, err := fdPreflight(maxConnections, getRLIMITNoFile, setRLIMITNoFile)
	if err != nil {
		return err
	}
	log.InfoContext(context.Background(), fdPreflightLogMessage(maxConnections, before, after, raised))
	return nil
}
