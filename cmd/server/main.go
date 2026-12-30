package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/deeplooplabs/igniti"
	ignitihttp "github.com/deeplooplabs/igniti/contrib/builtin/http"
	"github.com/deeplooplabs/igniti/contrib/registry"
	registryredis "github.com/deeplooplabs/igniti/contrib/registry-redis"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	slogzap "github.com/samber/slog-zap/v2"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/deeplooplabs/messageloop/internal/cluster"
	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/log"
	mlmetrics "github.com/deeplooplabs/messageloop/internal/metrics"
	proxyproxy "github.com/deeplooplabs/messageloop/internal/proxy"
	"github.com/deeplooplabs/messageloop/internal/registryhttp"
	"github.com/deeplooplabs/messageloop/internal/runtime"
	"github.com/deeplooplabs/messageloop/internal/session"
	"github.com/deeplooplabs/messageloop/internal/stream"
	"github.com/deeplooplabs/messageloop/pkg/redisbroker"
	"github.com/deeplooplabs/messageloop/pkg/transport/kcp"
	"github.com/deeplooplabs/messageloop/pkg/transport/quic"
	"github.com/deeplooplabs/messageloop/pkg/transport/ws"
)

func main() {
	if err := run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	fs := flag.NewFlagSet("messageloop", flag.ContinueOnError)
	configPath := fs.String("config", "", "config file path")
	fs.StringVar(configPath, "c", "", "config file path (shorthand)")
	logLevel := fs.String("log-level", "", "log level, default info")
	if err := fs.Parse(os.Args[1:]); err != nil {
		return err
	}

	cfg, err := config.Load(config.Config{}, config.WithFile(*configPath))
	if err != nil {
		return err
	}

	// Build the logger before Validate so every startup warning (the
	// heartbeat sanity check, the placeholder credentials, the cell table
	// warning, the fd preflight line) lands in the same zap core as the
	// runtime logs — exactly where the former lynx logger provider put them.
	logger, syncFn, err := newLogger(*logLevel)
	if err != nil {
		return err
	}
	// The application's explicit assembly-point assignment (the framework
	// itself never calls slog.SetDefault): this is the fallback anchor
	// internal/log reads, so every log.WarnContext/ErrorContext call site
	// writes to this logger.
	slog.SetDefault(logger)
	defer syncFn()

	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("invalid config: %w", err)
	}
	warnPlaceholderCredentials(&cfg)
	warnCellRoutingConfig(&cfg)

	// Startup fd preflight (S1M-04, design §3.5): raise the soft
	// RLIMIT_NOFILE to the hard limit when the configured connection
	// ceiling needs it, refuse startup when even the hard limit falls
	// short, and always log the effective limits with a GOMEMLIMIT
	// sizing hint. Non-Unix platforms log that the check is skipped.
	if err := preflightFileDescriptors(cfg.Server.Limits.MaxConnections); err != nil {
		return err
	}

	node := runtime.NewNode(&cfg.Server)
	// cluster.resume_window (S1M-10): the detached retention window the
	// session expiry timers read. NewNode defaults it to 10m; an explicit
	// value overrides (0 disables the detached retention timer), and an
	// empty or unparsable value keeps the default (Validate rejects the
	// latter before startup reaches here).
	if d, err := time.ParseDuration(cfg.Cluster.ResumeWindow); err == nil {
		node.SetResumeWindow(d)
	}
	// cluster.offset_flush_interval (S1M-13): the periodic offsets-HASH
	// flush period the node's flush loop ticks at. NewNode defaults it to
	// 60s; an explicit value overrides, and an explicit 0 disables ONLY
	// the periodic flush (the detach write stays — it is then the
	// offsets' only persistence point). Deliberately not
	// clusterDurationOr: that helper would swallow a configured 0.
	if d, err := time.ParseDuration(cfg.Cluster.OffsetFlushInterval); err == nil {
		node.SetOffsetFlushInterval(d)
	}
	// cluster.projection_flush_interval (S1M-18): the shared channel
	// projection batch flush period the node's dirty-set loop ticks at.
	// NewNode defaults it to 1s; an explicit value overrides, and an
	// explicit 0 disables the batch flush (per-adjustment round trips —
	// the direct-mode escape hatch). Same parse rule as the offsets key:
	// a configured 0 must reach the node.
	if d, err := time.ParseDuration(cfg.Cluster.ProjectionFlushInterval); err == nil {
		node.SetProjectionFlushInterval(d)
	}
	// S1M-14 resume storm limits (design §3.3 resume): the node-level
	// resume concurrency ceiling and the shared replay budget. NewNode
	// already defaults both (2000 / 50000); the cluster keys override,
	// with 0 applying the runtime default (the leave_rate form — an
	// operator cannot get a ceiling-less node by spelling 0).
	node.SetMaxConcurrentResumes(clusterPositiveIntOr(cfg.Cluster.MaxConcurrentResumes, runtime.DefaultMaxConcurrentResumes))
	node.SetResumeReplayRate(clusterPositiveIntOr(cfg.Cluster.ResumeReplayRate, runtime.DefaultResumeReplayRate))
	// S1M-19 cell routing (design §3.6): push the resolved cell identity
	// and the static routing table into the session plane. The connect
	// and resume checkpoints read this package-level snapshot; it is
	// installed here — before any listener can accept a Connect — and
	// never mutated again (hot reload is a non-goal). An empty cluster
	// .cells table leaves the checkpoints pass-through (the rollback
	// invariant) while the Connected echo still carries the identity.
	session.SetCellRouting(session.CellRouting{
		CellID: cfg.Cluster.ResolveCellID(),
		Cells:  cfg.Cluster.Cells,
	})
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	metricsRegisterer := prometheus.Registerer(reg)
	if cfg.Cluster.Enabled && cfg.Cluster.NodeID != "" {
		// Tag every messageloop metric with the configured node_id so
		// multi-node deployments can be aggregated per node.
		metricsRegisterer = prometheus.WrapRegistererWith(prometheus.Labels{"node_id": cfg.Cluster.NodeID}, reg)
	}
	metrics := mlmetrics.NewMetrics(metricsRegisterer)
	node.SetMetrics(metrics)

	cluster, err := setupCluster(&cfg, node, metrics)
	if err != nil {
		return err
	}
	node.SetCluster(cluster)
	if cluster.Enabled() && cluster.Backend() == "redis" {
		// Presence state lives in Redis; wire the store explicitly at
		// assembly time so the setupCluster side effect is visible here.
		node.SetPresenceStore(redisbroker.NewPresenceStore(cfg.Broker.Redis))
	}

	broker, err := newBroker(&cfg)
	if err != nil {
		return err
	}
	node.SetBroker(broker)
	// Wire the shared metrics into the broker when it supports them (the
	// Redis broker counts live-drop seq gaps, D3); the memory broker does
	// not implement SetMetrics and stays unwired.
	if metricsAware, ok := broker.(interface{ SetMetrics(*mlmetrics.Metrics) }); ok {
		metricsAware.SetMetrics(metrics)
	}

	// The health endpoint probes Redis connectivity whenever the broker
	// can ping — including the non-cluster Redis-broker topology (P1-19):
	// a Redis outage must turn /health 503 instead of serving 200.
	if pinger, ok := broker.(interface{ Ping(context.Context) error }); ok {
		node.SetHealthCheck(pinger.Ping)
	}

	// Service registry discovery stack (v1.1 PR-A, design §4.7). The
	// Resolver is held by main and closed on shutdown; the proxies hand
	// it to ServiceProxy instances via SetupProxy, which reject a
	// service-type config when it is nil (registry disabled).
	registryResolver, registryDisc, registryRedisClient, err := newRegistryResolver(&cfg)
	if err != nil {
		return err
	}

	if err = setupProxy(&cfg, node, registryResolver); err != nil {
		return err
	}

	grpcServers, err := prepareGRPCServers(&cfg, node, metrics.ServerAPIAuthRequests, metrics.ServerAPIRPCs)
	if err != nil {
		return err
	}

	wsServer := newWebSocketServer(&cfg, node, logger)
	adminServer, err := newAdminServer(&cfg, node, reg, registryDisc)
	if err != nil {
		return err
	}
	quicServer, err := newQUICServer(&cfg, node)
	if err != nil {
		return err
	}
	kcpServer, err := newKCPServer(&cfg, node)
	if err != nil {
		return err
	}

	// The units. Up/Down satisfy igniti v0.4's Unit structurally — the
	// transport packages import no framework.
	nodeUnit := igniti.NewUnit(node.Run, func(context.Context) error {
		// Step 4 of the drain protocol runs here (the lifecycle shutdown
		// phase, after the drain function): the existing cluster shutdown
		// flow (cluster teardown, proxy router close, and a final no-op
		// DrainAll sweep for any session that slipped past step 1). The
		// node bounds itself at runtime.DefaultShutdownTimeout.
		node.Shutdown()
		return nil
	})
	units := []igniti.Unit{
		igniti.Named("node", nodeUnit),
		// The admin listener stays up through the whole drain (its Shutdown
		// only runs in the shutdown phase) so the draining state stays
		// observable via /health 503 and /metrics.
		igniti.Named("admin-http", adminServer),
		igniti.Named("websocket", wsServer),
		igniti.Named("grpc-client", grpcServers.client),
		igniti.Named("grpc-api", grpcServers.admin),
	}
	if quicServer != nil {
		units = append(units, igniti.Named("quic", quicServer))
	}
	if kcpServer != nil {
		units = append(units, igniti.Named("kcp", kcpServer))
	}

	// S1M-15 drain protocol (design §3.3:304-313): SIGTERM always drains —
	// there is no second mode. The fixed four-step order:
	//  1. readiness 0 (/health 503) + close every client listener so no new
	//     session can start; the admin HTTP listener stays up (its unit
	//     Shutdown only runs in the later shutdown phase) so the draining
	//     state stays observable.
	//  2. every session gets Redirect{DRAIN, retry_after uniform in
	//     [0, drain_window)} and is closed with 3516 — Redirect first, then
	//     the disconnect (the client does the stagger via retry_after).
	//  3. wait drain_window + close grace, then the DrainAll(3516) fallback.
	//  4. the existing cluster shutdown flow (node.Shutdown, unchanged —
	//     it now runs as the node unit's Shutdown, after this function).
	// Steps 1-3 live in the drain function below; the drain-func budget
	// (config.ProcessShutdownBudget) covers them, the node unit's Shutdown
	// (step 4) and the registry closers run afterwards under their own 10s
	// and 5s budgets — worst case 45s end to end, and the realistic path is
	// unchanged (Validate keeps drain_window + 10s ≤ 30s).
	drainWindow := config.DefaultShutdownDrainWindow
	if d, err := time.ParseDuration(cfg.Server.Shutdown.DrainWindow); err == nil && d > 0 {
		drainWindow = d
	}
	drainFn := func(ctx context.Context) error {
		// Step 1: flip readiness and stop accepting new connections.
		node.BeginDrain()
		// Close the WebSocket listener first (the lifecycle Shutdown would
		// only run after the drain function; http.Server.Shutdown is
		// idempotent and hijacked WS connections are unaffected by it).
		// Then release the pre-bound gRPC / QUIC / KCP listeners.
		_ = wsServer.Shutdown(ctx)
		grpcServers.Close()
		if quicServer != nil {
			_ = quicServer.Close()
		}
		if kcpServer != nil {
			_ = kcpServer.Close()
		}
		// Steps 2+3: Redirect{DRAIN}+3516 per session, wait for the drain
		// window plus the close grace, then the DrainAll fallback.
		node.DrainSessions(drainWindow)
		return nil
	}

	// Stop the registry last: the Resolver's watch goroutines, then the
	// backend's Pub/Sub watchers, then the dedicated client pool — LIFO of
	// the registration order below. registryredis.New received a
	// caller-built client, so its Close does not close it — each layer is
	// torn down explicitly (design §4.7).
	var registryClosers []igniti.Closer
	if registryRedisClient != nil {
		registryClosers = append(registryClosers, igniti.CloseFunc(func(context.Context) error {
			return registryRedisClient.Close()
		}))
	}
	if registryDisc != nil {
		registryClosers = append(registryClosers, igniti.CloseFunc(func(context.Context) error {
			return registryDisc.Close()
		}))
	}
	if registryResolver != nil {
		registryClosers = append(registryClosers, igniti.CloseFunc(func(context.Context) error {
			return registryResolver.Close()
		}))
	}

	// The termination budgets, in three segments since the igniti migration
	// (the ProcessShutdownBudget doc comment in internal/config carries the
	// same story):
	//  - drain-func budget (30s): the four-step drain's steps 1-3 —
	//    config.Validate guarantees drain_window + 10s fits inside it.
	//  - shutdown budget (10s): node.Shutdown bounds itself at
	//    runtime.DefaultShutdownTimeout (10s); already-stopped listeners
	//    are immediate.
	//  - close budget (5s, igniti's default): the registry teardown LIFO.
	return igniti.Run(ctx, units,
		igniti.WithLogger(logger),
		igniti.WithDrainFuncTimeout(config.ProcessShutdownBudget),
		igniti.WithShutdownTimeout(10*time.Second),
		igniti.WithDrain(drainFn),
		igniti.WithClosers(registryClosers...),
	)
}

// newLogger builds the process logger: zap production output wrapped by the
// slog-zap bridge, level from --log-level (empty = info). The zap config
// mirrors the former lynx contrib/zap provider byte for byte: production
// encoding with sampling explicitly disabled (no silent error-log drops at
// high throughput) and ISO8601 timestamps. An unrecognized level is a
// startup error. The returned sync function flushes the zap buffers.
func newLogger(level string) (*slog.Logger, func(), error) {
	var slogLevel slog.Level
	var zapLevel zapcore.Level
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "", "info":
		slogLevel, zapLevel = slog.LevelInfo, zapcore.InfoLevel
	case "debug":
		slogLevel, zapLevel = slog.LevelDebug, zapcore.DebugLevel
	case "warn", "warning":
		slogLevel, zapLevel = slog.LevelWarn, zapcore.WarnLevel
	case "error":
		slogLevel, zapLevel = slog.LevelError, zapcore.ErrorLevel
	default:
		return nil, nil, fmt.Errorf("unrecognized log level %q (expected debug, info, warn or error)", level)
	}
	zapConfig := zap.NewProductionConfig()
	zapConfig.Level = zap.NewAtomicLevelAt(zapLevel)
	// Explicitly disable the production-default sampling (first 100 entries
	// per level, then 1 in 100): high-throughput error logs must not be
	// silently dropped, and the config never exposed a sampler to tune.
	zapConfig.Sampling = nil
	zapConfig.EncoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder
	zapL, err := zapConfig.Build()
	if err != nil {
		return nil, nil, fmt.Errorf("build zap logger: %w", err)
	}
	// The level gate rides the slog handler (like the former lynx provider):
	// a handler-side Info default would drop debug records before they ever
	// reach a debug-enabled zap core.
	handler := slogzap.Option{Level: slogLevel, Logger: zapL}.NewZapHandler()
	return slog.New(handler), func() { _ = zapL.Sync() }, nil
}

// normalizeClusterOptions validates and normalizes cluster options from the
// config, mirroring cluster.ClusterOptions.Normalize() so the
// control-plane dependencies can be wired before the single NewCluster
// construction (the normalization result is passed back into NewCluster).
// The IncarnationID is left empty here: setupCluster allocates the monotonic
// node_epoch (KD-K27) before wiring the bus / lease manager, which need the
// final ID.
func normalizeClusterOptions(cfg *config.Config) (cluster.ClusterOptions, error) {
	if !cfg.Cluster.Enabled {
		return cluster.ClusterOptions{}, nil
	}
	nodeID := strings.TrimSpace(cfg.Cluster.NodeID)
	if nodeID == "" {
		return cluster.ClusterOptions{}, errors.New("cluster node_id is required when cluster is enabled")
	}
	backend := strings.TrimSpace(cfg.Cluster.Backend)
	if backend == "" {
		backend = "redis"
	}
	return cluster.ClusterOptions{
		Enabled: true,
		NodeID:  nodeID,
		Backend: backend,
	}, nil
}

// setupCluster creates and wires the cluster based on the provided config.
// For Redis-backed clusters it also configures the session directory, command bus,
// query store, node lease manager, projection repairer, and presence store.
func setupCluster(cfg *config.Config, node *runtime.Node, metrics *mlmetrics.Metrics) (*runtime.Cluster, error) {
	opts, err := normalizeClusterOptions(cfg)
	if err != nil {
		return nil, fmt.Errorf("invalid cluster config: %w", err)
	}

	if !opts.Enabled || opts.Backend != "redis" {
		cluster, err := runtime.NewCluster(opts, runtime.ClusterDependencies{})
		if err != nil {
			return nil, fmt.Errorf("invalid cluster config: %w", err)
		}
		return cluster, nil
	}

	// The control-plane periods and windows (S1M-11, design §3.3 检测): every
	// parsed key must reach the components — a key that parses but never
	// reaches its constructor would silently run on the built-in default
	// (the S1M-10 lesson). Validate already rejected unparsable values.
	leaseTTL := clusterDurationOr(cfg.Cluster.NodeLeaseTTL, runtime.DefaultNodeLeaseTTL)
	// S1M-14: the lease horizon feeds the takeover fast-fail's retry_after
	// arithmetic (design §3.3:285 — remaining vs TTL/2), so the configured
	// cluster.node_lease_ttl must reach the node, not only the lease manager.
	node.SetNodeLeaseTTL(leaseTTL)
	// cluster.takeover_timeout (S1M-14, design §3.3 resume): the takeover
	// command family's send budget. The bus already defaults the family to
	// 2s at construction; the configured value overrides.
	takeoverTimeout := clusterDurationOr(cfg.Cluster.TakeoverTimeout, redisbroker.DefaultTakeoverCommandTimeout)
	deps := runtime.ClusterDependencies{}
	deps.SessionDirectory = redisbroker.NewSessionDirectory(cfg.Broker.Redis)

	// Allocate this process's generation BEFORE wiring anything that carries
	// the incarnation (bus channels, lease manager): the node_epoch INCR is
	// the only production source of IncarnationID (KD-K27). If the INCR is
	// impossible, startup is refused — never fall back to a random ID.
	epochAllocator, ok := deps.SessionDirectory.(cluster.NodeEpochAllocator)
	if !ok {
		return nil, errors.New("cluster node_epoch: redis session directory cannot allocate node epochs")
	}
	epoch, err := epochAllocator.NextNodeEpoch(context.Background(), opts.NodeID)
	if err != nil {
		return nil, fmt.Errorf("allocate cluster node_epoch: %w", err)
	}
	opts.IncarnationID = cluster.FormatNodeEpoch(epoch)
	log.InfoContext(context.Background(), "allocated cluster node epoch",
		"node_id", opts.NodeID, "incarnation_id", opts.IncarnationID, "node_epoch", epoch)

	// The command-bus HMAC key comes only from node configuration; a
	// misconfigured or unreadable key must refuse startup rather than run an
	// unprotected bus.
	hmacKey, err := cfg.Cluster.ResolveHMACKey()
	if err != nil {
		return nil, fmt.Errorf("invalid cluster config: %w", err)
	}
	deps.CommandBus = redisbroker.NewClusterCommandBus(cfg.Broker.Redis, opts.NodeID, opts.IncarnationID, hmacKey)
	deps.QueryStore = redisbroker.NewClusterQueryStore(cfg.Broker.Redis, opts.NodeID, opts.IncarnationID)
	deps.NodeLeaseManager = runtime.NewClusterNodeLeaseManager(
		deps.SessionDirectory,
		runtime.ClusterNodeLeaseManagerConfig{
			NodeID:        opts.NodeID,
			IncarnationID: opts.IncarnationID,
			TTL:           leaseTTL,
		},
	)
	// One repairer drives projection republish, dead-projection reaping, the
	// node self-audit, and membership OnLeave with the three-phase dead-node
	// cleanup (PR-KA-B4 + S1M-11).
	deps.Repairer = runtime.NewClusterRepairer(node, deps.SessionDirectory, deps.QueryStore, runtime.ClusterRepairerConfig{
		Interval:           clusterDurationOr(cfg.Cluster.ReconcileInterval, runtime.DefaultReconcileInterval),
		MembershipInterval: clusterDurationOr(cfg.Cluster.MembershipInterval, runtime.DefaultMembershipInterval),
		NodeLeaseTTL:       leaseTTL,
		PresenceGrace:      clusterDurationOr(cfg.Cluster.PresenceGrace, runtime.DefaultPresenceGrace),
		LeaveRate:          clusterLeaveRateOr(cfg.Cluster.LeaveRate, runtime.DefaultLeaveRate),
	})
	deps.CommandBus.SetHandler(node.ClusterCommandHandler())
	if metricsAware, ok := deps.CommandBus.(interface{ SetMetrics(*mlmetrics.Metrics) }); ok {
		metricsAware.SetMetrics(metrics)
	}
	// S1M-14: inject cluster.takeover_timeout into the command bus (the
	// takeover + rollback re-activation family).
	if timeoutAware, ok := deps.CommandBus.(interface{ SetTakeoverCommandTimeout(time.Duration) }); ok {
		timeoutAware.SetTakeoverCommandTimeout(takeoverTimeout)
	}

	cluster, err := runtime.NewCluster(opts, deps)
	if err != nil {
		return nil, fmt.Errorf("wire cluster: %w", err)
	}
	return cluster, nil
}

// clusterDurationOr parses one cluster duration key, falling back to the
// runtime default when unset. Validate already rejected unparsable or
// non-positive values, so a parse failure here (config mutated between
// Validate and setup) keeps the safe default.
func clusterDurationOr(raw string, fallback time.Duration) time.Duration {
	if raw == "" {
		return fallback
	}
	if d, err := time.ParseDuration(raw); err == nil && d > 0 {
		return d
	}
	return fallback
}

// clusterLeaveRateOr resolves the leave rate, falling back to the runtime
// default when unset (0 — Validate allows only non-negative values).
func clusterLeaveRateOr(rate, fallback int) int {
	if rate <= 0 {
		return fallback
	}
	return rate
}

// clusterPositiveIntOr resolves an S1M-14 cluster int key (resume storm
// limits), falling back to the runtime default when unset — the same
// 0-applies-the-default semantics Validate documents for leave_rate.
func clusterPositiveIntOr(value, fallback int) int {
	if value <= 0 {
		return fallback
	}
	return value
}

// newBroker creates a Broker instance based on the broker type in config.
func newBroker(cfg *config.Config) (stream.Broker, error) {
	brokerType := cfg.Broker.Type
	if brokerType == "" {
		brokerType = "memory" // default
	}
	switch brokerType {
	case "redis":
		return redisbroker.New(cfg.Broker.Redis), nil
	case "memory":
		return stream.NewMemoryBroker(stream.MemoryBrokerOptions{}), nil
	default:
		return nil, fmt.Errorf("unknown broker type: %s", brokerType)
	}
}

// newRegistryResolver builds the service-registry discovery stack (v1.1 PR-A,
// design §4.7): an independent Redis client (connection-pool isolation from
// the data-plane broker, design §4.4 rule 4; standalone or Cluster according
// to registry.redis), the registry-redis backend on
// top of it, and the node-level registry.Resolver. It returns nils when
// registry is disabled. The redis parameters are the ones config.Validate
// resolved (unset fields already inherited from broker.redis); the durations
// are known to parse, so a parse failure here falls back to the go-redis
// default rather than erroring. Ownership follows the "whoever builds it
// closes it" convention: registryredis.New does not close a caller-provided
// client, so the caller must close the Resolver, the backend, and the client.
func newRegistryResolver(cfg *config.Config) (*registry.Resolver, *registryredis.Client, redis.UniversalClient, error) {
	if !cfg.Registry.Enabled {
		return nil, nil, nil, nil
	}
	if cfg.Registry.Backend != "redis" {
		// Defensive: config.Validate already rejects any other backend.
		return nil, nil, nil, fmt.Errorf("unsupported registry.backend: %q", cfg.Registry.Backend)
	}
	rcfg := cfg.Registry.Redis
	var (
		client       redis.UniversalClient
		dialTimeout  time.Duration
		readTimeout  time.Duration
		writeTimeout time.Duration
	)
	if d, err := time.ParseDuration(rcfg.DialTimeout); err == nil {
		dialTimeout = d
	}
	if d, err := time.ParseDuration(rcfg.ReadTimeout); err == nil {
		readTimeout = d
	}
	if d, err := time.ParseDuration(rcfg.WriteTimeout); err == nil {
		writeTimeout = d
	}
	if rcfg.ClusterMode() {
		client = redis.NewClusterClient(&redis.ClusterOptions{
			Addrs:        rcfg.EffectiveAddrs(),
			Password:     rcfg.Password,
			PoolSize:     rcfg.PoolSize,
			MinIdleConns: rcfg.MinIdleConns,
			DialTimeout:  dialTimeout,
			ReadTimeout:  readTimeout,
			WriteTimeout: writeTimeout,
		})
	} else {
		client = redis.NewClient(&redis.Options{
			Addr:         rcfg.Addr,
			Password:     rcfg.Password,
			DB:           rcfg.DB,
			PoolSize:     rcfg.PoolSize,
			MinIdleConns: rcfg.MinIdleConns,
			DialTimeout:  dialTimeout,
			ReadTimeout:  readTimeout,
			WriteTimeout: writeTimeout,
		})
	}
	disc := registryredis.New(client, registryredis.WithKeyPrefix(rcfg.KeyPrefix))
	// igniti NewResolver reports construction errors (nil discovery, illegal
	// options); on failure the layers built here are torn down before the
	// caller ever sees the error.
	resolver, err := registry.NewResolver(disc)
	if err != nil {
		_ = disc.Close()
		_ = client.Close()
		return nil, nil, nil, fmt.Errorf("build registry resolver: %w", err)
	}
	return resolver, disc, client, nil
}

// setupProxy configures and registers backend proxy routes on node from the
// given config. The registry resolver (nil when the registry is disabled) is
// passed through for service-type proxies; SetupProxy rejects a service-type
// config without one.
func setupProxy(cfg *config.Config, node *runtime.Node, resolver *registry.Resolver) error {
	if len(cfg.Proxy) == 0 {
		return nil
	}
	proxyConfigs := make([]*proxyproxy.ProxyConfig, 0, len(cfg.Proxy))
	for _, p := range cfg.Proxy {
		pc, err := p.ToProxyConfig()
		if err != nil {
			return fmt.Errorf("invalid proxy config %s: %w", p.Name, err)
		}
		proxyConfigs = append(proxyConfigs, pc)
	}
	if err := node.SetupProxy(proxyConfigs, resolver); err != nil {
		return fmt.Errorf("failed to setup proxies: %w", err)
	}
	return nil
}

// buildWebSocketOptions translates the WebSocket transport config into
// ws.Options.
func buildWebSocketOptions(cfg *config.Config, logger *slog.Logger) ws.Options {
	wsOpts := ws.Options{
		Addr:        cfg.Transport.WebSocket.Addr,
		WsPath:      cfg.Transport.WebSocket.Path,
		TLSCertFile: cfg.Transport.WebSocket.TLS.CertFile,
		TLSKeyFile:  cfg.Transport.WebSocket.TLS.KeyFile,
		Compression: cfg.Transport.WebSocket.Compression,
	}
	if cfg.Transport.WebSocket.WriteTimeout == "" {
		// Unconfigured: keep the default 10s write timeout so slow consumers
		// cannot block broadcasts indefinitely.
		wsOpts.WriteTimeout = ws.DefaultWSWriteTimeout
	} else if d, err := time.ParseDuration(cfg.Transport.WebSocket.WriteTimeout); err == nil {
		// Explicitly configured (including "0" to disable the timeout).
		wsOpts.WriteTimeout = d
	}
	if cfg.Transport.WebSocket.ReadTimeout != "" {
		// Explicitly configured read deadline; otherwise the handler falls
		// back to its heartbeat-based default. Invalid durations are already
		// rejected by config.Validate, so parse errors are ignored here.
		if d, err := time.ParseDuration(cfg.Transport.WebSocket.ReadTimeout); err == nil {
			wsOpts.ReadTimeout = d
		}
	}
	if cfg.Transport.WebSocket.AllowAllOrigins || cfg.Transport.WebSocket.CheckOrigin { //nolint:staticcheck // backward compat
		logger.Info("setting websocket CheckOrigin to allow all origins")
		wsOpts.CheckOrigin = func(r *http.Request) bool { return true }
	} else if len(cfg.Transport.WebSocket.AllowedOrigins) > 0 {
		allowed := make(map[string]bool, len(cfg.Transport.WebSocket.AllowedOrigins))
		for _, o := range cfg.Transport.WebSocket.AllowedOrigins {
			allowed[o] = true
		}
		wsOpts.CheckOrigin = func(r *http.Request) bool {
			return allowed[r.Header.Get("Origin")]
		}
	}
	return wsOpts
}

// newWebSocketServer builds the WebSocket server component from config.
func newWebSocketServer(cfg *config.Config, node *runtime.Node, logger *slog.Logger) *ws.Server {
	return ws.NewServer(buildWebSocketOptions(cfg, logger), node)
}

// newQUICServer builds the optional QUIC client listener. A nil server is
// returned (without error) when transport.quic.addr is empty.
func newQUICServer(cfg *config.Config, node *runtime.Node) (*quic.Server, error) {
	if cfg.Transport.QUIC.Addr == "" {
		return nil, nil
	}
	opts := quic.Options{
		Addr:        cfg.Transport.QUIC.Addr,
		TLSCertFile: cfg.Transport.QUIC.TLS.CertFile,
		TLSKeyFile:  cfg.Transport.QUIC.TLS.KeyFile,
		Insecure:    cfg.Transport.QUIC.Insecure,
	}
	if cfg.Transport.QUIC.WriteTimeout == "" {
		opts.WriteTimeout = quic.DefaultWriteTimeout
	} else if d, err := time.ParseDuration(cfg.Transport.QUIC.WriteTimeout); err == nil {
		opts.WriteTimeout = d
	}
	if cfg.Transport.QUIC.ReadTimeout != "" {
		if d, err := time.ParseDuration(cfg.Transport.QUIC.ReadTimeout); err == nil {
			opts.ReadTimeout = d
		}
	}
	hb := node.GetHeartbeatConfig()
	if hb.IdleTimeout > 0 {
		// Keep the QUIC idle timeout above the application heartbeat so the
		// protocol-level idle check (3511) fires first.
		opts.MaxIdleTimeout = 2 * hb.IdleTimeout
		if opts.MaxIdleTimeout < quic.DefaultMaxIdleTimeout {
			opts.MaxIdleTimeout = quic.DefaultMaxIdleTimeout
		}
	}
	if hb.PingInterval > 0 {
		opts.KeepAlivePeriod = hb.PingInterval
	}
	return quic.NewServer(opts, node)
}

// newKCPServer builds the optional KCP client listener. A nil server is
// returned (without error) when transport.kcp.addr is empty.
func newKCPServer(cfg *config.Config, node *runtime.Node) (*kcp.Server, error) {
	if cfg.Transport.KCP.Addr == "" {
		return nil, nil
	}
	opts := kcp.Options{
		Addr:         cfg.Transport.KCP.Addr,
		TLSCertFile:  cfg.Transport.KCP.TLS.CertFile,
		TLSKeyFile:   cfg.Transport.KCP.TLS.KeyFile,
		Insecure:     cfg.Transport.KCP.Insecure,
		DataShards:   cfg.Transport.KCP.DataShards,
		ParityShards: cfg.Transport.KCP.ParityShards,
	}
	if cfg.Transport.KCP.WriteTimeout == "" {
		opts.WriteTimeout = kcp.DefaultWriteTimeout
	} else if d, err := time.ParseDuration(cfg.Transport.KCP.WriteTimeout); err == nil {
		opts.WriteTimeout = d
	}
	if cfg.Transport.KCP.ReadTimeout != "" {
		if d, err := time.ParseDuration(cfg.Transport.KCP.ReadTimeout); err == nil {
			opts.ReadTimeout = d
		}
	}
	return kcp.NewServer(opts, node)
}

// newAdminServer builds the HTTP admin server unit (health + metrics, plus
// the registry directory API when registry discovery is enabled). The
// listener binds at assembly time, so a port conflict fails startup
// synchronously like the pre-bound client listeners do. When
// server.http.auth_token is set, every endpoint except /health requires a
// matching Bearer token. A non-loopback bind without a token is a
// config.Validate error (G5 fail-closed startup gate), so no
// unauthenticated non-loopback bind can reach runtime — the registry
// mutation endpoints lean on that same guard.
func newAdminServer(cfg *config.Config, node *runtime.Node, reg *prometheus.Registry, registryDisc *registryredis.Client) (*ignitihttp.Unit, error) {
	adminAddr := cfg.Server.Http.Addr
	if adminAddr == "" {
		adminAddr = "127.0.0.1:8080"
	}
	var handler http.Handler
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/health", node.HealthHandler())
	if registryDisc != nil {
		// The registry-redis client is both the write side (Registry) and
		// the read side (Discovery) of the same directory the Resolver
		// consumes.
		mux.Handle("/registry/", registryhttp.New(registryDisc, registryDisc))
	}
	handler = mux
	if token := cfg.Server.Http.AuthToken; token != "" {
		handler = bearerAuthHandler(token, handler)
	}
	ln, err := net.Listen("tcp", adminAddr)
	if err != nil {
		return nil, fmt.Errorf("listen admin http %s: %w", adminAddr, err)
	}
	// ReadHeaderTimeout mitigates slowloris-style header attacks on the
	// admin listener (the same guard the WebSocket listener carries).
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}
	// The returned unit serves the pre-bound listener; its Shutdown
	// (graceful, budget-bounded) runs in the lifecycle shutdown phase —
	// after the drain function has kept it up for observability.
	return ignitihttp.New(srv, ln), nil
}

// warnPlaceholderCredentials logs a startup warning when a shipped
// repository-public placeholder credential is still configured (P0-5). The
// stock docker image boots with placeholders by design (an empty or missing
// credential would fail Validate's fail-closed gates), so the deployment
// must override them before the listeners are reachable; the warning makes
// a forgotten override visible instead of silently shipping a superadmin
// credential that is public in the repository.
func warnPlaceholderCredentials(cfg *config.Config) {
	for i, token := range cfg.Server.API.AuthTokens {
		if strings.HasPrefix(token, "change-me") {
			log.WarnContext(context.Background(),
				"server.api.auth_tokens contains the repository placeholder token: anyone who can reach the Server API listener acts as superadmin — override it (MESSAGELOOP_SERVER_API_AUTH_TOKENS) before exposing the port",
				"auth_tokens_index", i)
		}
	}
	if strings.HasPrefix(cfg.Server.Http.AuthToken, "change-me") {
		log.WarnContext(context.Background(),
			"server.http.auth_token is the repository placeholder: anyone who can reach the admin HTTP listener can read metrics and mutate the registry — override it (MESSAGELOOP_SERVER_HTTP_AUTH_TOKEN)")
	}
}

// warnCellRoutingConfig logs the S1M-19 startup warning for a cell table
// that does not contain this process's own cell id (design §3.6:399): the
// one-namespace-one-cell invariant is only enforceable against THIS
// process's config — whether the other cells' tables agree cannot be
// verified across processes — so a missing own entry is a warning, not a
// startup refusal. Without the own entry, no connect routing decision can
// ever match this cell as an owner and no resume can be redirected TO this
// cell. A table-less deployment (the rollback form) warns nothing.
func warnCellRoutingConfig(cfg *config.Config) {
	if len(cfg.Cluster.Cells) == 0 {
		return
	}
	cellID := cfg.Cluster.ResolveCellID()
	for _, entry := range cfg.Cluster.Cells {
		if entry.CellID == cellID {
			return
		}
	}
	ids := make([]string, 0, len(cfg.Cluster.Cells))
	for _, entry := range cfg.Cluster.Cells {
		ids = append(ids, entry.CellID)
	}
	log.WarnContext(context.Background(),
		"cluster.cells does not contain this cell's id: no routing decision can name this cell an owner — namespaces it serves match no entry and foreign-cell resumes are never redirected here (design §3.6:399 startup warning; cross-process consistency is unverifiable)",
		"cell_id", cellID, "configured_cells", strings.Join(ids, ","))
}

// bearerAuthHandler rejects requests without the exact Bearer token with
// 401. The comparison is constant-time.
//
// Exactly /health is exempt: platform health probes and the image
// HEALTHCHECK carry no credential, and the baked-in probe made every stock
// container permanently unhealthy (P0-5). The endpoint reveals only the
// broker/redis readiness booleans; /metrics and the /registry/ endpoints
// stay behind the gate.
func bearerAuthHandler(token string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			next.ServeHTTP(w, r)
			return
		}
		const prefix = "Bearer "
		header := r.Header.Get("Authorization")
		if !strings.HasPrefix(header, prefix) || subtle.ConstantTimeCompare([]byte(header[len(prefix):]), []byte(token)) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="messageloop-admin"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}
