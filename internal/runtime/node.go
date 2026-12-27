package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/deeplooplabs/igniti/contrib/registry"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/proto"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/log"
	"github.com/deeplooplabs/messageloop/internal/occupancy"
	"github.com/deeplooplabs/messageloop/internal/proxy"
	"github.com/deeplooplabs/messageloop/internal/session"
	"github.com/deeplooplabs/messageloop/internal/stream"
	wire "github.com/deeplooplabs/messageloop/internal/wire"
	"github.com/deeplooplabs/messageloop/pkg/topics"
	"github.com/deeplooplabs/messageloop/protocol"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

type Node struct {
	hub              *Hub
	broker           Broker
	presence         PresenceStore
	cluster          *Cluster
	subLocks         [numSubLocks]sync.Mutex
	proxy            *proxy.Router
	heartbeatManager *HeartbeatManager
	// draining is the S1M-15 readiness bit (design §3.3 排空 step 1): set by
	// BeginDrain before the listeners close, read by HealthHandler (503
	// "draining") so load balancers stop routing to this node while the
	// drain sequence runs. No other health semantics change.
	draining   atomic.Bool
	rpcTimeout time.Duration
	limits     config.Limits
	metrics    *Metrics
	surveys    map[string]*Survey
	surveyMu   sync.RWMutex
	// batcher merges high-occupancy channels' publications into one frame
	// per flush window (server.broadcast). nil = disabled: the broker
	// handler calls the hub fan-out directly, byte-identical to the
	// pre-batching path.
	batcher *publicationBatcher
	// presenceBatcher merges a channel's join/leave events into one
	// presence_batch frame per flush window (server.presence_batching,
	// S1M-22, design §3.4:354). nil = disabled (the default): every presence
	// event fans out one frame per event per subscriber, byte-identical to
	// the pre-S1M-22 path.
	presenceBatcher *presenceBatcher
	// authorizer is the single authorization evaluator; it is never nil
	// (PR-KA-A4). It replaced the ACL engine and the channel policy engine.
	authorizer *Authorizer
	// apiCaps carries the configured Server API capability bits: nil
	// server.api.capabilities → DefaultCapabilityCeiling; an explicit
	// empty list → zero.
	apiCaps     Capability
	requireAuth bool
	// serverNamespace is the static server.namespace fallback for sessions
	// whose auth proxy returns none (config.Server.Namespace).
	serverNamespace string
	// resumeWindow is the detached retention window (cluster.resume_window,
	// S1M-10): a SessionDetached session is deregistered after this long.
	// NewNode defaults it to DefaultResumeWindow; cmd wiring overrides it via
	// SetResumeWindow. 0 disables the detached expiry timer.
	resumeWindow time.Duration
	// offsetFlushInterval is the periodic offsets-HASH flush period
	// (cluster.offset_flush_interval, S1M-13): the flush loop persists
	// sessions whose Max Written offsets changed once per interval. NewNode
	// defaults it to DefaultOffsetFlushInterval; cmd wiring overrides it via
	// SetOffsetFlushInterval. 0 disables ONLY the periodic flush (the detach
	// write stays).
	offsetFlushInterval time.Duration
	// offsetFlushTable is the last-flushed value table of the periodic
	// offsets flush (S1M-13): session → channel → last persisted offset.
	// Created lazily with the loop.
	offsetFlushMu     sync.Mutex
	offsetFlushCancel context.CancelFunc
	offsetFlushWG     sync.WaitGroup
	offsetFlushTable  *flushedOffsets
	// recentClaims tracks session IDs whose lease ownership this node
	// incarnation recently won (S1M-11): the self-audit's orphan branch skips
	// them, so a mid-import session is never mistaken for an orphan.
	recentClaims *recentClaims
	healthCheck  func(context.Context) error
	// occupancy tracking (B2/S1M-03): the per-(channel, session) applied-gen
	// dedup table moved onto the subject Session (Session.AdvanceOccupancyGen,
	// cleaned by UntrackChannel/Close). occGens is the remaining node-level
	// state: the in-process per-channel gen fallback for presence adapters
	// without a gen source, guarded by its own small mutex.
	occGenMu sync.Mutex
	occGens  map[string]uint64 // ch -> fallback gen counter

	// gapSlots bounds concurrent gap-notice fan-outs. The notices run off the
	// broker's catch-up goroutine, so a burst of gapped channels must not put
	// unbounded concurrent writers on the network. Lazily initialised in
	// onGap so a zero-value Node stays usable (tests build them directly).
	gapSlots     chan struct{}
	gapSlotsOnce sync.Once

	// --- S1M-14 admission control (design §3.3 准入控制) ---
	// connectLimiter is the per-node token bucket for new connections
	// (server.limits.max_connects_per_second); nil = unlimited.
	connectLimiter *rate.Limiter
	// maxPendingConns caps connections past their transport handshake that
	// have not received Connected yet (max_pending_connections); 0 =
	// unlimited. maxTotalConns is the same shape for live connections
	// (max_connections). Both guarded by admissionMu with the counters.
	admissionMu     sync.Mutex
	maxPendingConns int
	maxTotalConns   int
	pendingConns    int
	totalConns      int

	// --- S1M-14 resume storm control (design §3.3 resume) ---
	// resumeSlots bounds the node-level concurrent resumes covering the
	// whole lease-read → subscription-recovery window
	// (cluster.max_concurrent_resumes); nil = unlimited. Set by NewNode to
	// DefaultMaxConcurrentResumes; cmd wiring overrides it via
	// SetMaxConcurrentResumes.
	resumeSlots chan struct{}
	// resumeReplayLimiter is the node-level shared rate budget of all
	// history replays (cluster.resume_replay_rate, the rate.Limiter family
	// of the session publishLimiter); nil = unlimited. Set by NewNode to
	// DefaultResumeReplayRate; cmd wiring overrides it via
	// SetResumeReplayRate.
	resumeReplayLimiter *rate.Limiter
	// nodeLeaseTTL is the lease horizon the takeover fast-fail's
	// retry_after computation divides by (TTL/2, design §3.3:285). NewNode
	// defaults it to DefaultNodeLeaseTTL; cmd wiring overrides it via
	// SetNodeLeaseTTL.
	nodeLeaseTTL time.Duration

	// --- S1M-18 projection batch flush (design §3.4:353) ---
	// projectionFlushInterval is the dirty-set flush period
	// (cluster.projection_flush_interval). NewNode defaults it to
	// DefaultProjectionFlushInterval; cmd wiring overrides it via
	// SetProjectionFlushInterval. 0 disables the batch flush entirely and
	// routes every adjustment through the per-call direct path (the test /
	// direct-mode escape hatch).
	projectionFlushInterval time.Duration
	// projectionDirty accumulates the per-channel net subscription deltas
	// between flush ticks (projectionMu guards the map alone; see
	// markProjectionDirty for the lock-order note).
	projectionMu    sync.Mutex
	projectionDirty map[string]int64
	// projectionFlushMu guards the flush loop's start/stop handles (the
	// offsetFlushMu shape).
	projectionFlushMu     sync.Mutex
	projectionFlushCancel context.CancelFunc
	projectionFlushWG     sync.WaitGroup
}

const (
	numSubLocks = 16384
	// clusterStepTimeout bounds each cluster-side step (session/channel
	// state sync) inside the subscription saga. Short by design: the state
	// sync is an optimization for cross-node resume/query, and a slow
	// cluster must not block client unsubscribe for 10s per channel.
	clusterStepTimeout = 2 * time.Second
)

// surveySendTimeout bounds each local survey request send; a subscriber
// whose transport blocks writes is recorded as a failed response instead of
// hanging the whole survey. Variable for testability.
var surveySendTimeout = 10 * time.Second

// maxActiveSurveys caps the survey registry size as a defense against
// unbounded growth (e.g. many slow surveys). Under normal operation the
// per-send and per-wait timeouts keep the registry small. Variable for
// testability.
var maxActiveSurveys = 1000

func NewNode(cfg *config.Server) *Node {
	var limits config.Limits
	if cfg != nil {
		limits = cfg.Limits
	}

	node := &Node{
		hub:                     session.NewHub(0, limits.MaxConnectionsPerUser),
		rpcTimeout:              proxy.DefaultRPCTimeout,
		limits:                  limits,
		surveys:                 make(map[string]*Survey),
		presence:                NewMemoryPresenceStore(),
		requireAuth:             cfg != nil && cfg.RequireAuth,
		resumeWindow:            DefaultResumeWindow,
		offsetFlushInterval:     DefaultOffsetFlushInterval,
		offsetFlushTable:        newFlushedOffsets(),
		recentClaims:            newRecentClaims(),
		projectionFlushInterval: DefaultProjectionFlushInterval,
		projectionDirty:         make(map[string]int64),
	}

	// S1M-14 admission control (design §3.3 准入控制): the connect token
	// bucket, the pending ceiling and the live-connection ceiling. The
	// pointer config keys distinguish "omitted" (active default) from an
	// explicit 0 (= unlimited); MaxConnections keeps its 0 = unlimited
	// form. Admission always runs (session.NewClient consults it through
	// the Runtime face), so a stock deployment already sheds storms.
	node.maxPendingConns = limits.EffectiveMaxPendingConnections()
	node.maxTotalConns = limits.MaxConnections
	if cps := limits.EffectiveMaxConnectsPerSecond(); cps > 0 {
		node.connectLimiter = rate.NewLimiter(rate.Limit(cps), cps)
	}

	// S1M-14 resume storm control (design §3.3 resume): defaults live here
	// so a node is protected even without cmd wiring; the cluster.* keys
	// override via the Set* methods below.
	node.resumeSlots = make(chan struct{}, DefaultMaxConcurrentResumes)
	node.resumeReplayLimiter = rate.NewLimiter(rate.Limit(DefaultResumeReplayRate), DefaultResumeReplayRate)
	node.nodeLeaseTTL = DefaultNodeLeaseTTL

	if cfg != nil {
		node.serverNamespace = cfg.Namespace
	}

	if cfg != nil && cfg.RPCTimeout != "" {
		rpcTimeout, err := time.ParseDuration(cfg.RPCTimeout)
		if err != nil {
			rpcTimeout = proxy.DefaultRPCTimeout
		}
		node.rpcTimeout = rpcTimeout
	}

	// Idle timeout detection is always on: an unconfigured heartbeat falls
	// back to DefaultHeartbeatIdleTimeout (300s) so idle connections cannot
	// linger forever when the operator forgets to configure it. Server pings
	// stay off unless ping_interval is configured (default "0s").
	idleTimeout := DefaultHeartbeatIdleTimeout
	pingInterval := time.Duration(0)
	pingTimeout := time.Duration(0)
	if cfg != nil {
		if cfg.Heartbeat.IdleTimeout != "" {
			parsed, err := time.ParseDuration(cfg.Heartbeat.IdleTimeout)
			if err != nil {
				parsed = DefaultHeartbeatIdleTimeout
			}
			idleTimeout = parsed
		}
		if cfg.Heartbeat.PingInterval != "" {
			if parsed, err := time.ParseDuration(cfg.Heartbeat.PingInterval); err == nil {
				pingInterval = parsed
			}
		}
		if cfg.Heartbeat.PingTimeout != "" {
			if parsed, err := time.ParseDuration(cfg.Heartbeat.PingTimeout); err == nil {
				pingTimeout = parsed
			}
		}
	}
	// An empty ping_timeout falls back to ping_interval so that enabling
	// server pings works without spelling out the timeout (config.Validate
	// documents this; NewNode fills the default).
	if pingInterval > 0 && pingTimeout <= 0 {
		pingTimeout = pingInterval
	}
	node.heartbeatManager = NewHeartbeatManager(HeartbeatConfig{
		IdleTimeout:  idleTimeout,
		PingInterval: pingInterval,
		PingTimeout:  pingTimeout,
	})

	node.broker = NewMemoryBroker(MemoryBrokerOptions{})

	// Broadcast batching (server.broadcast). Default ON since S1M-18 (design
	// §3.4:351): a nil block — or a block without an explicit
	// `enabled: false` — constructs the batcher with the documented default
	// settings, so the M4 delivery-p99 gate holds for stock deployments.
	// An explicit `enabled: false` keeps the batcher nil: the broker handler
	// stays the direct hub call. Resolve failures cannot normally happen
	// (config.Validate rejects invalid values before startup), but NewNode
	// must not fail the server over one — warn and stay disabled, matching
	// the authorizer fallback discipline.
	broadcastCfg := &config.BatchingConfig{}
	if cfg != nil && cfg.Broadcast != nil {
		broadcastCfg = cfg.Broadcast
	}
	if broadcastCfg.Enabled == nil || *broadcastCfg.Enabled {
		if settings, err := broadcastCfg.Resolve(); err != nil {
			log.WarnContext(context.Background(), "broadcast batching disabled: invalid configuration", "error", err)
		} else {
			node.batcher = newPublicationBatcher(node, settings)
		}
	}

	// Presence batching (server.presence_batching, S1M-22, design §3.4:354).
	// Default OFF — the mirror image of server.broadcast: a nil block keeps
	// the batcher nil and every presence event fans out one frame per event
	// per subscriber, exactly the pre-S1M-22 path. A non-nil block
	// constructs the batcher (the block's presence is the switch — there is
	// no nested enabled key; a channel policy presence_batching effect
	// overrides per pattern). Resolve failures cannot normally happen
	// (config.Validate rejects invalid values before startup), but NewNode
	// must not fail the server over one — warn and stay disabled, matching
	// the broadcast fallback discipline.
	if cfg != nil && cfg.PresenceBatching != nil {
		if settings, err := cfg.PresenceBatching.Resolve(); err != nil {
			log.WarnContext(context.Background(), "presence batching disabled: invalid configuration", "error", err)
		} else {
			node.presenceBatcher = newPresenceBatcher(node, settings)
		}
	}

	// The single authorization table. An empty server.authorizer (or a nil
	// cfg) compiles to the pre-policy defaults (history on, presence on,
	// survey off, subscribe/publish open), so an unconfigured server behaves
	// exactly as before. Invalid rule patterns are rejected by
	// config.Validate; an Authorizer build failure must not take the server
	// down, so fall back to the empty table.
	var authzCfg config.AuthorizerConfig
	if cfg != nil {
		authzCfg = cfg.Authorizer
	}
	authorizer, err := NewAuthorizer(authzCfg)
	if err != nil {
		log.WarnContext(context.Background(), "authorizer build failed, falling back to defaults", "error", err)
		authorizer, err = NewAuthorizer(config.AuthorizerConfig{})
		if err != nil {
			// The empty table compiles the built-in defaults and cannot
			// fail in a consistent build; if it does, fail startup here
			// instead of nil-panicking on the first Decide call.
			panic(fmt.Errorf("build default authorizer: %w", err))
		}
	}
	node.authorizer = authorizer

	// Server API capability bits: omitted capabilities → every closed bit
	// except pattern.global; an explicit empty list → zero bits (locked
	// Server API data plane). Unknown names are rejected by config.Validate
	// and skipped here.
	node.apiCaps = DefaultCapabilityCeiling
	if cfg != nil && cfg.API.Capabilities != nil {
		node.apiCaps = ParseCapabilityNames(cfg.API.Capabilities)
	}

	return node
}

// Run starts the broker in the background, bound to ctx.
// Waits until the broker's handler is registered before returning.
func (n *Node) Run(ctx context.Context) error {
	if n.cluster != nil {
		// Review 2026-09-14 #8: the node lease renewer is assembled in cmd
		// wiring without a metrics handle; inject it here by optional
		// interface (the same SetMetrics pattern the command bus uses), so
		// renewal failures are counted from the first control-plane beat on.
		if leaseManager, ok := n.cluster.deps.NodeLeaseManager.(interface{ SetMetrics(*Metrics) }); ok {
			leaseManager.SetMetrics(n.metrics)
		}
		if err := n.cluster.Start(ctx); err != nil {
			return fmt.Errorf("start cluster: %w", err)
		}
	}

	// The presence store's read-repair point (Redis only) feeds the occupancy
	// emit path: every member a read prunes synthesizes a leave with a fresh
	// generation (B2 §5.3). Since S1M-12 the trigger is a doubly-confirmed
	// dead owner (membership view + conclusive node-lease GET), not a TTL
	// evaporation.
	if reporter, ok := n.presence.(SyntheticLeaveReporter); ok {
		reporter.SetSyntheticLeaveHook(func(ctx context.Context, ch, clientID string) {
			n.onSyntheticLeave(ctx, ch, clientID)
		})
	}
	// S1M-12: wire the read-repair gate into the TTL-less presence store —
	// the repairer's membership view answers OwnerAlive, and the directory's
	// node-lease point read confirms before anything is pruned. Without a
	// cluster (or a no-op repairer) the gate stays unset: owner fields are
	// empty and filtering degenerates to no filtering.
	if setter, ok := n.presence.(occupancy.OwnerLivenessSetter); ok {
		setter.SetOwnerLiveness(n.ownerLivenessGate())
	}

	// S1M-13: the periodic offsets-HASH flush rides the node lifecycle —
	// started only when the cluster is enabled with a positive interval and
	// a directory implementing the write face (see startOffsetFlushLoop).
	n.startOffsetFlushLoop(ctx)

	// S1M-18: the shared channel projection batch flush rides the same
	// lifecycle — cluster enabled + positive interval (see
	// startProjectionFlushLoop).
	n.startProjectionFlushLoop(ctx)

	// Broker failures are funneled through an error channel instead of a
	// panic: a broker that fails to start (e.g. Redis unreachable) must
	// surface as a Run error so the caller (lynx) can react, rather than
	// crashing the process after Run has returned (P1-A6).
	startErr := make(chan error, 1)
	go func() {
		if err := n.broker.SetOccupancyHandler(n.onOccupancy); err != nil {
			log.ErrorContext(ctx, "failed to register occupancy handler", err)
			startErr <- err
			return
		}
		// C6: catch-up gap notifications fan out to local subscribers via the
		// same second-pipe pattern as occupancy (the broker knows no sessions).
		n.broker.SetGapHandler(n.onGap)
		deliver := func(ch string, pub *Publication) error {
			return n.hub.BroadcastPublication(ch, pub)
		}
		if n.batcher != nil {
			deliver = n.batcher.Deliver
		}
		if err := n.broker.Start(ctx, deliver); err != nil {
			log.ErrorContext(ctx, "broker stopped with error", err)
			startErr <- err
		}
	}()
	type readyBroker interface{ Ready() <-chan struct{} }
	if r, ok := n.broker.(readyBroker); ok {
		select {
		case <-r.Ready():
		case err := <-startErr:
			return err
		case <-ctx.Done():
		}
	}
	return nil
}

// Shutdown gracefully drains all client connections and cleans up resources.
func (n *Node) Shutdown() {
	ctx, cancel := context.WithTimeout(context.Background(), DefaultShutdownTimeout)
	defer cancel()

	// Flush and stop the batching layer before draining clients, so buffered
	// publications reach their subscribers instead of racing the disconnect.
	if n.batcher != nil {
		if abandoned := n.batcher.Close(); abandoned > 0 {
			log.WarnContext(ctx, "shutdown: abandoned buffered broadcasts with an in-flight fan-out",
				"channels", abandoned)
		}
	}
	// Same discipline for the presence batching layer (S1M-22): the final
	// flush rides the still-open connections ahead of DrainAll, and a flush
	// that could not finish within the bounded wait is abandoned (its events
	// recover through the next event or a snapshot after reconnect).
	if n.presenceBatcher != nil {
		if abandoned := n.presenceBatcher.Close(); abandoned > 0 {
			log.WarnContext(ctx, "shutdown: abandoned buffered presence events with an in-flight fan-out",
				"channels", abandoned)
		}
	}

	// Signal the disconnect code to indicate server-initiated shutdown.
	// S1M-15 (design §3.3 排空): the drain path never uses 3503 — that code
	// stays reserved for the Server API's explicit disconnect; every
	// shutdown-driven close is 3516 (DisconnectServerDraining), optionally
	// preceded by the Redirect{DRAIN} the OnPreStop sequence already sent.
	done := make(chan struct{})
	go func() {
		n.hub.DrainAll(DisconnectServerDraining)
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		log.WarnContext(ctx, "shutdown: timed out draining client connections")
	}

	if n.cluster != nil {
		// S1M-13: stop the periodic offsets flush BEFORE the control plane
		// shuts down — the loop writes through the directory's Redis client,
		// which the cluster shutdown closes.
		n.stopOffsetFlushLoop()
		// S1M-18: same discipline for the projection flush — bounded stop,
		// then one bounded final drain of the dirty set (stop 排空).
		n.stopProjectionFlushLoop()
		// The control plane gets its own budget: reusing the drain ctx would
		// hand it an already-expired deadline exactly when the drain timed
		// out, turning an orderly shutdown into "cancel everything at once".
		// A skipped cluster shutdown leaves the node lease to expire by TTL,
		// so peers keep routing to a node that is gone.
		clusterCtx, clusterCancel := context.WithTimeout(context.Background(), DefaultShutdownTimeout)
		defer clusterCancel()
		if err := n.cluster.Shutdown(clusterCtx); err != nil {
			log.WarnContext(clusterCtx, "cluster shutdown error", "error", err)
		}
	}

	// Release the proxy backends (gRPC/HTTP conns) on shutdown (P1-14): the
	// design docs promise the Router.Close chain runs, but nothing called it,
	// so backend connections were torn down only by process exit.
	if n.proxy != nil {
		if err := n.proxy.Close(); err != nil {
			log.WarnContext(ctx, "proxy router close error", "error", err)
		}
	}
}

// SetCluster sets the cluster control-plane coordinator for this node.
func (n *Node) SetCluster(runtime *Cluster) {
	n.cluster = runtime
}

// --- S1M-15 drain protocol (design §3.3:304-313) ---

// drainSendWorkers bounds the concurrent per-session Redirect+close sends of
// DrainSessions, mirroring the bounded pool of Hub.DrainAll.
const drainSendWorkers = 64

// drainCloseGrace is the extra wait after drain_window before the fallback
// DrainAll fires (design §3.3 step 3: "等待 drain_window + 5 s 让连接关闭").
// Variable so tests can shorten it; the documented production default is the
// config package's ShutdownDrainCloseGrace (5s).
var drainCloseGrace = config.ShutdownDrainCloseGrace

// BeginDrain flips the readiness bit to 0 (S1M-15 drain step 1): HealthHandler
// answers 503 "draining" from this point so load balancers stop routing new
// traffic while the drain sequence runs. No other health semantics change.
func (n *Node) BeginDrain() {
	n.draining.Store(true)
}

// Draining reports whether the node entered the drain sequence.
func (n *Node) Draining() bool {
	return n.draining.Load()
}

// DrainSessions runs steps 2 and 3 of the fixed S1M-15 drain order for every
// current session:
//
//  2. send Redirect{DRAIN, retry_after_ms drawn uniformly in
//     [0, drain_window)} and close the session with 3516 (DisconnectServerDraining)
//     — the Redirect frame always goes out first; each session draws its own
//     value and the server does no stagger of its own (the reconnect jitter
//     is entirely the client's retry_after job, design §3.3:310).
//  3. wait drain_window plus the close grace so clients have time to
//     observe the guidance and leave, then run the bounded DrainAll fallback
//     with 3516 for anything still attached (DrainAll itself is unchanged,
//     S1M-04).
//
// This method does NOT flip readiness and does not touch the cluster: step 1
// (BeginDrain + listener close) and step 4 (the existing Shutdown flow) stay
// with the caller — cmd/server's OnPreStop sequences all four.
func (n *Node) DrainSessions(drainWindow time.Duration) {
	sessions := n.hub.Sessions()
	windowMs := drainWindow.Milliseconds()
	if windowMs < 0 {
		windowMs = 0
	}

	var redirected atomic.Int64
	var wg sync.WaitGroup
	sem := make(chan struct{}, drainSendWorkers)
	for _, c := range sessions {
		if c == nil {
			continue
		}
		sem <- struct{}{}
		wg.Add(1)
		go func(c *Session) {
			defer func() {
				<-sem
				wg.Done()
			}()
			// Per-session uniform draw in [0, drain_window): the millisecond
			// truncation matches the wire field's unit; 0 is a valid draw.
			var retryAfter time.Duration
			if windowMs > 0 {
				retryAfter = time.Duration(rand.Int64N(windowMs)) * time.Millisecond
			}
			err := wire.SendDrainRedirect(func(msg *clientpb.OutboundMessage) error {
				return c.Send(context.Background(), msg)
			}, "", retryAfter)
			if err == nil {
				redirected.Add(1)
			}
			_ = c.Close(DisconnectServerDraining)
		}(c)
	}
	wg.Wait()
	if n.metrics != nil && redirected.Load() > 0 {
		n.metrics.RedirectsSent.WithLabelValues("drain").Add(float64(redirected.Load()))
	}

	// Step 3: the drain window plus the close grace before the fallback.
	timer := time.NewTimer(drainWindow + drainCloseGrace)
	defer timer.Stop()
	<-timer.C
	n.hub.DrainAll(DisconnectServerDraining)
}

// SetHealthCheck registers a connectivity probe (e.g. a Redis ping) invoked
// by the health endpoint when cluster mode is enabled. Passing nil disables
// the probe.
func (n *Node) SetHealthCheck(fn func(context.Context) error) {
	n.healthCheck = fn
}

// Cluster returns the configured cluster control-plane coordinator.
func (n *Node) Cluster() *Cluster {
	return n.cluster
}

func (n *Node) SetBroker(broker Broker) {
	n.broker = broker
}

func (n *Node) Broker() Broker {
	return n.broker
}

func (n *Node) SetPresenceStore(ps PresenceStore) {
	n.presence = ps
}

// Presence returns all clients currently present in ch.
func (n *Node) Presence(ctx context.Context, ch string) (map[string]*PresenceInfo, error) {
	return n.presence.Get(ctx, ch)
}

// SetPresenceForSession records presence for one subscribed session.
// ClientID is the session ID in v1.0; SessionID carries the same value
// formally, and ConnectClientID is the Connect.client_id. NodeID/
// IncarnationID stamp the owning incarnation (S1M-12, design §3.2:140) so
// reads can filter this node's members once it dies; both are empty in
// standalone mode, where filtering degenerates to no filtering.
func (n *Node) SetPresenceForSession(ctx context.Context, ch string, c *Client) error {
	if c == nil {
		return nil
	}
	return n.presence.Add(ctx, ch, &PresenceInfo{
		ClientID:        c.SessionID(),
		SessionID:       c.SessionID(),
		ConnectClientID: c.ClientID(),
		UserID:          c.UserID(),
		ConnectedAt:     c.ConnectedAt().UnixMilli(),
		NodeID:          n.ClusterNodeID(),
		IncarnationID:   n.ClusterIncarnationID(),
	})
}

// ClearPresenceForSession removes presence for one subscribed session.
func (n *Node) ClearPresenceForSession(ctx context.Context, ch string, c *Client) error {
	if c == nil {
		return nil
	}
	return n.presence.Remove(ctx, ch, c.SessionID())
}

// ownerLivenessGate adapts the cluster control plane into the presence
// store's read-repair gate (S1M-12): the repairer's membership view answers
// OwnerAlive (lag-tolerant, never prunes on its own), and the directory's
// node-lease point read backs ConfirmOwnerAlive — the same conclusive-GET
// shape as the membership confirmDeparture re-check. Nil without a concrete
// repairer (standalone, noop): reads never filter. The user-index expansion
// reuses the same gate for its per-entry owner re-check.
func (n *Node) ownerLivenessGate() occupancy.OwnerLiveness {
	if n.cluster == nil {
		return nil
	}
	repairer, ok := n.cluster.deps.Repairer.(*clusterRepairer)
	if !ok {
		return nil
	}
	return repairer
}

func (n *Node) subLock(ch string) *sync.Mutex {
	return &n.subLocks[index(ch, numSubLocks)]
}

func (n *Node) Hub() *Hub {
	return n.hub
}

// SetMetrics sets the Prometheus metrics collector for the node.
func (n *Node) SetMetrics(m *Metrics) {
	n.metrics = m
}

// ChannelPolicy returns the effective channel policy for ch, resolved by the
// Authorizer's Effects (server.authorizer table overlay, PR-KA-A4 §5.5).
func (n *Node) ChannelPolicy(ch string) ChannelPolicy {
	return n.authorizer.Effects(ch)
}

// userPrincipal builds the principal for an authenticated client user.
func (n *Node) userPrincipal(userID string) Principal {
	return Principal{Kind: PrincipalUser, UserID: userID}
}

// superadminPrincipal builds the principal for the server-side admin API
// (UserID "admin", matching allow lists like today's superadminPrincipal).
func (n *Node) apiPrincipal() Principal {
	return Principal{Kind: PrincipalServer, UserID: superadminPrincipal, Caps: n.apiCaps}
}

// APIPrincipal returns the node's built-in superadmin principal (UserID
// "admin", capability bits from server.api.capabilities). Production call
// sites carry the per-request identity from the auth context since S4 of the
// API key design (§2.4); this remains the constructor for tests that need the
// static superadmin identity (e.g. cluster Redis integration tests driving
// admin handlers from the external test package).
func (n *Node) APIPrincipal() Principal {
	return n.apiPrincipal()
}

// APIDecide evaluates one action for the caller-supplied principal p (used
// by the gRPC admin API: Recover / Presence / Survey gates). Design §2.4:
// the principal travels with the call instead of being built here, so the
// decision follows whatever identity the caller carries.
func (n *Node) APIDecide(p Principal, action Action, channel string) Decision {
	return n.authorizer.Decide(p, action, channel)
}

// APISessionNamespace resolves the namespace of the session identified by
// sessionID for the admin API (design §2.4). The local hub is consulted
// first; on a miss with the cluster enabled, the cluster session directory
// is queried. The boolean reports whether the session was found *with a
// resolved namespace*: a session whose namespace is still empty (never
// resolved) reports ("", false), so scoped identities cannot observe it
// (fail-closed). Callers holding the ["*"] identity may treat the boolean as
// pure existence. Directory lookup errors are surfaced as not-found: the
// result only feeds visibility decisions, never writes.
func (n *Node) APISessionNamespace(ctx context.Context, sessionID string) (string, bool) {
	if sessionID == "" {
		return "", false
	}
	if client := n.hub.LookupSession(sessionID); client != nil {
		ns := client.Namespace()
		return ns, ns != ""
	}
	if !n.ClusterEnabled() {
		return "", false
	}
	lease, err := n.clusterSessionDirectory().GetSessionLease(ctx, sessionID)
	if err != nil {
		log.WarnContext(ctx, "admin session namespace lookup failed", "session", sessionID, "error", err)
		return "", false
	}
	if lease == nil || lease.Namespace == "" {
		return "", false
	}
	return lease.Namespace, true
}

// APICapabilities returns the configured admin capability bits.
func (n *Node) APICapabilities() Capability {
	return n.apiCaps
}

// ReplaceRules swaps the authorizer rule table, then revokes every local
// subscription whose pattern is no longer allowed (PR-KA-A4 §8.4). Revoked
// patterns are removed whole — never split into exact channels.
func (n *Node) ReplaceRules(cfg config.AuthorizerConfig) error {
	if err := n.authorizer.ReplaceRules(cfg); err != nil {
		return err
	}
	sessions := n.hub.Sessions()
	for _, client := range sessions {
		channels := client.SubscribedChannels()
		userID := client.UserID()
		p := Principal{Kind: PrincipalUser, UserID: userID}
		for _, ch := range n.authorizer.PatternsToRevoke(p, channels) {
			if err := n.RemoveSubscription(ch, client); err != nil {
				log.WarnContext(context.Background(), "failed to revoke subscription after rule replacement",
					"channel", ch, "session", client.SessionID(), "error", err)
			}
		}
	}
	return nil
}

// AddClient adds a client session to the node's hub.
// Returns an error (DisconnectConnectionLimit) if the per-user connection limit is exceeded.
func (n *Node) AddClient(c *Client) error {
	if err := n.hub.Add(c); err != nil {
		return err
	}
	if err := n.syncClusterSessionState(context.Background(), c); err != nil {
		n.hub.RemoveSession(c.SessionID())
		return fmt.Errorf("sync cluster session: %w", err)
	}
	if n.metrics != nil {
		n.metrics.ConnectionsTotal.WithLabelValues(c.TransportLabel()).Inc()
	}
	return nil
}

// AddSubscription adds a subscription for a client to a channel.
func (n *Node) AddSubscription(ctx context.Context, ch string, sub Subscriber) error {
	mu := n.subLock(ch)
	mu.Lock()
	defer mu.Unlock()

	if _, exists := n.hub.LookupSubscriber(ch, sub.Session); exists {
		return nil
	}

	var first bool

	// Each step captures the state needed to commit and undo itself.
	err := runSubSaga([]subSagaStep{
		{
			name: "hub.addSub",
			commit: func() (err error) {
				first, err = n.hub.AddSub(ch, sub)
				return err
			},
			rollback: func() {
				_, _ = n.hub.RemoveSub(ch, sub.Session)
			},
		},
		{
			name: "track.client",
			commit: func() error {
				// Reject subscriptions on a closing/closed client: close()
				// snapshots subscribedChannels under this same lock, so a
				// subscribe admitted here after the snapshot would never be
				// cleaned up and would leak in the hub (P1-A3).
				if sub.Session.TrackChannel(ch) {
					return fmt.Errorf("client is closed")
				}
				return nil
			},
			rollback: func() {
				sub.Session.UntrackChannel(ch)
			},
		},
		{
			name: "broker.Subscribe",
			commit: func() error {
				if !first {
					return nil
				}
				if err := n.broker.Subscribe(ch); err != nil {
					return err
				}
				if n.metrics != nil {
					n.metrics.ActiveChannels.Inc()
				}
				return nil
			},
			rollback: func() {
				if !first {
					return
				}
				_ = n.broker.Unsubscribe(ch)
				if n.metrics != nil {
					n.metrics.ActiveChannels.Dec()
				}
			},
		},
		{
			name: "cluster.session",
			commit: func() error {
				// The same step budget the Remove path uses (P1-5): the caller
				// ctx rides the read loop with no deadline, so without the
				// wrapper a Redis stall pins this channel's subLock (and the
				// connection's read loop) for the go-redis command timeouts
				// instead of the 2s the rest of the saga is budgeted for.
				sctx, cancel := context.WithTimeout(ctx, clusterStepTimeout)
				defer cancel()
				return n.syncClusterSessionState(sctx, sub.Session)
			},
			rollback: func() {
				rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = n.syncClusterSessionState(rctx, sub.Session)
			},
		},
		{
			name: "cluster.channel",
			commit: func() error {
				cctx, cancel := context.WithTimeout(ctx, clusterStepTimeout)
				defer cancel()
				return n.adjustClusterChannelSubscriptions(cctx, ch, 1)
			},
			rollback: func() {
				rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = n.adjustClusterChannelSubscriptions(rctx, ch, -1)
			},
		},
	})
	if err != nil {
		return err
	}

	if n.metrics != nil {
		n.metrics.SubscriptionsTotal.Inc()
	}
	return nil
}

// RemoveSubscription removes a subscription for a client from a channel.
func (n *Node) RemoveSubscription(ch string, c *Client) error {
	mu := n.subLock(ch)
	mu.Lock()
	defer mu.Unlock()

	subscriber, exists := n.hub.LookupSubscriber(ch, c)
	if !exists {
		return nil
	}
	var last, removed bool

	err := runSubSaga([]subSagaStep{
		{
			name: "hub.removeSub",
			commit: func() (err error) {
				last, removed = n.hub.RemoveSub(ch, c)
				if !removed {
					return fmt.Errorf("subscription not found for channel %s", ch)
				}
				return nil
			},
			rollback: func() {
				_, _ = n.hub.AddSub(ch, subscriber)
			},
		},
		{
			name: "untrack.client",
			commit: func() error {
				c.UntrackChannel(ch)
				return nil
			},
			rollback: func() {
				c.ForceTrackChannel(ch)
			},
		},
		{
			name: "broker.Unsubscribe",
			commit: func() error {
				if !last {
					return nil
				}
				if err := n.broker.Unsubscribe(ch); err != nil {
					return err
				}
				if n.metrics != nil {
					n.metrics.ActiveChannels.Dec()
				}
				return nil
			},
			rollback: func() {
				if !last {
					return
				}
				_ = n.broker.Subscribe(ch)
				if n.metrics != nil {
					n.metrics.ActiveChannels.Inc()
				}
			},
		},
		{
			name: "cluster.session",
			commit: func() error {
				rctx, cancel := context.WithTimeout(context.Background(), clusterStepTimeout)
				defer cancel()
				return n.syncClusterSessionState(rctx, c)
			},
			rollback: func() {
				rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = n.syncClusterSessionState(rctx, c)
			},
		},
		{
			name: "cluster.channel",
			commit: func() error {
				rctx, cancel := context.WithTimeout(context.Background(), clusterStepTimeout)
				defer cancel()
				return n.adjustClusterChannelSubscriptions(rctx, ch, -1)
			},
			rollback: func() {
				rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = n.adjustClusterChannelSubscriptions(rctx, ch, 1)
			},
		},
	})
	if err != nil {
		return err
	}

	if n.metrics != nil {
		n.metrics.SubscriptionsTotal.Dec()
	}
	return nil
}

// Channels returns active channels from either the local hub or the shared query store.
func (n *Node) Channels(ctx context.Context) ([]ChannelInfo, error) {
	if !n.ClusterEnabled() {
		return n.hub.GetActiveChannels(), nil
	}

	channels, err := n.clusterQueryStore().ListChannels(ctx)
	if err != nil {
		return nil, err
	}
	result := make([]ChannelInfo, 0, len(channels))
	for _, ch := range channels {
		result = append(result, ChannelInfo{
			Name:        ch.Name,
			Subscribers: int(ch.Subscribers),
		})
	}
	return result, nil
}

// Publish sends payload to ch via the broker.
// Returns the offset assigned to the publication by the broker (0 if history is disabled).
func (n *Node) Publish(ch string, pub *Publication) (uint64, error) {
	return n.publishWithFence(context.Background(), ch, pub, nil)
}

func (n *Node) publishForSession(ctx context.Context, sessionID string, leaseVersion uint64, ch string, pub *Publication) (uint64, error) {
	fence := n.publishFence(sessionID, leaseVersion)
	return n.publishWithFence(ctx, ch, pub, fence)
}

func (n *Node) publishFence(sessionID string, leaseVersion uint64) *stream.PublishFence {
	if !n.ClusterEnabled() || n.cluster == nil || n.cluster.Backend() != "redis" {
		return nil
	}
	return &stream.PublishFence{
		SessionID:     sessionID,
		NodeID:        n.ClusterNodeID(),
		IncarnationID: n.ClusterIncarnationID(),
		LeaseVersion:  leaseVersion,
	}
}

func (n *Node) publishWithFence(ctx context.Context, ch string, pub *Publication, fence *stream.PublishFence) (uint64, error) {
	if n.metrics != nil {
		timer := prometheus.NewTimer(n.metrics.PublishDuration)
		defer timer.ObserveDuration()
	}
	pol := n.ChannelPolicy(ch)
	if pol.TransientOnly || !pol.History {
		// History is disabled for this channel: callers must use
		// PublishTransient (the client path does this transparently).
		return 0, ErrHistoryDisabled
	}
	// Per-policy history sizing: a caller-specified value wins, otherwise
	// the policy cap (0 on both sides means the broker global default).
	if pub.HistorySize == 0 && pol.HistorySize > 0 {
		pub.HistorySize = pol.HistorySize
	}
	if pub.HistoryTTL == 0 && pol.HistoryTTL > 0 {
		pub.HistoryTTL = pol.HistoryTTL
	}
	// PRR-13 (P0-2/D2-B): a publication carrying an idempotency key routes
	// through the IdempotentBroker capability. On a windowed duplicate the
	// broker publishes nothing and returns the FIRST publication's offset,
	// which is exactly the offset the client ack must echo; the duplicate is
	// counted by the dedicated counter instead of messages_published_total.
	// Server-side publishes (PublishForAPI) never set the key and never
	// reach this branch.
	if key := pub.IdempotencyKey; key != "" {
		idem, ok := n.broker.(stream.IdempotentBroker)
		if !ok {
			return 0, stream.ErrIdempotentPublishUnsupported
		}
		offset, duplicate, err := idem.PublishIdempotent(ctx, ch, pub, key, fence)
		if err == nil && n.metrics != nil {
			if duplicate {
				n.metrics.PublishIdempotentDuplicates.Inc()
			} else {
				n.metrics.MessagesPublished.Inc()
			}
		}
		return offset, err
	}
	var offset uint64
	var err error
	if fence == nil {
		offset, err = n.broker.Publish(ch, pub)
	} else {
		fenced, ok := n.broker.(stream.FencedBroker)
		if !ok {
			return 0, stream.ErrFencedPublishUnsupported
		}
		offset, err = fenced.PublishFenced(ctx, ch, pub, *fence)
	}
	if err == nil && n.metrics != nil {
		n.metrics.MessagesPublished.Inc()
	}
	return offset, err
}

// PublishTransient delivers payload to ch in real time without writing
// broker history. Used for events (e.g. presence join/leave) that must not
// appear in the recovery message stream.
func (n *Node) PublishTransient(ch string, pub *Publication) error {
	return n.publishTransientWithFence(context.Background(), ch, pub, nil)
}

func (n *Node) publishTransientForSession(ctx context.Context, sessionID string, leaseVersion uint64, ch string, pub *Publication) error {
	return n.publishTransientWithFence(ctx, ch, pub, n.publishFence(sessionID, leaseVersion))
}

func (n *Node) publishTransientWithFence(ctx context.Context, ch string, pub *Publication, fence *stream.PublishFence) error {
	if n.metrics != nil {
		timer := prometheus.NewTimer(n.metrics.PublishDuration)
		defer timer.ObserveDuration()
	}
	// PRR-13: the transient counterpart of the idempotency routing above —
	// a duplicate skips the live publish and the ack carries no position
	// either way (transients never have one).
	if key := pub.IdempotencyKey; key != "" {
		idem, ok := n.broker.(stream.IdempotentBroker)
		if !ok {
			return stream.ErrIdempotentPublishUnsupported
		}
		duplicate, err := idem.PublishTransientIdempotent(ctx, ch, pub, key, fence)
		if err == nil && n.metrics != nil {
			if duplicate {
				n.metrics.PublishIdempotentDuplicates.Inc()
			} else {
				n.metrics.MessagesPublished.Inc()
			}
		}
		return err
	}
	var err error
	if fence == nil {
		err = n.broker.PublishTransient(ch, pub)
	} else {
		fenced, ok := n.broker.(stream.FencedBroker)
		if !ok {
			return stream.ErrFencedPublishUnsupported
		}
		err = fenced.PublishTransientFenced(ctx, ch, pub, *fence)
	}
	if err == nil && n.metrics != nil {
		n.metrics.MessagesPublished.Inc()
	}
	return err
}

// PublishForAPI publishes pub to ch on behalf of a Server API caller,
// honoring add_history: with addHistory the publication goes through
// Publish (per-policy history sizing applies); without it, through
// PublishTransient. It returns the history offset the publication was
// logged under (0 = transient, no history entry — PR-07's TargetResult
// reports a position only when this is non-zero). A channel whose policy
// disables history plus addHistory=true yields ErrAddHistoryDenied and
// publishes nothing — the caller must not assume the message was written
// (the client path differs on purpose: it converts to transient
// transparently and acks offset 0).
func (n *Node) PublishForAPI(ch string, pub *Publication, addHistory bool) (uint64, error) {
	if addHistory {
		if pol := n.ChannelPolicy(ch); pol.TransientOnly || !pol.History {
			return 0, ErrAddHistoryDenied
		}
		return n.Publish(ch, pub)
	}
	return 0, n.PublishTransient(ch, pub)
}

// SetupProxy configures the proxy router with the given proxy configurations.
// resolver is the node-level registry resolver handed to service-type
// proxies (v1.1 PR-B); it may be nil only when no configuration uses service
// discovery — a service-type config with a nil resolver fails here. Each
// config is validated (endpoint/service exclusivity, routing semantics)
// before any backend is constructed.
func (n *Node) SetupProxy(cfgs []*proxy.ProxyConfig, resolver *registry.Resolver) error {
	n.proxy = proxy.NewRouter()
	for _, cfg := range cfgs {
		if err := cfg.Validate(); err != nil {
			return fmt.Errorf("invalid proxy config %s: %w", cfg.Name, err)
		}
		p, err := n.createProxy(cfg, resolver)
		if err != nil {
			return fmt.Errorf("failed to create proxy %s: %w", cfg.Name, err)
		}
		// S1M-15 (design §3.3:326): the optional auth result cache wraps any
		// backend type. Only successes are cached, keyed by sha256(token),
		// single-flight merged, LRU bounded; ttl 0 (the default) leaves the
		// proxy untouched. The decorator forwards SetMetrics to the wrapped
		// proxy, so the wiring below keeps working through the wrapper.
		if cfg.AuthCacheTTL > 0 {
			p = proxy.NewAuthCacheProxy(p, cfg.AuthCacheTTL, n.metrics)
		}
		// Wire the shared metrics into proxies that accept them — the same
		// optional-interface injection the broker and the command bus use
		// (v1.1 design §4.6; only ServiceProxy implements SetMetrics today).
		// Assembly calls Node.SetMetrics before SetupProxy; a proxy wired
		// without metrics simply counts nothing (nil-tolerant).
		if n.metrics != nil {
			if metricsAware, ok := p.(interface{ SetMetrics(*Metrics) }); ok {
				metricsAware.SetMetrics(n.metrics)
			}
		}
		if err := n.proxy.AddFromConfig(p, cfg); err != nil {
			return fmt.Errorf("failed to add routes for proxy %s: %w", cfg.Name, err)
		}
	}
	return nil
}

func (n *Node) createProxy(cfg *proxy.ProxyConfig, resolver *registry.Resolver) (proxy.Proxy, error) {
	if cfg.Service != "" {
		// Discovery-based backend: NewServiceProxy rejects a nil resolver.
		return proxy.NewServiceProxy(cfg, resolver)
	}
	if cfg.GRPC != nil {
		return proxy.NewGRPCProxy(cfg)
	}
	if cfg.HTTP != nil {
		return proxy.NewHTTPProxy(cfg)
	}
	if strings.HasPrefix(cfg.Endpoint, "http://") ||
		strings.HasPrefix(cfg.Endpoint, "https://") {
		return proxy.NewHTTPProxy(cfg)
	}
	return proxy.NewGRPCProxy(cfg)
}

// FindProxy finds a proxy for the given channel and method.
func (n *Node) FindProxy(channel, method string) proxy.Proxy {
	if n.proxy == nil {
		return nil
	}
	return n.proxy.Match(channel, method)
}

// FindProxyByName returns the proxy registered under its configuration name,
// bypassing channel/method glob routing. Explicit assignments (api_auth)
// resolve through this so an earlier broad pattern cannot shadow them and a
// route-less entry stays reachable.
func (n *Node) FindProxyByName(name string) proxy.Proxy {
	if n.proxy == nil {
		return nil
	}
	return n.proxy.ByName(name)
}

// AddProxy adds a proxy to the router.
func (n *Node) AddProxy(p proxy.Proxy, channelPattern, methodPattern string) error {
	if n.proxy == nil {
		n.proxy = proxy.NewRouter()
	}
	return n.proxy.Add(p, channelPattern, methodPattern)
}

// ProxyRPC proxies an RPC request to the configured backend.
func (n *Node) ProxyRPC(ctx context.Context, channel, method string, req *proxy.RPCProxyRequest) (*proxy.RPCProxyResponse, error) {
	p := n.FindProxy(channel, method)
	if p == nil {
		return nil, proxy.ErrNoProxyFound
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", proxy.ErrNotInvoked, err)
	}
	return p.RPC(ctx, req)
}

// GetRPCTimeout returns the configured RPC timeout.
func (n *Node) GetRPCTimeout() time.Duration {
	if n.rpcTimeout > 0 {
		return n.rpcTimeout
	}
	return proxy.DefaultRPCTimeout
}

// heartbeatIdleTimeout returns the configured heartbeat idle timeout.
func (n *Node) heartbeatIdleTimeout() time.Duration {
	if n.heartbeatManager != nil {
		return n.heartbeatManager.Config().IdleTimeout
	}
	return 0
}

// GetHeartbeatConfig returns the parsed heartbeat configuration.
func (n *Node) GetHeartbeatConfig() HeartbeatConfig {
	if n.heartbeatManager != nil {
		return n.heartbeatManager.Config()
	}
	return HeartbeatConfig{}
}

// ResumeWindow returns the detached retention window (cluster.resume_window,
// S1M-10): a session left Detached for this long is deregistered (release +
// hub removal) by its own expiry timer. 0 disables the timer.
func (n *Node) ResumeWindow() time.Duration {
	return n.resumeWindow
}

// SetResumeWindow overrides the detached retention window (late injection,
// the SetMetrics precedent): cmd wiring applies cluster.resume_window here;
// NewNode defaults it to DefaultResumeWindow.
func (n *Node) SetResumeWindow(window time.Duration) {
	n.resumeWindow = window
}

// SetOffsetFlushInterval overrides the periodic offsets-HASH flush period
// (late injection, the SetResumeWindow precedent): cmd wiring applies
// cluster.offset_flush_interval here; NewNode defaults it to
// DefaultOffsetFlushInterval. 0 disables ONLY the periodic flush — the
// detach write stays, because it is then the session's only persistence
// point for H.
func (n *Node) SetOffsetFlushInterval(interval time.Duration) {
	n.offsetFlushInterval = interval
}

// OffsetFlushInterval returns the periodic offsets-HASH flush period
// (cluster.offset_flush_interval, S1M-13). 0 means the periodic flush is
// disabled.
func (n *Node) OffsetFlushInterval() time.Duration {
	return n.offsetFlushInterval
}

// SetProjectionFlushInterval overrides the shared channel projection batch
// flush period (late injection, the SetOffsetFlushInterval precedent): cmd
// wiring applies cluster.projection_flush_interval here; NewNode defaults it
// to DefaultProjectionFlushInterval. 0 disables the batch flush entirely —
// every subscription adjustment goes through the per-call direct path again
// (the test / direct-mode escape hatch).
func (n *Node) SetProjectionFlushInterval(interval time.Duration) {
	n.projectionFlushInterval = interval
}

// ProjectionFlushInterval returns the shared channel projection batch flush
// period (cluster.projection_flush_interval, S1M-18). 0 means the batch
// flush is disabled and adjustments apply per call.
func (n *Node) ProjectionFlushInterval() time.Duration {
	return n.projectionFlushInterval
}

// --- S1M-14: admission control and resume storm control ---

// serverBusyRetryJitter returns the randomized 1–5s retry guidance the busy
// reject paths carry (design §3.3: admission rejects and over-limit resumes
// take a uniform random value in the window so rejected clients do not
// return in lockstep).
func serverBusyRetryJitter() time.Duration {
	minRetry := wire.ServerBusyRetryAfterMin
	spanMs := int64((wire.ServerBusyRetryAfterMax - minRetry) / time.Millisecond)
	return minRetry + time.Duration(rand.Int64N(spanMs))*time.Millisecond
}

// takeoverRetryAfterDefault is the fixed retry guidance for a takeover
// failure whose old owner's lease still looks freshly renewed (design
// §3.3:285 — "otherwise 2s").
const takeoverRetryAfterDefault = 2 * time.Second

// takeoverRetryAfter computes the S1M-14 retry guidance for a failed
// takeover from the old owner's node lease (design §3.3:285): when the
// remaining lease time is below TTL/2 the owner has missed renewals and is
// about to be judged dead, so the client is told to retry after the lapse
// plus 1s; otherwise the guidance is the fixed 2s. A lease without an
// ExpiresAt reads as alive (the same convention the command bus's
// targetAlive fast path uses), so it takes the fixed guidance.
func (n *Node) takeoverRetryAfter(nodeLease *ClusterNodeLease) time.Duration {
	if nodeLease == nil || nodeLease.ExpiresAt.IsZero() {
		return takeoverRetryAfterDefault
	}
	ttl := n.nodeLeaseTTL
	if ttl <= 0 {
		ttl = DefaultNodeLeaseTTL
	}
	remaining := time.Until(nodeLease.ExpiresAt)
	if remaining < ttl/2 {
		// An already-expired lease must not produce negative guidance.
		if remaining < 0 {
			remaining = 0
		}
		return remaining + time.Second
	}
	return takeoverRetryAfterDefault
}

// SetNodeLeaseTTL overrides the lease horizon the takeover fast-fail's
// retry_after computation uses (late injection, the SetResumeWindow
// precedent): cmd wiring applies cluster.node_lease_ttl here; NewNode
// defaults it to DefaultNodeLeaseTTL.
func (n *Node) SetNodeLeaseTTL(ttl time.Duration) {
	if ttl <= 0 {
		return
	}
	n.nodeLeaseTTL = ttl
}

// SetMaxConcurrentResumes overrides the node-level resume concurrency
// ceiling (late injection): cmd wiring applies cluster.max_concurrent_resumes
// here (0 applies the runtime default — the cluster key's documented
// 0-semantics); NewNode defaults it to DefaultMaxConcurrentResumes. A
// non-positive value disables the ceiling entirely.
func (n *Node) SetMaxConcurrentResumes(limit int) {
	if limit <= 0 {
		n.resumeSlots = nil
		return
	}
	n.resumeSlots = make(chan struct{}, limit)
}

// SetResumeReplayRate overrides the node-level shared replay budget in
// publications per second (late injection): cmd wiring applies
// cluster.resume_replay_rate here (0 applies the runtime default); NewNode
// defaults it to DefaultResumeReplayRate. A non-positive value disables the
// budget entirely.
func (n *Node) SetResumeReplayRate(ratePerSecond int) {
	if ratePerSecond <= 0 {
		n.resumeReplayLimiter = nil
		return
	}
	n.resumeReplayLimiter = rate.NewLimiter(rate.Limit(ratePerSecond), ratePerSecond)
}

// admitConnection runs the per-node admission gate (S1M-14, design §3.3
// 准入控制): the connect token bucket first, then the pending and total
// connection ceilings. All three rejections happen before authentication —
// a rejected connection consumes no auth backend call and touches no
// cluster state. An admitted connection gets a ticket holding its pending
// slot (until Connected) and its total slot (until the connection closes).
func (n *Node) admitConnection() (session.ConnectionTicket, time.Duration, bool) {
	if n.connectLimiter != nil && !n.connectLimiter.Allow() {
		return session.ConnectionTicket{}, serverBusyRetryJitter(), false
	}
	n.admissionMu.Lock()
	if n.maxPendingConns > 0 && n.pendingConns >= n.maxPendingConns {
		n.admissionMu.Unlock()
		return session.ConnectionTicket{}, serverBusyRetryJitter(), false
	}
	if n.maxTotalConns > 0 && n.totalConns >= n.maxTotalConns {
		n.admissionMu.Unlock()
		return session.ConnectionTicket{}, serverBusyRetryJitter(), false
	}
	n.pendingConns++
	n.totalConns++
	pendingReleased := false
	totalReleased := false
	n.admissionMu.Unlock()

	return session.ConnectionTicket{
		ReleasePending: func() {
			n.admissionMu.Lock()
			defer n.admissionMu.Unlock()
			if pendingReleased {
				return
			}
			pendingReleased = true
			n.pendingConns--
		},
		Release: func() {
			n.admissionMu.Lock()
			defer n.admissionMu.Unlock()
			if totalReleased {
				return
			}
			totalReleased = true
			n.totalConns--
			if !pendingReleased {
				// The connect never reached Connected: drop its pending
				// slot with the total slot (the backstop release).
				pendingReleased = true
				n.pendingConns--
			}
		},
	}, 0, true
}

// admissionConnectionCounts snapshots the pending/live counters (tests).
func (n *Node) admissionConnectionCounts() (pending, total int) {
	n.admissionMu.Lock()
	defer n.admissionMu.Unlock()
	return n.pendingConns, n.totalConns
}

// tryAcquireResumeSlot takes one node-level resume concurrency slot
// (S1M-14, design §3.3 resume). It is acquired BEFORE any directory read so
// an over-limit resume is refused with zero cluster side effects. nil
// semaphore = the ceiling is disabled.
func (n *Node) tryAcquireResumeSlot() bool {
	if n.resumeSlots == nil {
		return true
	}
	select {
	case n.resumeSlots <- struct{}{}:
		return true
	default:
		return false
	}
}

// releaseResumeSlot returns one resume concurrency slot.
func (n *Node) releaseResumeSlot() {
	if n.resumeSlots == nil {
		return
	}
	select {
	case <-n.resumeSlots:
	default:
	}
}

// markRecentClaim records one session lease ownership win (claim, CAS or
// takeover CAS) for the self-audit's orphan guard (S1M-11): a session this
// node recently won is mid-import, never an orphan.
func (n *Node) markRecentClaim(sessionID string) {
	if n.recentClaims == nil {
		return
	}
	n.recentClaims.mark(sessionID, time.Now(), DefaultSelfAuditMinAge)
}

// recentlyClaimed reports whether the session won lease ownership inside the
// self-audit's registration-age floor (S1M-11 orphan guard).
func (n *Node) recentlyClaimed(sessionID string) bool {
	if n.recentClaims == nil {
		return false
	}
	return n.recentClaims.contains(sessionID, time.Now(), DefaultSelfAuditMinAge)
}

// MaxMessageSize returns the max inbound message size in bytes.
// A configured value of 0 means "use the default", so DefaultMaxMessageSize
// (64KB) is applied; both WebSocket and gRPC transports read through this
// method to keep the limit uniform.
func (n *Node) MaxMessageSize() int {
	if n.limits.MaxMessageSize > 0 {
		return n.limits.MaxMessageSize
	}
	return DefaultMaxMessageSize
}

// surveyCommandBudgetMargin adds RTT and processing headroom on top of the
// 2×timeout a cluster survey needs: the remote nodes start their own
// localSurvey only after receiving the broadcast command, so their replies
// land at roughly T+ε after the command is sent.
const surveyCommandBudgetMargin = 2 * time.Second

// SurveyOutcome aggregates one survey execution (PRR-07): the collected
// per-session results plus how many sessions actually received the request.
type SurveyOutcome struct {
	// Results are the collected answers (and per-node failure rows), sorted
	// for deterministic aggregation.
	Results []*SurveyResult
	// Asked is the number of sessions that actually received the survey
	// request: this node's successful sends plus every reachable cluster
	// node's. A node whose survey execution failed contributes 0 (and
	// reports its failure as an empty-session_id result row).
	Asked int
}

// Survey sends a request to all subscribers of a channel and collects responses.
//
// In cluster mode the broadcast is sent first and the local collection runs
// concurrently with it. The remote nodes only begin their own localSurvey
// once the command arrives (~T from now, since the sender's localSurvey also
// waits up to T), so serializing the broadcast after the local wait pushed
// every remote reply past the sender's fixed command budget and the real
// answers were replaced by UNKNOWN_FINAL_STATE error entries (P0-1). With
// both phases in parallel the replies arrive well inside the sender's
// budget of 2T + margin; when the caller passes no deadline that budget is
// applied here (ensureCommandTimeout adopts it).
func (n *Node) Survey(ctx context.Context, channel string, payload []byte, timeout time.Duration) (*SurveyOutcome, error) {
	if !n.ClusterEnabled() {
		results, asked, err := n.localSurvey(ctx, channel, payload, timeout)
		if err != nil {
			return nil, err
		}
		return &SurveyOutcome{Results: results, Asked: asked}, nil
	}

	metadata := map[string]string{}
	if timeout > 0 {
		metadata[clusterCommandMetaSurveyTimeoutMS] = strconv.FormatInt(timeout.Milliseconds(), 10)
	}
	metadata[ClusterCommandMetaExcludeSelf] = "true"

	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 2*timeout+surveyCommandBudgetMargin)
		defer cancel()
	}

	type broadcastOutcome struct {
		results []*ClusterCommandResult
		err     error
	}
	broadcastCh := make(chan broadcastOutcome, 1)
	go func() {
		results, err := n.clusterCommandBus().BroadcastCommand(ctx, &ClusterCommand{
			Type:     ClusterCommandSurvey,
			Channel:  channel,
			Payload:  payload,
			Metadata: metadata,
		})
		broadcastCh <- broadcastOutcome{results: results, err: err}
	}()

	localResults, localAsked, err := n.localSurvey(ctx, channel, payload, timeout)
	if err != nil {
		return nil, err
	}
	annotateSurveyResults(localResults, n.ClusterNodeID(), n.ClusterIncarnationID())

	aggregated := append(make([]*SurveyResult, 0, len(localResults)), localResults...)
	asked := localAsked
	outcome := <-broadcastCh
	if outcome.err != nil {
		// A broadcast failure must not discard the local answers: report
		// what was collected and surface the failure in the logs (P0-1).
		// The remote outcome is unknowable either way — the previous
		// behavior dropped the real local answers instead. The remote
		// asked count is unknowable too and stays 0 (PRR-07).
		log.WarnContext(ctx, "cluster survey broadcast failed; returning local results only",
			"channel", channel, "local_results", len(localResults), "error", outcome.err)
	} else {
		for _, result := range outcome.results {
			aggregated = append(aggregated, expandClusterSurveyResults(result)...)
			// A node that failed its local survey contributes 0 to asked and
			// already reports an empty-session_id failure row above.
			asked += clusterSurveyAsked(result)
		}
	}
	sortSurveyResults(aggregated)
	return &SurveyOutcome{Results: aggregated, Asked: asked}, nil
}

// clusterSurveyAsked reads a survey command reply's per-node asked count
// (PRR-07). Only successful replies carry one; failures contribute 0.
func clusterSurveyAsked(result *ClusterCommandResult) int {
	if result == nil || result.Status != ClusterCommandStatusSucceeded {
		return 0
	}
	asked, err := strconv.Atoi(result.Metadata[clusterCommandMetaSurveyAsked])
	if err != nil || asked < 0 {
		return 0
	}
	return asked
}

func (n *Node) localSurvey(ctx context.Context, channel string, payload []byte, timeout time.Duration) ([]*SurveyResult, int, error) {
	subscribers := n.hub.GetMatchingSubscribers(channel)
	if len(subscribers) == 0 {
		return []*SurveyResult{}, 0, nil
	}

	surveyID := uuid.NewString()
	survey := NewSurvey(surveyID, channel, payload, timeout)

	// Record the subscriber sessions the survey was sent to. Responses from
	// any other session are forged and must be rejected by AddSurveyResponse.
	for _, sub := range subscribers {
		survey.AddExpectedSession(sub.SessionID())
	}

	if !n.registerSurvey(ctx, survey) {
		return nil, 0, fmt.Errorf("survey registry full (limit %d)", maxActiveSurveys)
	}
	defer n.unregisterSurvey(surveyID)

	// Bound each subscriber's request send: a client whose transport blocks
	// writes must not hang the whole survey — the send fails at
	// surveySendTimeout and is recorded as an error response.
	sendCtx, sendCancel := context.WithTimeout(ctx, surveySendTimeout)
	defer sendCancel()
	var wg sync.WaitGroup
	for _, sub := range subscribers {
		wg.Add(1)
		go func(session *Client) {
			defer wg.Done()
			if n.sendSurveyRequest(sendCtx, session, survey) {
				// PRR-07: only sessions whose request actually went out
				// count toward the asked aggregate.
				survey.AddAsked()
			}
		}(sub)
	}
	wg.Wait()

	results := survey.Wait(ctx)
	asked := survey.Asked()
	survey.Close()
	sortSurveyResults(results)

	return results, asked, nil
}

func sortSurveyResults(results []*SurveyResult) {
	sort.Slice(results, func(i, j int) bool {
		left := results[i]
		right := results[j]
		if left.NodeID != right.NodeID {
			return left.NodeID < right.NodeID
		}
		if left.IncarnationID != right.IncarnationID {
			return left.IncarnationID < right.IncarnationID
		}
		return left.SessionID < right.SessionID
	})
}

func annotateSurveyResults(results []*SurveyResult, nodeID, incarnationID string) {
	for _, result := range results {
		if result == nil {
			continue
		}
		result.NodeID = nodeID
		result.IncarnationID = incarnationID
	}
}

func expandClusterSurveyResults(result *ClusterCommandResult) []*SurveyResult {
	if result == nil {
		return nil
	}
	if result.Status != ClusterCommandStatusSucceeded {
		return []*SurveyResult{{
			NodeID:        result.NodeID,
			IncarnationID: result.IncarnationID,
			Error:         fmt.Errorf("%s: %s", result.ErrorCode, result.ErrorMessage),
		}}
	}
	records, err := decodeClusterSurveyResults(result.Metadata[clusterCommandMetaSurveyResults])
	if err != nil {
		return []*SurveyResult{{
			NodeID:        result.NodeID,
			IncarnationID: result.IncarnationID,
			Error:         fmt.Errorf("decode cluster survey results: %w", err),
		}}
	}
	expanded := make([]*SurveyResult, 0, len(records))
	for _, record := range records {
		entry := &SurveyResult{
			SessionID:     record.SessionID,
			NodeID:        result.NodeID,
			IncarnationID: result.IncarnationID,
			Payload:       append([]byte(nil), record.Payload...),
		}
		if record.ErrorMessage != "" {
			entry.Error = fmt.Errorf("%s", record.ErrorMessage)
		}
		expanded = append(expanded, entry)
	}
	return expanded
}

type clusterSurveyResultRecord struct {
	SessionID    string `json:"session_id"`
	Payload      []byte `json:"payload,omitempty"`
	ErrorMessage string `json:"error_message,omitempty"`
}

func encodeClusterSurveyResults(results []*SurveyResult) (string, error) {
	records := make([]clusterSurveyResultRecord, 0, len(results))
	for _, result := range results {
		if result == nil {
			continue
		}
		record := clusterSurveyResultRecord{
			SessionID: result.SessionID,
			Payload:   append([]byte(nil), result.Payload...),
		}
		if result.Error != nil {
			record.ErrorMessage = result.Error.Error()
		}
		records = append(records, record)
	}
	encoded, err := json.Marshal(records)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func decodeClusterSurveyResults(encoded string) ([]clusterSurveyResultRecord, error) {
	if encoded == "" {
		return nil, nil
	}
	var records []clusterSurveyResultRecord
	if err := json.Unmarshal([]byte(encoded), &records); err != nil {
		return nil, err
	}
	return records, nil
}

// countMatchingSubscribers returns the cluster-wide number of subscribers
// matching ch. Without a cluster this is the local matching subscriber count.
// With a cluster each node is asked for its local count only (count_only)
// and never runs localSurvey. The count is a soft gate: the documented
// TOCTOU between counting and sending is accepted, and a node that fails to
// answer is skipped (its subscribers are not counted).
func (n *Node) countMatchingSubscribers(ctx context.Context, ch string) (int, error) {
	local := len(n.hub.GetMatchingSubscribers(ch))
	if !n.ClusterEnabled() {
		return local, nil
	}

	results, err := n.clusterCommandBus().BroadcastCommand(ctx, &ClusterCommand{
		Type:    ClusterCommandSurvey,
		Channel: ch,
		Metadata: map[string]string{
			clusterCommandMetaSurveyCountOnly: "true",
			ClusterCommandMetaExcludeSelf:     "true",
		},
	})
	if err != nil {
		return 0, err
	}

	total := local
	for _, result := range results {
		if result == nil || result.Status != ClusterCommandStatusSucceeded {
			log.WarnContext(ctx, "survey subscriber count skipped for failed node",
				"node", resultNodeID(result))
			continue
		}
		if count, err := strconv.Atoi(result.Metadata[clusterCommandMetaSurveyCount]); err == nil && count > 0 {
			total += count
		}
	}
	return total, nil
}

func resultNodeID(result *ClusterCommandResult) string {
	if result == nil {
		return ""
	}
	return result.NodeID
}

// CountMatchingSubscribers exposes the cluster-wide matching subscriber count
// for the admin survey population gate (PR-KA-A4 §7 survey.bypass_gate).
func (n *Node) CountMatchingSubscribers(ctx context.Context, ch string) (int, error) {
	return n.countMatchingSubscribers(ctx, ch)
}

// buildClientSurveyResult assembles the client-facing SurveyResult from the
// aggregated server-side results. Each answer carries its session id, the
// payload (binary variant) and, for locally known sessions, a user_id
// metadata entry (the proto has no user_id field). A single answer whose
// payload exceeds MaxSurveyAnswerBytes becomes a SURVEY_ANSWER_TOO_LARGE
// error with an empty payload; when the whole encoded result exceeds
// MaxSurveyResultBytes, subsequent answers are stripped of their payload and
// turned into errors (dropped entirely if even that stays over the cap).
func (n *Node) buildClientSurveyResult(requestID, channel string, results []*SurveyResult) *clientpb.SurveyResult {
	out := &clientpb.SurveyResult{
		RequestId: requestID,
		Channel:   channel,
	}
	for _, result := range results {
		answer := n.surveyAnswerFor(result)
		out.Answers = append(out.Answers, answer)
		if encodedSurveyResultSize(out) > MaxSurveyResultBytes {
			answer.Payload = nil
			if answer.Error == nil {
				answer.Error = surveyTooLargeError("survey result exceeds size limit")
			}
			if encodedSurveyResultSize(out) > MaxSurveyResultBytes {
				out.Answers = out.Answers[:len(out.Answers)-1]
			}
		}
	}
	return out
}

func (n *Node) surveyAnswerFor(result *SurveyResult) *clientpb.SurveyAnswer {
	answer := &clientpb.SurveyAnswer{SessionId: result.SessionID}
	if result.Error != nil {
		answer.Error = &sharedv2.Error{
			Code:    "SURVEY_FAILED",
			Type:    "survey_error",
			Message: result.Error.Error(),
		}
		return answer
	}
	if len(result.Payload) > MaxSurveyAnswerBytes {
		answer.Error = surveyTooLargeError("answer exceeds size limit")
		return answer
	}
	if len(result.Payload) > 0 {
		answer.Payload = &sharedv2.Payload{
			Data: &sharedv2.Payload_Binary{
				Binary: append([]byte(nil), result.Payload...),
			},
		}
	}
	if sess := n.hub.LookupSession(result.SessionID); sess != nil && sess.UserID() != "" {
		answer.Metadata = &sharedv2.Metadata{Entries: map[string]string{"user_id": sess.UserID()}}
	}
	return answer
}

func surveyTooLargeError(message string) *sharedv2.Error {
	return &sharedv2.Error{
		Code:    "SURVEY_ANSWER_TOO_LARGE",
		Type:    "survey_error",
		Message: message,
	}
}

// surveyResultSizeUnencodable is returned by encodedSurveyResultSize when
// proto.Marshal fails: a size above any conceivable cap (MaxSurveyResultBytes
// is 256KiB), so the caller rejects the result rather than accepting a
// payload of unknown size.
const surveyResultSizeUnencodable = 1 << 30

// encodedSurveyResultSize returns the canonical binary encoding size of the
// outbound SurveyResult, used for the whole-result cap.
func encodedSurveyResultSize(result *clientpb.SurveyResult) int {
	encoded, err := proto.Marshal(result)
	if err != nil {
		return surveyResultSizeUnencodable
	}
	return len(encoded)
}

// sendSurveyRequest delivers the survey_request frame to one subscriber. It
// reports whether the frame was actually handed off (PRR-07 asked): a failed
// or timed-out send means the session never saw the request.
func (n *Node) sendSurveyRequest(ctx context.Context, session *Client, survey *Survey) bool {
	var payload *sharedv2.Payload
	if len(survey.Payload()) > 0 {
		payload = &sharedv2.Payload{
			Data: &sharedv2.Payload_Binary{
				Binary: survey.Payload(),
			},
		}
	}

	msg := MakeOutboundMessage(nil, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_SurveyRequest{
			SurveyRequest: &clientpb.SurveyRequest{
				RequestId: survey.ID(),
				Channel:   survey.Channel(),
				Payload:   payload,
			},
		}
	})

	// Bound the actual write: transports may block (slow consumer), so give
	// up when the send context expires and record the failure as an error
	// response instead of hanging the survey.
	sendDone := make(chan error, 1)
	go func() {
		sendDone <- session.Send(ctx, msg)
	}()
	select {
	case err := <-sendDone:
		if err != nil {
			log.WarnContext(ctx, "failed to send survey request", "session", session.SessionID(), "error", err)
			survey.AddResponse(session.SessionID(), nil, err)
			return false
		}
		return true
	case <-ctx.Done():
		log.WarnContext(ctx, "survey request send timed out", "session", session.SessionID(), "error", ctx.Err())
		survey.AddResponse(session.SessionID(), nil, ctx.Err())
		return false
	}
}

func (n *Node) registerSurvey(ctx context.Context, survey *Survey) bool {
	n.surveyMu.Lock()
	defer n.surveyMu.Unlock()
	if len(n.surveys) >= maxActiveSurveys {
		log.WarnContext(ctx, "survey registry full, rejecting survey registration",
			"survey_id", survey.ID(), "limit", maxActiveSurveys)
		return false
	}
	n.surveys[survey.ID()] = survey
	return true
}

func (n *Node) unregisterSurvey(surveyID string) {
	n.surveyMu.Lock()
	defer n.surveyMu.Unlock()
	delete(n.surveys, surveyID)
}

func (n *Node) getSurvey(surveyID string) *Survey {
	n.surveyMu.RLock()
	defer n.surveyMu.RUnlock()
	return n.surveys[surveyID]
}

// AddSurveyResponse adds a client response to the appropriate survey.
// Only sessions that were sent the survey request (i.e. subscribers of the
// survey channel) may respond; responses from any other session are forged
// and dropped.
func (n *Node) AddSurveyResponse(ctx context.Context, sessionID string, requestID string, payload []byte, err error) {
	survey := n.getSurvey(requestID)
	if survey == nil {
		log.WarnContext(ctx, "survey not found for response", "request_id", requestID, "session", sessionID)
		return
	}
	if !survey.IsExpectedSession(sessionID) {
		log.WarnContext(ctx, "dropping survey response from non-subscriber", "request_id", requestID, "session", sessionID)
		return
	}
	survey.AddResponse(sessionID, payload, err)
}

// shouldTrackPresence is the single gate shared by every presence writer
// (subscribe, connect, unsubscribe, close, refresh, restore, cluster
// commands): ephemeral subscriptions, wildcard patterns and channels whose
// policy disables presence never touch the store, never join/leave and never
// take a snapshot.
func (n *Node) shouldTrackPresence(ch string, ephemeral bool) bool {
	return !ephemeral && !topics.IsWildcard(ch) && n.ChannelPolicy(ch).Presence
}

// presenceJoin records a session's presence in ch and emits the join event
// over the LiveBus as an occupancy event, excluding the joining session
// itself (no self-join). The store write is best-effort: a failure warns and
// counts op=store but never rolls back the subscription. Occupancy flows
// over the live bus only; the legacy companion channel of the beta period
// was removed (PRR-05) and nothing publishes alongside the event.
func (n *Node) presenceJoin(ctx context.Context, ch string, c *Client) {
	if c == nil {
		return
	}
	ephemeral := false
	if stored, ok := n.hub.LookupSubscriber(ch, c); ok {
		ephemeral = stored.Ephemeral
	}
	if !n.shouldTrackPresence(ch, ephemeral) {
		return
	}
	if err := n.SetPresenceForSession(ctx, ch, c); err != nil {
		log.WarnContext(ctx, "failed to set presence for session", err, "channel", ch, "session", c.SessionID())
		if n.metrics != nil {
			n.metrics.PresenceFailures.WithLabelValues("store").Inc()
		}
	}
	n.publishOccupancy(ch, OccupancyEvent{
		Event: &clientpb.PresenceEvent{
			Channel: ch,
			Action:  PresenceActionJoin,
			Info: &sharedv2.PresenceInfo{
				SessionId:   c.SessionID(),
				UserId:      c.UserID(),
				ClientId:    c.ClientID(),
				ConnectedAt: c.ConnectedAt().UnixMilli(),
			},
		},
	})
}

// presenceLeave removes a session's presence from ch and emits the leave
// event over the LiveBus as an occupancy event, excluding the leaving session
// itself. Only called for subscriptions that were tracked
// (shouldTrackPresence), so wildcard and ephemeral subscriptions never leak a
// leave.
func (n *Node) presenceLeave(ctx context.Context, ch, sessionID, userID string, ephemeral bool) {
	if !n.shouldTrackPresence(ch, ephemeral) {
		return
	}
	if err := n.presence.Remove(ctx, ch, sessionID); err != nil {
		log.WarnContext(ctx, "failed to remove presence", err, "channel", ch, "session", sessionID)
		if n.metrics != nil {
			n.metrics.PresenceFailures.WithLabelValues("store").Inc()
		}
	}
	info := &sharedv2.PresenceInfo{
		SessionId: sessionID,
		UserId:    userID,
	}
	if sess := n.hub.LookupSession(sessionID); sess != nil {
		info.ClientId = sess.ClientID()
		info.ConnectedAt = sess.ConnectedAt().UnixMilli()
	}
	n.publishOccupancy(ch, OccupancyEvent{
		Event: &clientpb.PresenceEvent{
			Channel: ch,
			Action:  PresenceActionLeave,
			Info:    info,
		},
	})
}

// presenceUpdateData replaces one tracked member's data (PRR-09) and emits
// the UPDATE occupancy event over the LiveBus. UPDATE walks the same gen
// progression as join/leave (nextOccupancyGen), so the snapshot self-healing
// semantics are unchanged: a client that misses the update event catches up
// through the next snapshot, which carries the new data. The caller (session
// plane) validated the channel before calling; the store write is
// best-effort: a failure warns, counts op=store and is returned so the
// caller can answer the client — the data did not change.
func (n *Node) presenceUpdateData(ctx context.Context, ch string, c *Client, data map[string]string) error {
	if c == nil {
		return nil
	}
	if err := n.presence.UpdateData(ctx, ch, c.SessionID(), data); err != nil {
		log.WarnContext(ctx, "failed to update presence data", err, "channel", ch, "session", c.SessionID())
		if n.metrics != nil {
			n.metrics.PresenceFailures.WithLabelValues("store").Inc()
		}
		return err
	}
	n.publishOccupancy(ch, OccupancyEvent{
		Event: &clientpb.PresenceEvent{
			Channel: ch,
			Action:  PresenceActionUpdate,
			Info: &sharedv2.PresenceInfo{
				SessionId:   c.SessionID(),
				UserId:      c.UserID(),
				ClientId:    c.ClientID(),
				ConnectedAt: c.ConnectedAt().UnixMilli(),
				Data:        data,
			},
		},
	})
	return nil
}

// publishOccupancy attaches the next monotonic generation and fans the event
// on the LiveBus for the exact channel. A gen issuance failure (or a
// PublishOccupancy failure) warns and counts but never rolls back the
// subscription: the next snapshot covers any missed event (KD-K14).
func (n *Node) publishOccupancy(ch string, evt OccupancyEvent) {
	if evt.Event == nil {
		return
	}
	gen := n.nextOccupancyGen(ch)
	if gen == 0 {
		return
	}
	evt.Gen = gen
	if err := n.broker.PublishOccupancy(ch, evt); err != nil {
		log.WarnContext(context.Background(), "failed to emit occupancy", err, "channel", ch)
		if n.metrics != nil {
			n.metrics.PresenceFailures.WithLabelValues("emit").Inc()
		}
	}
}

// nextOccupancyGen issues the per-channel occupancy generation: the wired
// presence adapter owns cross-node monotonicity (memory = in-process counter,
// Redis = INCR), with an in-process per-channel fallback so a node without a
// gen-capable adapter still keeps same-node ordering. Returns 0 on failure,
// in which case callers drop the emit.
func (n *Node) nextOccupancyGen(ch string) uint64 {
	if src, ok := n.presence.(OccupancyGenSource); ok {
		gen, err := src.NextOccupancyGen(context.Background(), ch)
		if err != nil {
			log.WarnContext(context.Background(), "occupancy gen failed", err, "channel", ch)
			if n.metrics != nil {
				n.metrics.PresenceFailures.WithLabelValues("gen").Inc()
			}
			return 0
		}
		return gen
	}
	n.occGenMu.Lock()
	defer n.occGenMu.Unlock()
	if n.occGens == nil {
		n.occGens = make(map[string]uint64)
	}
	n.occGens[ch]++
	return n.occGens[ch]
}

// onOccupancy is the LiveBus occupancy receiver (registered as the broker's
// occupancy handler). It dedupes by generation per (channel, subject session)
// and fans the event out to every locally covered subscriber except the event
// subject itself (self-join/leave). It never touches the publication path.
//
// Since S1M-03 the applied-gen table lives on the subject Session
// (AdvanceOccupancyGen; cleaned by UntrackChannel/Close), so dedup covers
// exactly the local subjects. An event about a session this node does not
// host has no state to compare against and is applied directly — duplicate
// bus deliveries for remote subjects are deduplicated client-side by the
// event gen (design §3.4).
func (n *Node) onOccupancy(ch string, evt OccupancyEvent) error {
	if evt.Gen == 0 || evt.Event == nil {
		log.WarnContext(context.Background(), "dropping invalid occupancy event", "channel", ch, "gen", evt.Gen)
		return nil
	}
	sid := evt.Event.Info.GetSessionId()
	if sid == "" {
		log.WarnContext(context.Background(), "dropping occupancy event without session", "channel", ch, "gen", evt.Gen)
		return nil
	}
	evt.Event.Channel = ch

	if subject := n.hub.LookupSession(sid); subject != nil {
		if !subject.AdvanceOccupancyGen(ch, evt.Gen) {
			if n.metrics != nil {
				n.metrics.OccupancyGenDiscards.Inc()
			}
			return ErrLateOccupancy
		}
	}

	n.deliverPresenceEvent(ch, evt.Event, evt.Gen, sid)
	return nil
}

// onSyntheticLeave builds and emits a leave for a ghost member whose TTL
// evaporated in the Redis presence store (B2 §5.3). The store only knows the
// membership key, so the info is minimal; a fresh generation guarantees the
// leave is newer than any previously applied event for that session.
func (n *Node) onSyntheticLeave(ctx context.Context, ch, sessionID string) {
	if sessionID == "" {
		return
	}
	n.publishOccupancy(ch, OccupancyEvent{
		Event: &clientpb.PresenceEvent{
			Channel: ch,
			Action:  PresenceActionLeave,
			Info:    &sharedv2.PresenceInfo{SessionId: sessionID},
		},
	})
}

// cleanupDeadSessionPresence removes one dead incarnation's presence on ch
// and synthesizes the leave event (three-phase death cleanup phase 2,
// S1M-11, design §3.2:207). The channel gates mirror the live presence paths
// (shouldTrackPresence: no wildcards, policy-presence on, non-ephemeral —
// the cleanup phase skips ephemeral subscriptions before calling here), so
// channels that never tracked the member emit nothing. The store removal is
// the same presenceRemoveScript the unsubscribe path uses.
func (n *Node) cleanupDeadSessionPresence(ctx context.Context, ch, sessionID string) {
	if sessionID == "" || ch == "" {
		return
	}
	if !n.shouldTrackPresence(ch, false) {
		return
	}
	if err := n.presence.Remove(ctx, ch, sessionID); err != nil {
		log.WarnContext(ctx, "failed to remove a dead session's presence", err,
			"channel", ch, "session", sessionID)
		if n.metrics != nil {
			n.metrics.PresenceFailures.WithLabelValues("store").Inc()
		}
	}
	n.onSyntheticLeave(ctx, ch, sessionID)
}

// deliverPresenceEvent fans a presence event out to every session covered by
// ch: exact subscribers read from the channel's subShard (preserving the
// ephemeral flag) plus wildcard subscribers from the matcher. Recipients are
// deduplicated by session ID; ephemeral subscriptions and the excluded
// session never receive the event. The emitted v2 PresenceEvent carries the
// occupancy generation (B2/§4.4) so clients can order join/leave per channel.
// Delivery counts no MessagesDelivered.
//
// When the presence batcher is configured (server.presence_batching, S1M-22)
// the event is handed to the channel's accumulator BEFORE any per-event
// envelope is built — the metadata that travels with the buffered event is
// exactly (event proto with its generation applied, proto size,
// excludeSession); the flush re-snapshots the recipients and applies the
// excludeSession filter per recipient when building the batch frames. With
// the batcher nil (the default) the pre-S1M-22 per-event fan-out below runs
// unchanged.
func (n *Node) deliverPresenceEvent(ch string, evt *clientpb.PresenceEvent, gen uint64, excludeSession string) {
	if evt == nil {
		return
	}

	// The occupancy generation travels with the live event: consumers on the
	// same channel deduplicate join/leave by it (OccupancyGen, not offset).
	// Applied before the batcher branch so a buffered event already carries
	// its gen (the flush sorts its frame by it).
	evt.Gen = gen

	if n.presenceBatcher != nil {
		n.presenceBatcher.Deliver(ch, evt, excludeSession)
		return
	}

	recipients := n.hub.PresenceRecipients(ch)
	if len(recipients) == 0 {
		return
	}

	out := MakeOutboundMessage(nil, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_PresenceEvent{PresenceEvent: evt}
	})
	n.fanOutToRecipients(ch, recipients, out, excludeSession)
}

// fanOutToRecipients delivers one presence envelope to every non-ephemeral
// recipient except the excluded session, through the session plane's
// non-blocking send entry (S1M-17, design §3.4): each frame is enqueued onto
// the recipient's send queue without waiting for a write confirmation, so a
// slow subscriber can no longer hold — and on the Redis broker occupy — the
// delivery worker that publications on every channel share (the former
// per-send write budget and the parallel-wave machinery existed only to
// bound that wait). Enqueue failures are warned and counted
// (PresenceFailures/DeliveryFailures), never fatal: the frame's recipient
// recovers through the next event or a snapshot.
func (n *Node) fanOutToRecipients(ch string, recipients []PresenceRecipient, out *clientpb.OutboundMessage, excludeSession string) {
	ctx := context.Background()
	for _, r := range recipients {
		if r.Ephemeral || r.Client.SessionID() == excludeSession {
			continue
		}
		if err := r.Client.SendAsync(ctx, out); err != nil {
			log.WarnContext(ctx, "failed to send presence event", err, "channel", ch, "session", r.Client.SessionID())
			if n.metrics != nil {
				n.metrics.PresenceFailures.WithLabelValues("deliver").Inc()
				n.metrics.DeliveryFailures.Inc()
			}
		}
	}
}

// gapNoticeReasonV2 maps a catch-up gap reason to the client-wire GapReason
// (C6). It lives here, not in recover.go's gapReasonV2: the Replayer
// recovery path is untouched by C6.
func gapNoticeReasonV2(reason HistoryGapReason) sharedv2.GapReason {
	switch reason {
	case HistoryGapMiddle:
		return sharedv2.GapReason_GAP_REASON_MIDDLE
	case HistoryGapReplayTruncated:
		return sharedv2.GapReason_GAP_REASON_REPLAY_TRUNCATED
	}
	return sharedv2.GapReason_GAP_REASON_UNSPECIFIED
}

// gapNoticeReasonLabel is the live_gap_notice_total reason label.
func gapNoticeReasonLabel(reason HistoryGapReason) string {
	switch reason {
	case HistoryGapMiddle:
		return "middle"
	case HistoryGapReplayTruncated:
		return "replay_truncated"
	}
	return "unknown"
}

// onGap is the catch-up gap receiver (registered as the broker's gap
// handler, C6). It fans one GapNotice envelope out to every local session
// covered by the gap's channel — exact subscribers plus matching wildcard
// subscribers — so clients learn that reconnect catch-up could not replay
// the full missed range. The notice carries the channel, the gap reason, and
// the last known safe position (broker epoch + last-good offset; offset
// unset when unknown). With no local subscribers nothing is sent and no
// notice metric is counted (the broker's internal gap counter still ran).
// Delivery counts no MessagesDelivered.
//
// It never blocks the caller: it runs on the broker's catch-up consumer
// goroutine, whose handler contract forbids blocking. Since S1M-17 the fan-out
// itself enqueues without waiting for a write confirmation, but the enqueue
// path can still do real blocking work — a full lane closes the slow
// subscriber with 3512 right here (presence leave, subscription removal,
// cluster release), and a burst of gapped channels must queue up instead of
// dropping notices or stalling the broker. So only the cheap part
// (subscriber snapshot, envelope build, counter) stays on the consumer; the
// fan-out keeps its background hand-off, bounded by gapSlots.
func (n *Node) onGap(gap CatchUpGap) {
	recipients := n.hub.GetMatchingSubscribers(gap.Channel)
	if len(recipients) == 0 {
		return
	}

	notice := &clientpb.GapNotice{
		Channel:   gap.Channel,
		Position:  shared.PositionFrom(n.streamEpoch(), gap.LastGoodOffset, gap.LastGoodOffset > 0),
		GapReason: gapNoticeReasonV2(gap.Reason),
	}
	out := MakeOutboundMessage(nil, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_GapNotice{GapNotice: notice}
	})

	if n.metrics != nil {
		n.metrics.LiveGapNoticeTotal.WithLabelValues(gapNoticeReasonLabel(gap.Reason)).Inc()
	}

	n.gapSlotsOnce.Do(func() { n.gapSlots = make(chan struct{}, gapFanoutConcurrency) })
	ch := gap.Channel
	go func() {
		// Waiting for a slot happens here, never on the catch-up path: a
		// burst of gapped channels queues up instead of dropping notices or
		// stalling the broker.
		n.gapSlots <- struct{}{}
		defer func() { <-n.gapSlots }()
		n.sendGapNotice(ch, recipients, out)
	}()
}

// gapFanoutConcurrency bounds simultaneous gap-notice fan-outs node-wide.
const gapFanoutConcurrency = 16

// sendGapNotice delivers one gap notice to the recipient snapshot taken by
// onGap, through the session plane's non-blocking send entry (S1M-17): the
// enqueue never waits for a write confirmation, so one slow subscriber can
// no longer stall the notice (and with it a gapSlots slot) for the other
// recipients. Failures are warned and counted as delivery failures.
func (n *Node) sendGapNotice(ch string, recipients []*session.Session, out *clientpb.OutboundMessage) {
	ctx := context.Background()
	for _, c := range recipients {
		if err := c.SendAsync(ctx, out); err != nil {
			log.WarnContext(ctx, "failed to send gap notice", "error", err, "channel", ch, "session", c.SessionID())
			if n.metrics != nil {
				n.metrics.DeliveryFailures.Inc()
			}
		}
	}
}

// PresenceSnapshotLimit resolves the presence snapshot cap for ch: the
// channel policy override (presence_snapshot_limit) when set, otherwise
// MaxPresenceSnapshotClients. Both the client snapshot path
// (presenceSnapshot) and the Server API GetPresence truncation resolve
// their cap here so the two planes cannot drift.
func (n *Node) PresenceSnapshotLimit(ch string) int {
	if pol := n.ChannelPolicy(ch); pol.PresenceSnapshotLimit > 0 {
		return pol.PresenceSnapshotLimit
	}
	return MaxPresenceSnapshotClients
}

// presenceSnapshot builds the current snapshot for ch under the channel
// policy cap (MaxPresenceSnapshotClients unless presence_snapshot_limit
// overrides it). occupancy counts every client, truncated reports that the
// clients list was capped. A store failure yields an empty snapshot plus a
// Warn and op=store — callers keep the subscription alive regardless.
func (n *Node) presenceSnapshot(ctx context.Context, ch string) *clientpb.PresenceSnapshot {
	limit := n.PresenceSnapshotLimit(ch)
	clients, err := n.presence.Get(ctx, ch)
	if err != nil {
		log.WarnContext(ctx, "failed to read presence snapshot", err, "channel", ch)
		if n.metrics != nil {
			n.metrics.PresenceFailures.WithLabelValues("store").Inc()
		}
		return &clientpb.PresenceSnapshot{Channel: ch}
	}
	infos := make([]*sharedv2.PresenceInfo, 0, len(clients))
	for _, info := range clients {
		infos = append(infos, &sharedv2.PresenceInfo{
			SessionId:   firstNonEmpty(info.SessionID, info.ClientID),
			UserId:      info.UserID,
			ClientId:    info.ConnectClientID,
			ConnectedAt: info.ConnectedAt,
			// PRR-09: the member's self-reported data rides every snapshot.
			// The store hands out per-record copies (memory clone, fresh JSON
			// decode on Redis), so referencing the map is safe.
			Data: info.Data,
		})
	}
	sort.Slice(infos, func(i, j int) bool {
		return infos[i].SessionId < infos[j].SessionId
	})
	snapshot := &clientpb.PresenceSnapshot{Channel: ch, Occupancy: int32(len(infos))}
	if len(infos) > limit {
		snapshot.Clients = infos[:limit]
		snapshot.Truncated = true
	} else {
		snapshot.Clients = infos
	}
	return snapshot
}

// firstNonEmpty returns the first non-empty value, used to fall back from
// the formal session_id to the legacy client_id key in old Redis records.
func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}
