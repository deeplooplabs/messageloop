package config

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/deeplooplabs/messageloop/internal/log"
	"github.com/deeplooplabs/messageloop/internal/proxy"
	"github.com/deeplooplabs/messageloop/pkg/topics"
)

// CapabilityNames is the closed set of Server API capability names accepted
// under server.api.capabilities. It mirrors internal/authz's
// ClosedCapabilityNames (internal/authz cannot import config, so the two
// lists cannot be merged; TestCapabilityNameCensus in internal/authz pins
// their key sets together).
var CapabilityNames = map[string]struct{}{
	"presence.large_snapshot": {},
	"survey.bypass_gate":      {},
	"history.read":            {},
	"presence.read":           {},
	"channels.list":           {},
	"session.act":             {},
	"user.fanout":             {},
	"subscribe.any":           {},
	"pattern.global":          {},
}

// minAPIAuthTokenChars is the minimum accepted length of one static Server
// API auth token (design D28). The floor keeps the proxy-path credential
// length gate (≥20 characters, G9) from ever rejecting a configured static
// token.
const minAPIAuthTokenChars = 20

// DefaultAuthCacheTTL is used when server.api.auth_cache_ttl
// is omitted: proxy-verified Server API identities are reused for this long
// (design D15 — the revocation upper bound).
const DefaultAuthCacheTTL = "30s"

type Config struct {
	Server    Server         `yaml:"server" json:"server" mapstructure:"server"`
	Transport Transport      `yaml:"transport" json:"transport" mapstructure:"transport"`
	Broker    BrokerConfig   `yaml:"broker" json:"broker" mapstructure:"broker"`
	Cluster   ClusterConfig  `yaml:"cluster" json:"cluster" mapstructure:"cluster"`
	Registry  RegistryConfig `yaml:"registry" json:"registry" mapstructure:"registry"`
	Proxy     []ProxyConfig  `yaml:"proxy" json:"proxy" mapstructure:"proxy"`
}

// ClusterConfig configures distributed control-plane wiring.
type ClusterConfig struct {
	Enabled bool   `yaml:"enabled" json:"enabled" mapstructure:"enabled" env:"MESSAGELOOP_CLUSTER_ENABLED"`
	NodeID  string `yaml:"node_id" json:"node_id" mapstructure:"node_id" env:"MESSAGELOOP_CLUSTER_NODE_ID"`
	Backend string `yaml:"backend" json:"backend" mapstructure:"backend" env:"MESSAGELOOP_CLUSTER_BACKEND"`
	// ResumeWindow is the detached retention window (S1M-10, design §3.2
	// detached 保留期): a session left Detached is deregistered (release + hub
	// removal) after this long. Duration string; omitted → the runtime default
	// (10m); explicit values must parse and be non-negative. 0 disables the
	// detached retention timer entirely — with no TTL on session leases
	// nothing else times a detached handover out, which matches today's
	// semantics where a Detached session is always resolved synchronously by
	// the local resume (reattach or explicit close).
	ResumeWindow string `yaml:"resume_window" json:"resume_window" mapstructure:"resume_window" env:"MESSAGELOOP_CLUSTER_RESUME_WINDOW"`
	// NodeLeaseTTL is the node lease liveness horizon (S1M-11, design §3.3
	// 检测): peers judge a silent incarnation departed after this long, and a
	// directory error must have aged past it before OnLeave cleanup may fire
	// (the stable window). Duration string; omitted → the runtime default
	// (20s); explicit values must parse and be positive. The renewal period
	// derives from it (TTL/4).
	NodeLeaseTTL string `yaml:"node_lease_ttl" json:"node_lease_ttl" mapstructure:"node_lease_ttl" env:"MESSAGELOOP_CLUSTER_NODE_LEASE_TTL"`
	// MembershipInterval is the base period of the node-lease SCAN that
	// drives the OnLeave detection (S1M-11); each tick is jittered ±20%.
	// Duration string; omitted → the runtime default (2s); explicit values
	// must parse and be positive.
	MembershipInterval string `yaml:"membership_interval" json:"membership_interval" mapstructure:"membership_interval" env:"MESSAGELOOP_CLUSTER_MEMBERSHIP_INTERVAL"`
	// ReconcileInterval is the period of the projection republish and the
	// node self-audit (S1M-11, design §3.2 自审). Duration string; omitted →
	// the runtime default (30s); explicit values must parse and be positive.
	ReconcileInterval string `yaml:"reconcile_interval" json:"reconcile_interval" mapstructure:"reconcile_interval" env:"MESSAGELOOP_CLUSTER_RECONCILE_INTERVAL"`
	// PresenceGrace is the phase-2 boundary of the three-phase death cleanup
	// (S1M-11, design §3.2:207): T0 + presence_grace is when a dead
	// incarnation's presence is removed and synthetic leaves emitted, so
	// sessions recovered elsewhere inside the grace never observe a leave.
	// Duration string; omitted → the runtime default (60s); explicit values
	// must parse and be positive.
	PresenceGrace string `yaml:"presence_grace" json:"presence_grace" mapstructure:"presence_grace" env:"MESSAGELOOP_CLUSTER_PRESENCE_GRACE"`
	// OffsetFlushInterval is the periodic flush period of the per-session
	// offsets HASH (S1M-13, design §3.2:243 / §3.7): once per interval the
	// node pipelines HSET+PEXPIRE for every session whose Max Written
	// offsets changed since the last flush. Duration string; omitted → the
	// runtime default (60s); explicit values must parse and be
	// non-negative. 0 disables ONLY the periodic flush — the detach-time
	// write stays (a 0 deployment's intent is to shed the periodic Redis
	// load, not to remove the offsets' only persistence point).
	OffsetFlushInterval string `yaml:"offset_flush_interval" json:"offset_flush_interval" mapstructure:"offset_flush_interval" env:"MESSAGELOOP_CLUSTER_OFFSET_FLUSH_INTERVAL"`
	// ProjectionFlushInterval is the period of the shared channel projection
	// batch flush (S1M-18, design §3.4:353): per-subscription adjustments
	// accumulate into a node-local dirty set and are flushed once per
	// interval as one pipeline, so GetChannels counts lag at most one
	// interval. Duration string; omitted → the runtime default (1s); explicit
	// values must parse and be non-negative. 0 disables the batch flush and
	// falls back to one round trip per subscription adjustment (the test /
	// direct-mode escape hatch).
	ProjectionFlushInterval string `yaml:"projection_flush_interval" json:"projection_flush_interval" mapstructure:"projection_flush_interval" env:"MESSAGELOOP_CLUSTER_PROJECTION_FLUSH_INTERVAL"`
	// LeaveRate caps the synthetic presence leaves of the cleanup phase 2
	// (S1M-11), per second. Omitted → the runtime default (2000); explicit
	// values must be non-negative (0 applies the default).
	LeaveRate int `yaml:"leave_rate" json:"leave_rate" mapstructure:"leave_rate" env:"MESSAGELOOP_CLUSTER_LEAVE_RATE"`
	// TakeoverTimeout is the command-bus budget of the takeover command
	// family (S1M-14, design §3.3 resume: cluster.takeover_timeout): a dead
	// owner's takeover fails in this budget instead of hanging the full
	// generic command timeout. Duration string; omitted → the bus default
	// (2s); explicit values must parse and be positive.
	TakeoverTimeout string `yaml:"takeover_timeout" json:"takeover_timeout" mapstructure:"takeover_timeout" env:"MESSAGELOOP_CLUSTER_TAKEOVER_TIMEOUT"`
	// MaxConcurrentResumes is the per-node resume concurrency ceiling
	// (S1M-14, design §3.3 resume: cluster.max_concurrent_resumes): it spans
	// from the resume lease read to the completion of subscription recovery.
	// Over-limit resumes are refused with Redirect{SERVER_BUSY} + 3515
	// before any cluster state is touched. Omitted → the runtime default
	// (2000); explicit values must be non-negative (0 applies the default).
	MaxConcurrentResumes int `yaml:"max_concurrent_resumes" json:"max_concurrent_resumes" mapstructure:"max_concurrent_resumes" env:"MESSAGELOOP_CLUSTER_MAX_CONCURRENT_RESUMES"`
	// ResumeReplayRate is the node-level shared rate budget (items/s) of all
	// history replays (S1M-14, design §3.3 resume: cluster.resume_replay_rate).
	// Replays that cannot get budget block inside their own resume slot.
	// Omitted → the runtime default (50000); explicit values must be
	// non-negative (0 applies the default).
	ResumeReplayRate int `yaml:"resume_replay_rate" json:"resume_replay_rate" mapstructure:"resume_replay_rate" env:"MESSAGELOOP_CLUSTER_RESUME_REPLAY_RATE"`
	// CellID is cluster.cell_id (S1M-19, design §3.6:435): this process's
	// cell identity — echoed to clients on Connected and compared against the
	// resume echo and the cluster.cells entries. Omitted → DefaultCellID
	// ("default").
	CellID string `yaml:"cell_id" json:"cell_id" mapstructure:"cell_id" env:"MESSAGELOOP_CLUSTER_CELL_ID"`
	// Cells is cluster.cells (S1M-19, design §3.6:436): the deployment's
	// cell routing table, one entry per cell. Empty (the default) disables
	// cell routing entirely — both session-plane routing checkpoints pass
	// through and behavior matches the pre-S1M-19 server (the rollback
	// invariant, design §3.6:696).
	Cells []CellConfig `yaml:"cells" json:"cells" mapstructure:"cells"`
	// HMACKey is the inline HMAC-SHA256 key for the cluster command bus
	// (at least 32 bytes). Exactly one of HMACKey / HMACKeyFile must be set
	// when the cluster is enabled. The key never enters Redis, logs, or
	// metrics labels.
	HMACKey string `yaml:"hmac_key" json:"hmac_key" mapstructure:"hmac_key" env:"MESSAGELOOP_CLUSTER_HMAC_KEY"`
	// HMACKeyFile points to a file holding the HMAC key; a single trailing
	// newline is trimmed when the file is read at startup.
	HMACKeyFile string `yaml:"hmac_key_file" json:"hmac_key_file" mapstructure:"hmac_key_file" env:"MESSAGELOOP_CLUSTER_HMAC_KEY_FILE"`
}

// DefaultCellID is the cluster.cell_id default (S1M-19, design §3.6:435):
// deployments that do not name their cell serve the identity "default", and
// clients resuming a session from such a deployment echo "default".
const DefaultCellID = "default"

// CellConfig is one cluster.cells entry (S1M-19, design §3.6:436): one cell
// of the deployment, the namespaces it owns, and its per-transport client
// listener addresses. The namespace globs use the ns-glob dialect of
// MatchNamespaceGlob (see there) — namespaces are flat identifiers
// (topics.ValidateNamespace), not hierarchical channels, so the topic
// matcher's segment wildcards do not apply.
type CellConfig struct {
	// CellID is the cell's identity. Required and unique within the table.
	CellID string `yaml:"cell_id" json:"cell_id" mapstructure:"cell_id"`
	// Namespaces lists the namespace globs this cell owns. At least one.
	Namespaces []string `yaml:"namespaces" json:"namespaces" mapstructure:"namespaces"`
	// Endpoints carries the cell's client listener addresses by transport.
	// Sub-keys may be omitted: a Redirect for a transport without a
	// configured address carries no endpoint (the client retries its own
	// entry point).
	Endpoints CellEndpointsConfig `yaml:"endpoints" json:"endpoints" mapstructure:"endpoints"`
}

// CellEndpointsConfig is one cell entry's per-transport client addresses
// (cluster.cells[].endpoints, S1M-19). The keys mirror the transport.* block
// (websocket, grpc, quic, kcp); EndpointForProtocol maps the session plane's
// protocol labels onto them.
type CellEndpointsConfig struct {
	WebSocket string `yaml:"websocket" json:"websocket" mapstructure:"websocket"`
	GRPC      string `yaml:"grpc" json:"grpc" mapstructure:"grpc"`
	QUIC      string `yaml:"quic" json:"quic" mapstructure:"quic"`
	KCP       string `yaml:"kcp" json:"kcp" mapstructure:"kcp"`
}

// ResolveCellID returns the configured cell identity, DefaultCellID when the
// key is omitted or blank (S1M-19, design §3.6:435).
func (c ClusterConfig) ResolveCellID() string {
	if strings.TrimSpace(c.CellID) == "" {
		return DefaultCellID
	}
	return c.CellID
}

// EndpointForProtocol returns the entry's client address for the connection's
// transport protocol label ("ws", "grpc", "quic", or "kcp" — the labels the
// transport packages pass to session.WithProtocol). Unknown labels fall back
// to the WebSocket endpoint, mirroring metrics.MetricsTransportLabel; an
// empty address means the entry configures no endpoint for that transport.
func (e CellEndpointsConfig) EndpointForProtocol(protocol string) string {
	switch protocol {
	case "grpc":
		return e.GRPC
	case "quic":
		return e.QUIC
	case "kcp":
		return e.KCP
	default:
		return e.WebSocket
	}
}

// MatchNamespaceGlob reports whether the cluster.cells namespace glob matches
// the namespace identifier ns (S1M-19). The dialect is the one design §3.6
// needs over flat namespace identifiers ([a-z0-9-], topics.ValidateNamespace)
// and deliberately NOT the pkg/topics segment matcher — a namespace is a
// single segment, so "*" as a whole glob is the only wildcard that matcher
// could express and prefix forms like "team-*" would be literal. The dialect:
//
//   - "*" matches every namespace;
//   - "prefix*" matches every namespace with that literal prefix (the prefix
//     itself may end with "-", e.g. "team-*" matches "team-alpha");
//   - anything else is an exact match against the identifier.
func MatchNamespaceGlob(glob, ns string) bool {
	if glob == "*" {
		return true
	}
	if prefix, star := strings.CutSuffix(glob, "*"); star {
		return strings.HasPrefix(ns, prefix)
	}
	return glob == ns
}

// NamespaceGlobsOverlap reports whether two namespace globs' matched sets
// intersect (S1M-19). It is the pairwise invariant check behind
// validateCells: the exact/prefix cases test set containment through the
// prefix relation, and two prefix globs intersect exactly when one prefix
// extends the other.
func NamespaceGlobsOverlap(a, b string) bool {
	if a == "*" || b == "*" {
		return true
	}
	pa, aStar := strings.CutSuffix(a, "*")
	pb, bStar := strings.CutSuffix(b, "*")
	switch {
	case aStar && bStar:
		return strings.HasPrefix(pa, pb) || strings.HasPrefix(pb, pa)
	case aStar:
		return strings.HasPrefix(b, pa)
	case bStar:
		return strings.HasPrefix(a, pb)
	default:
		return a == b
	}
}

// validateNamespaceGlob checks one cluster.cells namespaces entry against the
// MatchNamespaceGlob dialect: a bare "*" (match-all), a namespace identifier
// (exact), or a namespace-identifier prefix followed by one trailing "*".
// Anything else — including "**" and embedded stars like "a*b" — can never
// match a valid namespace identifier and is rejected so the operator sees the
// mistake at startup instead of silent no-matches.
func validateNamespaceGlob(glob string) error {
	if glob == "" {
		return fmt.Errorf("empty glob")
	}
	if glob == "*" {
		return nil
	}
	if prefix, star := strings.CutSuffix(glob, "*"); star {
		if prefix == "" {
			return fmt.Errorf(`bare "**" is not a namespace glob (use "*")`)
		}
		if prefix[0] == '-' {
			return fmt.Errorf("prefix %q must not start with '-'", prefix)
		}
		for i := 0; i < len(prefix); i++ {
			c := prefix[i]
			if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
				return fmt.Errorf("prefix %q contains %q outside [a-z0-9-]", prefix, string(c))
			}
		}
		return nil
	}
	if err := topics.ValidateNamespace(glob); err != nil {
		return fmt.Errorf("neither a namespace identifier nor a prefix glob: %w", err)
	}
	return nil
}

// validateCells checks the cluster.cells table (S1M-19, design §3.6:399):
// the per-entry shape (cell_id present and unique, at least one namespace
// glob in dialect, endpoint addresses host:port) plus the invariant that one
// namespace belongs to exactly one cell — cross-cell glob overlap would split
// a namespace's sessions and resumes across cells, so it is rejected. Globs
// within one entry overlap freely (redundant but harmless). The one case the
// invariant cannot verify — this process's own cell id being absent from the
// table — is a startup WARNING, not a rejection (cross-process consistency is
// unverifiable; the cmd/server warning covers it).
func (c ClusterConfig) validateCells() error {
	if len(c.Cells) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(c.Cells))
	for i, entry := range c.Cells {
		prefix := fmt.Sprintf("cluster.cells[%d]", i)
		if strings.TrimSpace(entry.CellID) == "" {
			return fmt.Errorf("%s.cell_id is required", prefix)
		}
		if _, dup := seen[entry.CellID]; dup {
			return fmt.Errorf("%s: duplicate cell_id %q", prefix, entry.CellID)
		}
		seen[entry.CellID] = struct{}{}
		if len(entry.Namespaces) == 0 {
			return fmt.Errorf("%s.namespaces must list at least one glob", prefix)
		}
		for j, glob := range entry.Namespaces {
			if err := validateNamespaceGlob(glob); err != nil {
				return fmt.Errorf("%s.namespaces[%d]: %w", prefix, j, err)
			}
		}
		for key, addr := range map[string]string{
			"endpoints.websocket": entry.Endpoints.WebSocket,
			"endpoints.grpc":      entry.Endpoints.GRPC,
			"endpoints.quic":      entry.Endpoints.QUIC,
			"endpoints.kcp":       entry.Endpoints.KCP,
		} {
			if addr == "" {
				continue
			}
			if _, _, err := net.SplitHostPort(addr); err != nil {
				return fmt.Errorf("%s.%s %q must be host:port: %w", prefix, key, addr, err)
			}
		}
	}
	// The invariant: a namespace must belong to exactly one cell. Globs are
	// already in dialect (above), so the pairwise set-intersection test is
	// NamespaceGlobsOverlap. Same-entry pairs are skipped — one cell claiming
	// a namespace two ways is redundant, not a split.
	for i := 0; i < len(c.Cells); i++ {
		for j := i + 1; j < len(c.Cells); j++ {
			a, b := c.Cells[i], c.Cells[j]
			if a.CellID == b.CellID {
				continue // duplicates are rejected above; defensive
			}
			for _, ga := range a.Namespaces {
				for _, gb := range b.Namespaces {
					if NamespaceGlobsOverlap(ga, gb) {
						return fmt.Errorf(
							"cluster.cells: cell %q (glob %q) and cell %q (glob %q) overlap: a namespace must belong to exactly one cell (design §3.6:399)",
							a.CellID, ga, b.CellID, gb)
					}
				}
			}
		}
	}
	return nil
}

// minClusterHMACKeyBytes is the minimum accepted length of the cluster
// command-bus HMAC key.
const minClusterHMACKeyBytes = 32

// ResolveHMACKey returns the cluster command-bus HMAC key bytes from
// HMACKey or HMACKeyFile. A key file's single trailing newline (LF or CRLF)
// is trimmed. It fails when no key is configured, the file cannot be read,
// or the resolved key is shorter than 32 bytes — the process must refuse to
// start rather than run an unprotected command bus.
func (c ClusterConfig) ResolveHMACKey() ([]byte, error) {
	if c.HMACKey != "" && c.HMACKeyFile != "" {
		return nil, fmt.Errorf("only one of hmac_key or hmac_key_file may be set")
	}
	var key []byte
	switch {
	case c.HMACKey != "":
		key = []byte(c.HMACKey)
	case c.HMACKeyFile != "":
		data, err := os.ReadFile(c.HMACKeyFile)
		if err != nil {
			return nil, fmt.Errorf("read cluster.hmac_key_file: %w", err)
		}
		key = bytes.TrimSuffix(data, []byte("\n"))
		key = bytes.TrimSuffix(key, []byte("\r"))
	default:
		return nil, fmt.Errorf("cluster.hmac_key is required when cluster is enabled (or set cluster.hmac_key_file)")
	}
	if len(key) < minClusterHMACKeyBytes {
		return nil, fmt.Errorf("cluster hmac key must be at least 32 bytes")
	}
	return key, nil
}

type Server struct {
	Http        HttpServer `yaml:"http" json:"http" mapstructure:"http"`
	API         ServerAPI  `yaml:"api" json:"api" mapstructure:"api"`
	Heartbeat   Heartbeat  `yaml:"heartbeat" json:"heartbeat" mapstructure:"heartbeat"`
	RPCTimeout  string     `yaml:"rpc_timeout" json:"rpc_timeout" mapstructure:"rpc_timeout" env:"MESSAGELOOP_SERVER_RPC_TIMEOUT"` // default: "30s"
	Limits      Limits     `yaml:"limits" json:"limits" mapstructure:"limits"`
	RequireAuth bool       `yaml:"require_auth" json:"require_auth" mapstructure:"require_auth" env:"MESSAGELOOP_SERVER_REQUIRE_AUTH"` // Reject connections with empty token
	// Namespace is the static namespace fallback for sessions whose auth
	// proxy does not return one (proxy.UserInfo.namespace). Multi-tenant
	// isolation is enforced at the session boundary: every client-visible
	// channel must live under the session's namespace ("ns:topic"). When
	// require_auth is disabled there is no auth proxy to supply a namespace,
	// so a non-empty server.namespace is required.
	Namespace string   `yaml:"namespace" json:"namespace" mapstructure:"namespace" env:"MESSAGELOOP_SERVER_NAMESPACE"`
	Presence  Presence `yaml:"presence" json:"presence" mapstructure:"presence"`
	// Authorizer is the single authorization table (PR-KA-A4 §6): pattern →
	// allow lists / deny_all / Effects. It replaces the old server.acl and
	// server.channels blocks.
	Authorizer AuthorizerConfig `yaml:"authorizer" json:"authorizer" mapstructure:"authorizer"`
	// Broadcast configures broadcast delivery batching. Batching is ON by
	// default (S1M-18, design §3.4:351): a nil block constructs the batcher
	// with the documented defaults, and channels with at least
	// min_subscribers local subscribers batch their publications into one
	// multi-message frame per flush window; a channel policy
	// (server.authorizer effects batching) overrides per pattern. An explicit
	// `enabled: false` disables batching entirely: the batcher is not
	// constructed and every publication fans out immediately, one frame per
	// subscriber.
	Broadcast *BatchingConfig `yaml:"broadcast" json:"broadcast" mapstructure:"broadcast"`
	// PresenceBatching configures optional presence (join/leave) batching
	// (S1M-22, design §3.4:354). Default OFF: a nil block means every
	// presence event fans out one frame per event per subscriber, exactly as
	// before the feature existed. A non-nil block turns batching on with the
	// documented defaults for the keys it omits — there is no nested enabled
	// key: omitting the whole block is the off switch. A channel policy
	// (server.authorizer effects presence_batching) overrides per pattern.
	PresenceBatching *PresenceBatchingConfig `yaml:"presence_batching" json:"presence_batching" mapstructure:"presence_batching"`
	// Shutdown configures the SIGTERM drain protocol (S1M-15, design §3.3
	// 排空): readiness 0 → listeners closed → Redirect{DRAIN}+3516 per
	// session → drain_window wait → DrainAll(3516) fallback → the existing
	// cluster shutdown. Validate enforces drain_window + 10s ≤ the process
	// shutdown budget so the drain can never be cut off by the supervisor's
	// termination grace period.
	Shutdown ShutdownConfig `yaml:"shutdown" json:"shutdown" mapstructure:"shutdown"`
	// ACL and Channels are removed in PR-KA-A4 (KD-K31: no compatibility
	// period). The fields stay declared so YAML still parses and Validate can
	// reject them explicitly — nothing else may read them.
	ACL      ACLConfig     `yaml:"acl" json:"acl" mapstructure:"acl"`
	Channels ChannelConfig `yaml:"channels" json:"channels" mapstructure:"channels"`
}

// ShutdownConfig configures the SIGTERM drain protocol (S1M-15, design §3.3
// 排空).
type ShutdownConfig struct {
	// DrainWindow is server.shutdown.drain_window: the per-session
	// Redirect{DRAIN} retry_after ceiling AND how long the node waits for
	// connections to close before the DrainAll(3516) fallback (design §3.3
	// step 3). Empty means the DefaultShutdownDrainWindow default; Validate
	// requires drain_window + ShutdownDrainValidationHeadroom to stay within
	// ProcessShutdownBudget so the drain always fits the termination grace.
	DrainWindow string `yaml:"drain_window" json:"drain_window" mapstructure:"drain_window" env:"MESSAGELOOP_SERVER_SHUTDOWN_DRAIN_WINDOW"`
}

// S1M-15 drain constants (design §3.3:304-313, :440, :716). They live in the
// config package so the Validate rule and cmd/server's igniti drain-func
// budget read one source and cannot drift.
const (
	// DefaultShutdownDrainWindow is the server.shutdown.drain_window default:
	// the retry_after ceiling and the connection-close wait of the drain.
	DefaultShutdownDrainWindow = 10 * time.Second
	// ShutdownDrainCloseGrace is the extra wait after drain_window before the
	// DrainAll fallback fires (step 3: "等待 drain_window + 5 s 让连接关闭").
	ShutdownDrainCloseGrace = 5 * time.Second
	// ShutdownDrainValidationHeadroom is the slack the Validate rule adds on
	// top of drain_window (design :716: "drain_window + 10 s 必须不超过进程
	// 的关闭预算"): the 5s close grace plus ~5s for the existing cluster
	// shutdown that runs after the drain.
	ShutdownDrainValidationHeadroom = 10 * time.Second
	// ProcessShutdownBudget is the drain-func budget cmd/server passes to
	// igniti.WithDrainFuncTimeout: it must cover the drain's steps 1-3
	// (readiness flip + listener close, Redirect{DRAIN}+3516, drain_window +
	// close grace + DrainAll fallback). The node shutdown and the registry
	// closers run afterwards under their own budgets (10s shutdown timeout,
	// 5s close timeout), so the end-to-end worst case is 30s+10s+5s = 45s.
	// Validate rejects a server.shutdown.drain_window whose drain would not
	// fit inside the drain-func budget.
	ProcessShutdownBudget = 30 * time.Second
)

// Presence is the process-wide presence control-plane switch.
// It is not a channel policy (those stay under server.channels).
type Presence struct {
	// ClusterEmit is removed in PR-KA-B2: occupancy always crosses nodes
	// over the LiveBus (exact channels + compiled Interest), so the old
	// dual-path switch is gone. The field stays declared so YAML still
	// parses and Validate can reject it; nothing may read it.
	ClusterEmit *bool `yaml:"cluster_emit" json:"cluster_emit" mapstructure:"cluster_emit"`
}

// ChannelConfig is the removed server.channels block (PR-KA-A4 / KD-K31: no
// compatibility period). It exists only so Validate can reject YAML that
// still spells it; nothing may read it.
type ChannelConfig struct {
	Default  ChannelPolicySpec   `yaml:"default" json:"default" mapstructure:"default"`
	Policies []ChannelPolicyRule `yaml:"policies" json:"policies" mapstructure:"policies"`
}

// AuthorizerConfig is the single authorization table (PR-KA-A4 §6): a default
// Effects spec plus rules in table order. A zero AuthorizerConfig is valid:
// no rules, default Effects = DefaultChannelPolicy() (subscribe/publish open,
// survey off).
type AuthorizerConfig struct {
	Default ChannelPolicySpec `yaml:"default" json:"default" mapstructure:"default"`
	Rules   []AuthorizerRule  `yaml:"rules" json:"rules" mapstructure:"rules"`
}

// AuthorizerRule is one row of the authorizer table. Pattern uses the
// subscription key language (`*` single segment, `**` only as the final
// segment; the literal prefix must not be empty). A nil allow list does not
// constrain the action; an empty list denies it; "*" allows any
// authenticated user. deny_all denies every action on the pattern.
type AuthorizerRule struct {
	Pattern           string   `yaml:"pattern" json:"pattern" mapstructure:"pattern"`
	DenyAll           bool     `yaml:"deny_all" json:"deny_all" mapstructure:"deny_all"`
	AllowSubscribe    []string `yaml:"allow_subscribe" json:"allow_subscribe" mapstructure:"allow_subscribe"`
	AllowPublish      []string `yaml:"allow_publish" json:"allow_publish" mapstructure:"allow_publish"`
	AllowSurvey       []string `yaml:"allow_survey" json:"allow_survey" mapstructure:"allow_survey"`
	ChannelPolicySpec `yaml:",inline" mapstructure:",squash"`
}

// ChannelPolicyRule is one policy rule: every rule whose pattern matches a
// channel contributes its Effects, in table order (later overrides earlier,
// PR-KA-A4 §5.5 — not first-match).
type ChannelPolicyRule struct {
	Pattern           string `yaml:"pattern" json:"pattern" mapstructure:"pattern"`
	ChannelPolicySpec `yaml:",inline" mapstructure:",squash"`
}

// ChannelPolicySpec is one policy overlay. Pointer fields mean "not
// overridden" (nil leaves the compiled default untouched). HistoryTTL and
// MaxSurveyTimeout use strings to distinguish "unset" from an explicit "0s".
type ChannelPolicySpec struct {
	History               *bool  `yaml:"history" json:"history" mapstructure:"history"`
	HistorySize           *int   `yaml:"history_size" json:"history_size" mapstructure:"history_size"`
	HistoryTTL            string `yaml:"history_ttl" json:"history_ttl" mapstructure:"history_ttl"`
	Presence              *bool  `yaml:"presence" json:"presence" mapstructure:"presence"`
	Recover               *bool  `yaml:"recover" json:"recover" mapstructure:"recover"`
	Survey                *bool  `yaml:"survey" json:"survey" mapstructure:"survey"`
	TransientOnly         *bool  `yaml:"transient_only" json:"transient_only" mapstructure:"transient_only"`
	RecoverLimit          *int   `yaml:"recover_limit" json:"recover_limit" mapstructure:"recover_limit"`
	MaxSurveySubscribers  *int   `yaml:"max_survey_subscribers" json:"max_survey_subscribers" mapstructure:"max_survey_subscribers"`
	MaxSurveyTimeout      string `yaml:"max_survey_timeout" json:"max_survey_timeout" mapstructure:"max_survey_timeout"`
	LegacyPresenceChannel *bool  `yaml:"legacy_presence_channel" json:"legacy_presence_channel" mapstructure:"legacy_presence_channel"`
	PresenceSnapshotLimit *int   `yaml:"presence_snapshot_limit" json:"presence_snapshot_limit" mapstructure:"presence_snapshot_limit"`
	// Batching overrides the server.broadcast switch for matching channels:
	// true forces batching on (subject to the subscriber threshold), false
	// keeps the channel unbatched even when server.broadcast is enabled.
	// nil inherits the global setting.
	Batching *bool `yaml:"batching" json:"batching" mapstructure:"batching"`
	// PresenceBatching overrides the server.presence_batching switch for
	// matching channels (S1M-22, design §3.4:367/374-376): true turns the
	// channel's presence batching on even when the global block is omitted,
	// false keeps the channel's presence events unbatched even when the
	// global block is present. nil inherits the global setting. Channels
	// with presence: false never emit events, so no batching applies either.
	PresenceBatching *bool `yaml:"presence_batching" json:"presence_batching" mapstructure:"presence_batching"`
}

// ACLConfig is the removed server.acl block (PR-KA-A4 / KD-K31: no
// compatibility period). It exists only so Validate can reject YAML that
// still spells it; nothing may read it.
type ACLConfig struct {
	Rules []ACLRule `yaml:"rules" json:"rules" mapstructure:"rules"`
}

// ACLRule is the removed server.acl rule shape (moved to AuthorizerRule
// under server.authorizer).
type ACLRule struct {
	ChannelPattern string   `yaml:"channel_pattern" json:"channel_pattern" mapstructure:"channel_pattern"`
	AllowSubscribe []string `yaml:"allow_subscribe" json:"allow_subscribe" mapstructure:"allow_subscribe"`
	AllowPublish   []string `yaml:"allow_publish" json:"allow_publish" mapstructure:"allow_publish"`
	AllowSurvey    []string `yaml:"allow_survey" json:"allow_survey" mapstructure:"allow_survey"`
	DenyAll        bool     `yaml:"deny_all" json:"deny_all" mapstructure:"deny_all"`
}

type Limits struct {
	// MaxConnections is the per-node connection ceiling (S1M-04; design
	// §3.5). 0 = unlimited. S1M-14 wires the reject path: connections beyond
	// the ceiling are refused with Redirect{SERVER_BUSY} + 3515.
	MaxConnections            int `yaml:"max_connections" json:"max_connections" mapstructure:"max_connections" env:"MESSAGELOOP_SERVER_LIMITS_MAX_CONNECTIONS"`                                                     // 0 = unlimited
	MaxConnectionsPerUser     int `yaml:"max_connections_per_user" json:"max_connections_per_user" mapstructure:"max_connections_per_user" env:"MESSAGELOOP_SERVER_LIMITS_MAX_CONNECTIONS_PER_USER"`                 // 0 = unlimited
	MaxSubscriptionsPerClient int `yaml:"max_subscriptions_per_client" json:"max_subscriptions_per_client" mapstructure:"max_subscriptions_per_client" env:"MESSAGELOOP_SERVER_LIMITS_MAX_SUBSCRIPTIONS_PER_CLIENT"` // 0 = unlimited
	MaxPublishesPerSecond     int `yaml:"max_publishes_per_second" json:"max_publishes_per_second" mapstructure:"max_publishes_per_second" env:"MESSAGELOOP_SERVER_LIMITS_MAX_PUBLISHES_PER_SECOND"`                 // 0 = unlimited
	MaxMessageSize            int `yaml:"max_message_size" json:"max_message_size" mapstructure:"max_message_size" env:"MESSAGELOOP_SERVER_LIMITS_MAX_MESSAGE_SIZE"`                                                 // bytes, 0 = default (64KB), applies uniformly to WebSocket, gRPC, QUIC, and KCP transports
	// MaxPendingConnections is the per-node ceiling on connections that
	// completed the transport handshake but have not received Connected yet
	// (S1M-14; design §3.3 准入控制). The field is a pointer so "omitted"
	// (the active 5000 default) stays distinguishable from an explicit 0
	// (= unlimited): all three admission keys share the 0 = unlimited
	// semantics, and the default is deliberately active.
	MaxPendingConnections *int `yaml:"max_pending_connections" json:"max_pending_connections" mapstructure:"max_pending_connections" env:"MESSAGELOOP_SERVER_LIMITS_MAX_PENDING_CONNECTIONS"`
	// MaxConnectsPerSecond is the per-node token-bucket rate for new
	// connections (S1M-14; design §3.3 准入控制). Pointer for the same
	// omitted-vs-explicit-0 reason as MaxPendingConnections.
	MaxConnectsPerSecond *int `yaml:"max_connects_per_second" json:"max_connects_per_second" mapstructure:"max_connects_per_second" env:"MESSAGELOOP_SERVER_LIMITS_MAX_CONNECTS_PER_SECOND"`
}

// Admission-control defaults applied when the pointer keys are omitted
// (S1M-14; design §3.3 准入控制 / §10:814). Both are active by default so a
// stock deployment already sheds connection storms (review P1-12).
const (
	// DefaultMaxPendingConnections is the default max_pending_connections.
	DefaultMaxPendingConnections = 5000
	// DefaultMaxConnectsPerSecond is the default max_connects_per_second.
	DefaultMaxConnectsPerSecond = 1000
)

// EffectiveMaxPendingConnections resolves max_pending_connections: the
// explicit value when set (0 = unlimited), the 5000 default otherwise.
func (l Limits) EffectiveMaxPendingConnections() int {
	if l.MaxPendingConnections == nil {
		return DefaultMaxPendingConnections
	}
	return *l.MaxPendingConnections
}

// EffectiveMaxConnectsPerSecond resolves max_connects_per_second: the
// explicit value when set (0 = unlimited), the 1000 default otherwise.
func (l Limits) EffectiveMaxConnectsPerSecond() int {
	if l.MaxConnectsPerSecond == nil {
		return DefaultMaxConnectsPerSecond
	}
	return *l.MaxConnectsPerSecond
}

// defaultMaxMessageSize mirrors runtime.DefaultMaxMessageSize (internal
// packages cannot import each other's cycle side; config cannot import
// runtime). Validate pins the batching frame budget against it.
const defaultMaxMessageSize = 64 * 1024

// Batching defaults applied by BatchingConfig.Resolve for zero fields.
const (
	DefaultBatchMaxDelay       = 8 * time.Millisecond
	DefaultBatchMaxMessages    = 32
	DefaultBatchMaxBytes       = 16 * 1024
	DefaultBatchMinSubscribers = 256
	DefaultBatchIdleReap       = 30 * time.Second
	// batchFrameInflationFactor is the JSON-wire size safety factor applied
	// to the accumulated raw payload bytes: binary payloads inflate through
	// base64 (~×1.37) plus protojson escaping and envelope overhead. The
	// Validate gate (2 × max_batch_bytes ≤ effective max_message_size) keeps
	// a full batch under the outbound frame cap for every wire encoding.
	batchFrameInflationFactor = 2
	// minBatchMaxBytes and maxBatchMaxDelay bound sane batching parameters.
	minBatchMaxBytes = 1024
	maxBatchMaxDelay = 500 * time.Millisecond
)

// BatchingConfig is the server.broadcast block. Batching is on by default
// (S1M-18, design §3.4:351): a nil block means the documented defaults, and
// zero fields take the documented defaults at Resolve time. Only an explicit
// `enabled: false` turns batching off.
type BatchingConfig struct {
	// Enabled is the batching switch (S1M-18): nil (omitted) keeps the
	// default ON, an explicit false disables batching entirely (the batcher
	// is not constructed; every publication fans out immediately). When
	// batching is off the remaining keys still parse and validate — they
	// stand as static documentation of the (inactive) batching parameters.
	Enabled *bool `yaml:"enabled" json:"enabled" mapstructure:"enabled" env:"MESSAGELOOP_SERVER_BROADCAST_ENABLED"`
	// MaxDelay is the collection window: a buffered publication waits at
	// most this long before its batch is flushed. Duration string;
	// default 8ms, must be in (0, 500ms].
	MaxDelay string `yaml:"max_delay" json:"max_delay" mapstructure:"max_delay"`
	// MaxMessages caps the batch size in publications; default 32, must be ≥ 2.
	MaxMessages int `yaml:"max_messages" json:"max_messages" mapstructure:"max_messages"`
	// MaxBatchBytes caps the accumulated raw payload bytes per batch;
	// default 16KiB, must be ≥ 1KiB. A single publication larger than the
	// budget bypasses the buffer (sent unbatched, after draining any pending
	// messages to preserve order).
	MaxBatchBytes int `yaml:"max_batch_bytes" json:"max_batch_bytes" mapstructure:"max_batch_bytes"`
	// MinSubscribers is the activation threshold: a channel batches only
	// while its local subscriber count is at or above this. Below it the
	// publication goes out immediately (small channels pay no added
	// latency). Default 256.
	MinSubscribers int `yaml:"min_subscribers" json:"min_subscribers" mapstructure:"min_subscribers"`
	// IdleReap is how long an idle channel accumulator (no publications)
	// stays allocated before it is reaped. Duration string; default 30s.
	IdleReap string `yaml:"idle_reap" json:"idle_reap" mapstructure:"idle_reap"`
}

// BatchingSettings is the resolved form of BatchingConfig: durations parsed,
// defaults applied. Produced by Resolve after config.Validate has rejected
// invalid values.
type BatchingSettings struct {
	MaxDelay       time.Duration
	MaxMessages    int
	MaxBatchBytes  int
	MinSubscribers int
	IdleReap       time.Duration
}

// EffectiveMaxMessageSize returns server.limits.max_message_size with the
// 64KB default applied (the value every outbound frame is capped at).
func (c *Config) EffectiveMaxMessageSize() int {
	if c.Server.Limits.MaxMessageSize > 0 {
		return c.Server.Limits.MaxMessageSize
	}
	return defaultMaxMessageSize
}

// Resolve parses duration strings and applies defaults. It returns an error
// for values config.Validate would have rejected; callers before Validate
// (NewNode) log and fall back to the zero-value disabled state instead of
// failing startup.
func (b *BatchingConfig) Resolve() (BatchingSettings, error) {
	s := BatchingSettings{
		MaxDelay:       DefaultBatchMaxDelay,
		MaxMessages:    DefaultBatchMaxMessages,
		MaxBatchBytes:  DefaultBatchMaxBytes,
		MinSubscribers: DefaultBatchMinSubscribers,
		IdleReap:       DefaultBatchIdleReap,
	}
	if b.MaxDelay != "" {
		d, err := time.ParseDuration(b.MaxDelay)
		if err != nil {
			return s, fmt.Errorf("invalid duration for broadcast.batching.max_delay: %w", err)
		}
		s.MaxDelay = d
	}
	if b.IdleReap != "" {
		d, err := time.ParseDuration(b.IdleReap)
		if err != nil {
			return s, fmt.Errorf("invalid duration for broadcast.batching.idle_reap: %w", err)
		}
		s.IdleReap = d
	}
	if b.MaxMessages > 0 {
		s.MaxMessages = b.MaxMessages
	}
	if b.MaxBatchBytes > 0 {
		s.MaxBatchBytes = b.MaxBatchBytes
	}
	if b.MinSubscribers > 0 {
		s.MinSubscribers = b.MinSubscribers
	}
	if s.MaxDelay <= 0 || s.MaxDelay > maxBatchMaxDelay {
		return s, fmt.Errorf("broadcast.batching.max_delay must be in (0, %s], got %s", maxBatchMaxDelay, s.MaxDelay)
	}
	if s.MaxMessages < 2 {
		return s, fmt.Errorf("broadcast.batching.max_messages must be >= 2, got %d", s.MaxMessages)
	}
	if s.MaxBatchBytes < minBatchMaxBytes {
		return s, fmt.Errorf("broadcast.batching.max_batch_bytes must be >= %d, got %d", minBatchMaxBytes, s.MaxBatchBytes)
	}
	return s, nil
}

// Presence batching defaults applied by PresenceBatchingConfig.Resolve for
// zero fields (S1M-22, design §3.4:354). The idle-reap TTL is deliberately
// NOT a config key (the design's 全局开关三键: max_delay / max_events /
// max_batch_bytes only) — the 30s reaper rides the settings as a fixed
// default so the accumulator can read it from the same struct.
const (
	// DefaultPresenceBatchMaxDelay: 100 ms → every subscriber's presence
	// frame rate is capped at the window's reciprocal (≤10 frames/s), the
	// arithmetic the design's capacity rows assume.
	DefaultPresenceBatchMaxDelay  = 100 * time.Millisecond
	DefaultPresenceBatchMaxEvents = 64
	DefaultPresenceBatchMaxBytes  = 16 * 1024
	// DefaultPresenceBatchIdleReap mirrors the broadcast batching reaper.
	DefaultPresenceBatchIdleReap = 30 * time.Second
	// maxPresenceBatchMaxDelay bounds the added display latency: the design
	// allows windows up to 1s (larger than broadcast's 500ms because the
	// 100k-room capacity row recommends ≥700ms windows).
	maxPresenceBatchMaxDelay = time.Second
	// minPresenceBatchMaxBytes mirrors the broadcast floor.
	minPresenceBatchMaxBytes = 1024
)

// PresenceBatchingConfig is the server.presence_batching block (S1M-22,
// design §3.4:354). Default OFF: nil = disabled. A non-nil block enables
// presence batching; zero fields take the documented defaults at Resolve
// time. Unlike server.broadcast there is no nested enabled key — the block's
// presence is the switch.
type PresenceBatchingConfig struct {
	// MaxDelay is the collection window: a buffered presence event waits at
	// most this long before its batch is flushed. Duration string; default
	// 100ms, must be in (0, 1s] (each subscriber's frame rate ≤ the window's
	// reciprocal).
	MaxDelay string `yaml:"max_delay" json:"max_delay" mapstructure:"max_delay" env:"MESSAGELOOP_SERVER_PRESENCE_BATCHING_MAX_DELAY"`
	// MaxEvents caps the batch size in presence events; default 64, must be ≥ 2.
	MaxEvents int `yaml:"max_events" json:"max_events" mapstructure:"max_events" env:"MESSAGELOOP_SERVER_PRESENCE_BATCHING_MAX_EVENTS"`
	// MaxBatchBytes caps the accumulated per-event proto bytes per batch;
	// default 16KiB, must be ≥ 1KiB. A single event larger than the budget
	// bypasses the buffer (sent unbatched) — it could never fit against the
	// byte cap and would block the producer forever.
	MaxBatchBytes int `yaml:"max_batch_bytes" json:"max_batch_bytes" mapstructure:"max_batch_bytes" env:"MESSAGELOOP_SERVER_PRESENCE_BATCHING_MAX_BATCH_BYTES"`
}

// PresenceBatchingSettings is the resolved form of PresenceBatchingConfig:
// durations parsed, defaults applied, plus the fixed (non-configurable)
// idle-reap TTL. Produced by Resolve after config.Validate has rejected
// invalid values.
type PresenceBatchingSettings struct {
	MaxDelay      time.Duration
	MaxEvents     int
	MaxBatchBytes int
	IdleReap      time.Duration
}

// Resolve parses duration strings and applies defaults. It returns an error
// for values config.Validate would have rejected; callers before Validate
// (NewNode) log and stay disabled instead of failing startup.
func (b *PresenceBatchingConfig) Resolve() (PresenceBatchingSettings, error) {
	s := PresenceBatchingSettings{
		MaxDelay:      DefaultPresenceBatchMaxDelay,
		MaxEvents:     DefaultPresenceBatchMaxEvents,
		MaxBatchBytes: DefaultPresenceBatchMaxBytes,
		IdleReap:      DefaultPresenceBatchIdleReap,
	}
	if b.MaxDelay != "" {
		d, err := time.ParseDuration(b.MaxDelay)
		if err != nil {
			return s, fmt.Errorf("invalid duration for presence_batching.max_delay: %w", err)
		}
		s.MaxDelay = d
	}
	if b.MaxEvents > 0 {
		s.MaxEvents = b.MaxEvents
	}
	if b.MaxBatchBytes > 0 {
		s.MaxBatchBytes = b.MaxBatchBytes
	}
	if s.MaxDelay <= 0 || s.MaxDelay > maxPresenceBatchMaxDelay {
		return s, fmt.Errorf("presence_batching.max_delay must be in (0, %s], got %s", maxPresenceBatchMaxDelay, s.MaxDelay)
	}
	if s.MaxEvents < 2 {
		return s, fmt.Errorf("presence_batching.max_events must be >= 2, got %d", s.MaxEvents)
	}
	if s.MaxBatchBytes < minPresenceBatchMaxBytes {
		return s, fmt.Errorf("presence_batching.max_batch_bytes must be >= %d, got %d", minPresenceBatchMaxBytes, s.MaxBatchBytes)
	}
	return s, nil
}

type HttpServer struct {
	Addr string `yaml:"addr" json:"addr" mapstructure:"addr" env:"MESSAGELOOP_SERVER_HTTP_ADDR"`
	// AuthToken, when set, requires `Authorization: Bearer <token>` on every
	// admin HTTP endpoint (/health, /metrics). Without it the server is
	// unauthenticated — safe only on a loopback or otherwise private
	// listener; a non-loopback bind without a token logs a startup WARN.
	AuthToken string `yaml:"auth_token" json:"auth_token" mapstructure:"auth_token" env:"MESSAGELOOP_SERVER_HTTP_AUTH_TOKEN"`
}

// ServerAPI configures the server-side gRPC API listener (Server API, the
// APIService surface served on server.api.addr).
type ServerAPI struct {
	Addr string    `yaml:"addr" json:"addr" mapstructure:"addr" env:"MESSAGELOOP_SERVER_API_ADDR"`
	TLS  TLSConfig `yaml:"tls" json:"tls" mapstructure:"tls"`
	// AuthTokens is the static Server API bearer token list (design D28):
	// any match grants the superadmin identity. The list form makes rotation
	// window-free (add new → rolling restart → drop old). Every token must
	// be at least minAPIAuthTokenChars characters (Validate enforces it).
	AuthTokens []string `yaml:"auth_tokens" json:"auth_tokens" mapstructure:"auth_tokens" env:"MESSAGELOOP_SERVER_API_AUTH_TOKENS"`
	// AuthCacheTTL is the positive cache TTL for Server API keys verified
	// through the api_auth-assigned proxy (design D15: the revocation
	// upper bound). Empty → DefaultAuthCacheTTL; Validate rejects
	// unparsable and non-positive values, and the resolver floors at 1s.
	AuthCacheTTL string `yaml:"auth_cache_ttl" json:"auth_cache_ttl" mapstructure:"auth_cache_ttl" env:"MESSAGELOOP_SERVER_API_AUTH_CACHE_TTL"`
	// AllowInsecure explicitly opts out of the mandatory auth_token: the
	// Server API is served without authentication and a WARN is logged at
	// startup. Only for controlled environments. On a non-loopback bind it
	// is a Validate error (G5 fail-closed startup gate).
	AllowInsecure bool `yaml:"allow_insecure" json:"allow_insecure" mapstructure:"allow_insecure" env:"MESSAGELOOP_SERVER_API_ALLOW_INSECURE"`
	// Capabilities is the Server API capability ceiling (PR-KA-A4 §7).
	// Omitted (nil) → DefaultCapabilityCeiling (every closed bit except
	// pattern.global); explicitly empty ([]) → zero bits, locking the Server
	// API data plane. Unknown names are a Validate error.
	Capabilities []string `yaml:"capabilities" json:"capabilities" mapstructure:"capabilities"`
}

type Heartbeat struct {
	IdleTimeout  string `yaml:"idle_timeout" json:"idle_timeout" mapstructure:"idle_timeout" env:"MESSAGELOOP_SERVER_HEARTBEAT_IDLE_TIMEOUT"`     // default: "300s"
	PingInterval string `yaml:"ping_interval" json:"ping_interval" mapstructure:"ping_interval" env:"MESSAGELOOP_SERVER_HEARTBEAT_PING_INTERVAL"` // default: "0s" (no server-initiated ping)
	PingTimeout  string `yaml:"ping_timeout" json:"ping_timeout" mapstructure:"ping_timeout" env:"MESSAGELOOP_SERVER_HEARTBEAT_PING_TIMEOUT"`     // default: ping_interval
}

type Transport struct {
	WebSocket WebSocketTransport `yaml:"websocket" json:"websocket" mapstructure:"websocket"`
	GRPC      GRPCTransport      `yaml:"grpc" json:"grpc" mapstructure:"grpc"`
	QUIC      QUICTransport      `yaml:"quic" json:"quic" mapstructure:"quic"`
	KCP       KCPTransport       `yaml:"kcp" json:"kcp" mapstructure:"kcp"`
}

// TLSConfig is shared by all five TLS-carrying config paths (server.api and
// the four transports), so its env tags carry one alias per path — the first
// variable present in the environment wins. The consistency test in
// cmd/server pins the alias lists against the derived per-path names.
type TLSConfig struct {
	CertFile string `yaml:"cert_file" json:"cert_file" mapstructure:"cert_file" env:"MESSAGELOOP_SERVER_API_TLS_CERT_FILE,MESSAGELOOP_TRANSPORT_WEBSOCKET_TLS_CERT_FILE,MESSAGELOOP_TRANSPORT_GRPC_TLS_CERT_FILE,MESSAGELOOP_TRANSPORT_QUIC_TLS_CERT_FILE,MESSAGELOOP_TRANSPORT_KCP_TLS_CERT_FILE"`
	KeyFile  string `yaml:"key_file" json:"key_file" mapstructure:"key_file" env:"MESSAGELOOP_SERVER_API_TLS_KEY_FILE,MESSAGELOOP_TRANSPORT_WEBSOCKET_TLS_KEY_FILE,MESSAGELOOP_TRANSPORT_GRPC_TLS_KEY_FILE,MESSAGELOOP_TRANSPORT_QUIC_TLS_KEY_FILE,MESSAGELOOP_TRANSPORT_KCP_TLS_KEY_FILE"`
}

type WebSocketTransport struct {
	Addr            string    `yaml:"addr" json:"addr" mapstructure:"addr" env:"MESSAGELOOP_TRANSPORT_WEBSOCKET_ADDR"`
	Path            string    `yaml:"path" json:"path" mapstructure:"path" env:"MESSAGELOOP_TRANSPORT_WEBSOCKET_PATH"`
	ReadTimeout     string    `yaml:"read_timeout" json:"read_timeout" mapstructure:"read_timeout" env:"MESSAGELOOP_TRANSPORT_WEBSOCKET_READ_TIMEOUT"`                     // duration string
	WriteTimeout    string    `yaml:"write_timeout" json:"write_timeout" mapstructure:"write_timeout" env:"MESSAGELOOP_TRANSPORT_WEBSOCKET_WRITE_TIMEOUT"`                 // duration string, e.g. "10s"
	AllowAllOrigins bool      `yaml:"allow_all_origins" json:"allow_all_origins" mapstructure:"allow_all_origins" env:"MESSAGELOOP_TRANSPORT_WEBSOCKET_ALLOW_ALL_ORIGINS"` // Allow any origin (development only)
	AllowedOrigins  []string  `yaml:"allowed_origins" json:"allowed_origins" mapstructure:"allowed_origins" env:"MESSAGELOOP_TRANSPORT_WEBSOCKET_ALLOWED_ORIGINS"`         // Whitelist of allowed origins
	TLS             TLSConfig `yaml:"tls" json:"tls" mapstructure:"tls"`
	Compression     bool      `yaml:"compression" json:"compression" mapstructure:"compression" env:"MESSAGELOOP_TRANSPORT_WEBSOCKET_COMPRESSION"` // Enable permessage-deflate

	// Deprecated: Use AllowAllOrigins instead.
	CheckOrigin bool `yaml:"check_origin" json:"check_origin" mapstructure:"check_origin"`
}

type GRPCTransport struct {
	Addr         string    `yaml:"addr" json:"addr" mapstructure:"addr" env:"MESSAGELOOP_TRANSPORT_GRPC_ADDR"`
	WriteTimeout string    `yaml:"write_timeout" json:"write_timeout" mapstructure:"write_timeout" env:"MESSAGELOOP_TRANSPORT_GRPC_WRITE_TIMEOUT"` // duration string, e.g. "10s"
	TLS          TLSConfig `yaml:"tls" json:"tls" mapstructure:"tls"`
}

// QUICTransport configures the optional QUIC client listener. An empty Addr
// disables the listener. QUIC always requires TLS 1.3: provide cert/key or
// set Insecure to generate an ephemeral self-signed certificate (dev only).
type QUICTransport struct {
	Addr         string    `yaml:"addr" json:"addr" mapstructure:"addr" env:"MESSAGELOOP_TRANSPORT_QUIC_ADDR"`
	WriteTimeout string    `yaml:"write_timeout" json:"write_timeout" mapstructure:"write_timeout" env:"MESSAGELOOP_TRANSPORT_QUIC_WRITE_TIMEOUT"`
	ReadTimeout  string    `yaml:"read_timeout" json:"read_timeout" mapstructure:"read_timeout" env:"MESSAGELOOP_TRANSPORT_QUIC_READ_TIMEOUT"`
	Insecure     bool      `yaml:"insecure" json:"insecure" mapstructure:"insecure" env:"MESSAGELOOP_TRANSPORT_QUIC_INSECURE"`
	TLS          TLSConfig `yaml:"tls" json:"tls" mapstructure:"tls"`
}

// KCPTransport configures the optional KCP client listener (UDP with the
// KCP reliability layer and a TLS overlay; the frame format matches QUIC).
// An empty Addr disables the listener. KCP provides no encryption of its
// own, so TLS is mandatory: provide cert/key or set Insecure to generate an
// ephemeral self-signed certificate (dev only).
type KCPTransport struct {
	Addr         string `yaml:"addr" json:"addr" mapstructure:"addr" env:"MESSAGELOOP_TRANSPORT_KCP_ADDR"`
	WriteTimeout string `yaml:"write_timeout" json:"write_timeout" mapstructure:"write_timeout" env:"MESSAGELOOP_TRANSPORT_KCP_WRITE_TIMEOUT"`
	ReadTimeout  string `yaml:"read_timeout" json:"read_timeout" mapstructure:"read_timeout" env:"MESSAGELOOP_TRANSPORT_KCP_READ_TIMEOUT"`
	// DataShards / ParityShards configure forward error correction (Reed
	// Solomon). 0/0 (the default) disables FEC. Clients must dial with the
	// same shard counts.
	DataShards   int       `yaml:"data_shards" json:"data_shards" mapstructure:"data_shards" env:"MESSAGELOOP_TRANSPORT_KCP_DATA_SHARDS"`
	ParityShards int       `yaml:"parity_shards" json:"parity_shards" mapstructure:"parity_shards" env:"MESSAGELOOP_TRANSPORT_KCP_PARITY_SHARDS"`
	Insecure     bool      `yaml:"insecure" json:"insecure" mapstructure:"insecure" env:"MESSAGELOOP_TRANSPORT_KCP_INSECURE"`
	TLS          TLSConfig `yaml:"tls" json:"tls" mapstructure:"tls"`
}

// ProxyConfig wraps the proxy.ProxyConfig for YAML unmarshaling.
type ProxyConfig struct {
	Name     string `yaml:"name" json:"name" mapstructure:"name"`
	Endpoint string `yaml:"endpoint" json:"endpoint" mapstructure:"endpoint"`
	// Service selects a discovery-based backend (v1.1 PR-B): the registry
	// service name whose healthy instances are resolved at request time.
	// Mutually exclusive with endpoint — exactly one of the two must be set
	// (proxy.ProxyConfig.Validate enforces it when the proxies are wired).
	Service string `yaml:"service" json:"service" mapstructure:"service"`
	// Routing configures instance selection for a service backend
	// (proxy.RoutingConfig semantics); it is ignored for static endpoints.
	Routing proxy.RoutingConfig `yaml:"routing" json:"routing" mapstructure:"routing"`
	// APIAuth assigns this proxy as the Server API key verifier (design
	// G3/D18′): explicit activation instead of glob routing, and exactly one
	// entry may claim it — a second assignment is a Validate error. It stays
	// config-layer only: proxy.ProxyConfig deliberately does not carry it,
	// the Server API auth wiring reads the assignment from here.
	APIAuth bool   `yaml:"api_auth" json:"api_auth" mapstructure:"api_auth"`
	Timeout string `yaml:"timeout" json:"timeout" mapstructure:"timeout"` // duration string
	// AuthTimeout bounds only the $authenticate call (S1M-03): a duration
	// string like timeout. Empty means unconfigured (the proxy layer applies
	// its 5s default).
	AuthTimeout string `yaml:"auth_timeout" json:"auth_timeout" mapstructure:"auth_timeout"`
	// AuthCacheTTL enables the optional auth result cache (S1M-15, design
	// §3.3:326): a duration string; empty/0 means disabled (the default),
	// the proxy layer rejects values above its 60s cap.
	AuthCacheTTL string                 `yaml:"auth_cache_ttl" json:"auth_cache_ttl" mapstructure:"auth_cache_ttl"`
	HTTP         *proxy.HTTPProxyConfig `yaml:"http" json:"http" mapstructure:"http"`
	GRPC         *proxy.GRPCProxyConfig `yaml:"grpc" json:"grpc" mapstructure:"grpc"`
	Routes       []proxy.RouteConfig    `yaml:"routes" json:"routes" mapstructure:"routes"`
}

// envProxyAuthTimeout is the MESSAGELOOP_-prefixed environment override for
// proxy[].auth_timeout (S1M-03), named exactly as the "proxy.auth_timeout"
// entry of EnvConfigKeys (load.go) spells it. The proxy section is a list of
// structs and the env layer cannot merge a value into list ELEMENTS, so
// config resolution consumes the value here directly: one knob that
// overrides every entry's auth_timeout, environment values winning over the
// file as usual.
const envProxyAuthTimeout = "MESSAGELOOP_PROXY_AUTH_TIMEOUT"

// envProxyAuthCacheTTL is the MESSAGELOOP_-prefixed environment override for
// proxy[].auth_cache_ttl (S1M-15), named exactly as the
// "proxy.auth_cache_ttl" entry of EnvConfigKeys spells it. Same
// list-element constraint as auth_timeout: the env layer cannot merge into
// list elements, so config resolution consumes the value directly and it
// overrides every entry's auth_cache_ttl.
const envProxyAuthCacheTTL = "MESSAGELOOP_PROXY_AUTH_CACHE_TTL"

// ToProxyConfig converts the config YAML struct to proxy.ProxyConfig.
// The timeout duration string is parsed here so callers do not need to
// re-parse it.
func (c *ProxyConfig) ToProxyConfig() (*proxy.ProxyConfig, error) {
	pc := &proxy.ProxyConfig{
		Name:     c.Name,
		Endpoint: c.Endpoint,
		Service:  c.Service,
		Routing:  c.Routing,
		HTTP:     c.HTTP,
		GRPC:     c.GRPC,
		Routes:   c.Routes,
	}
	if c.Timeout != "" {
		timeout, err := time.ParseDuration(c.Timeout)
		if err != nil {
			return nil, fmt.Errorf("invalid timeout: %w", err)
		}
		pc.Timeout = timeout
	}
	// auth_timeout (S1M-03): the MESSAGELOOP_PROXY_AUTH_TIMEOUT environment
	// override wins over the file value; otherwise the per-entry string
	// parses like timeout. Zero stays zero — the proxy layer resolves it to
	// DefaultAuthTimeout, and a negative value is rejected by Validate.
	authTimeoutSrc := c.AuthTimeout
	if env := os.Getenv(envProxyAuthTimeout); env != "" {
		authTimeoutSrc = env
	}
	if authTimeoutSrc != "" {
		authTimeout, err := time.ParseDuration(authTimeoutSrc)
		if err != nil {
			return nil, fmt.Errorf("invalid auth_timeout: %w", err)
		}
		pc.AuthTimeout = authTimeout
	}
	// auth_cache_ttl (S1M-15): the MESSAGELOOP_PROXY_AUTH_CACHE_TTL
	// environment override wins over the file value; otherwise the per-entry
	// string parses like timeout. Zero stays zero — the cache stays disabled
	// (the documented default), and a negative or >60s value is rejected by
	// the proxy layer's Validate.
	authCacheTTLSrc := c.AuthCacheTTL
	if env := os.Getenv(envProxyAuthCacheTTL); env != "" {
		authCacheTTLSrc = env
	}
	if authCacheTTLSrc != "" {
		authCacheTTL, err := time.ParseDuration(authCacheTTLSrc)
		if err != nil {
			return nil, fmt.Errorf("invalid auth_cache_ttl: %w", err)
		}
		pc.AuthCacheTTL = authCacheTTL
	}
	return pc, nil
}

type BrokerConfig struct {
	Type  string      `yaml:"type" json:"type" mapstructure:"type" env:"MESSAGELOOP_BROKER_TYPE"` // "memory" or "redis"
	Redis RedisConfig `yaml:"redis" json:"redis" mapstructure:"redis"`
}

type RedisConfig struct {
	// Cluster enables Redis Cluster mode. Addrs also implies cluster mode;
	// Addr remains the standalone address and may contain a comma-separated
	// seed list only when Cluster is explicitly enabled.
	Cluster  bool     `yaml:"cluster" json:"cluster" mapstructure:"cluster" env:"MESSAGELOOP_BROKER_REDIS_CLUSTER"`
	Addrs    []string `yaml:"addrs" json:"addrs" mapstructure:"addrs" env:"MESSAGELOOP_BROKER_REDIS_ADDRS"`
	Addr     string   `yaml:"addr" json:"addr" mapstructure:"addr" env:"MESSAGELOOP_BROKER_REDIS_ADDR"`
	Password string   `yaml:"password" json:"password" mapstructure:"password" env:"MESSAGELOOP_BROKER_REDIS_PASSWORD"`
	DB       int      `yaml:"db" json:"db" mapstructure:"db" env:"MESSAGELOOP_BROKER_REDIS_DB"`
	// PoolSize is the general-purpose Redis connection pool size (0 selects
	// the broker default).
	PoolSize int `yaml:"pool_size" json:"pool_size" mapstructure:"pool_size" env:"MESSAGELOOP_BROKER_REDIS_POOL_SIZE"`
	// LiveConnections is the number of parallel live-bus pub/sub
	// connections (S1M-16): channels are assigned to connections by a
	// stable hash, so subscriptions never drift across reconnects. 0
	// selects the broker default (4); explicit values must be 1-64.
	LiveConnections   int    `yaml:"live_connections" json:"live_connections" mapstructure:"live_connections" env:"MESSAGELOOP_BROKER_REDIS_LIVE_CONNECTIONS"`
	MinIdleConns      int    `yaml:"min_idle_conns" json:"min_idle_conns" mapstructure:"min_idle_conns" env:"MESSAGELOOP_BROKER_REDIS_MIN_IDLE_CONNS"`
	MaxRetries        int    `yaml:"max_retries" json:"max_retries" mapstructure:"max_retries" env:"MESSAGELOOP_BROKER_REDIS_MAX_RETRIES"`
	DialTimeout       string `yaml:"dial_timeout" json:"dial_timeout" mapstructure:"dial_timeout" env:"MESSAGELOOP_BROKER_REDIS_DIAL_TIMEOUT"`
	ReadTimeout       string `yaml:"read_timeout" json:"read_timeout" mapstructure:"read_timeout" env:"MESSAGELOOP_BROKER_REDIS_READ_TIMEOUT"`
	WriteTimeout      string `yaml:"write_timeout" json:"write_timeout" mapstructure:"write_timeout" env:"MESSAGELOOP_BROKER_REDIS_WRITE_TIMEOUT"`
	StreamMaxLength   int64  `yaml:"stream_max_length" json:"stream_max_length" mapstructure:"stream_max_length" env:"MESSAGELOOP_BROKER_REDIS_STREAM_MAX_LENGTH"`
	StreamApproximate bool   `yaml:"stream_approximate" json:"stream_approximate" mapstructure:"stream_approximate" env:"MESSAGELOOP_BROKER_REDIS_STREAM_APPROXIMATE"`
	HistoryTTL        string `yaml:"history_ttl" json:"history_ttl" mapstructure:"history_ttl" env:"MESSAGELOOP_BROKER_REDIS_HISTORY_TTL"`
	ConsumerGroup     string `yaml:"consumer_group" json:"consumer_group" mapstructure:"consumer_group"`
}

// ClusterMode reports whether this Redis configuration targets Redis Cluster.
// A non-empty Addrs list is sufficient: the field exists only for cluster
// seed discovery. Explicit Cluster=true also supports a single seed in Addr.
func (c RedisConfig) ClusterMode() bool {
	return c.Cluster || len(c.Addrs) > 0
}

// EffectiveAddrs returns the normalized Redis seed addresses. Standalone mode
// returns the single Addr unchanged; cluster mode accepts either Addrs or a
// comma-separated Addr seed list.
func (c RedisConfig) EffectiveAddrs() []string {
	return normalizeRedisAddrs(c.Addrs, c.Addr, c.Cluster)
}

func normalizeRedisAddrs(configured []string, addr string, cluster bool) []string {
	if len(configured) > 0 {
		addrs := make([]string, 0, len(configured))
		for _, candidate := range configured {
			if trimmed := strings.TrimSpace(candidate); trimmed != "" {
				addrs = append(addrs, trimmed)
			}
		}
		return addrs
	}
	if addr == "" {
		return nil
	}
	if !cluster {
		return []string{addr}
	}
	parts := strings.Split(addr, ",")
	addrs := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			addrs = append(addrs, trimmed)
		}
	}
	return addrs
}

// DefaultRegistryKeyPrefix is the key/channel prefix used by the registry
// redis backend when registry.redis.key_prefix is omitted (design v1.1 §4.4).
const DefaultRegistryKeyPrefix = "ml:registry/"

// RegistryConfig configures the service registry used to discover service-type
// (registry-based) proxy backends (v1.1 PR-A, design §4.4). Enabling it only
// builds the discovery stack at startup; routing behavior arrives with
// service-type proxies and is decoupled from cluster.enabled.
type RegistryConfig struct {
	Enabled bool `yaml:"enabled" json:"enabled" mapstructure:"enabled"`
	// Backend selects the registry implementation: "redis" today; "consul"
	// is planned but rejected by Validate in this phase.
	Backend string              `yaml:"backend" json:"backend" mapstructure:"backend"`
	Redis   RegistryRedisConfig `yaml:"redis" json:"redis" mapstructure:"redis"`
}

// RegistryRedisConfig is the registry.redis block. Unset connection fields
// inherit the corresponding broker.redis values at Validate time (design
// §4.4 rule 4: explicit values win, unset means inherit). The registry always
// uses an independent Redis client, so its pool does not compete with the
// data-plane broker.
type RegistryRedisConfig struct {
	Cluster      bool     `yaml:"cluster" json:"cluster" mapstructure:"cluster"`
	Addrs        []string `yaml:"addrs" json:"addrs" mapstructure:"addrs"`
	Addr         string   `yaml:"addr" json:"addr" mapstructure:"addr"`
	Password     string   `yaml:"password" json:"password" mapstructure:"password"`
	DB           int      `yaml:"db" json:"db" mapstructure:"db"`
	PoolSize     int      `yaml:"pool_size" json:"pool_size" mapstructure:"pool_size"`
	MinIdleConns int      `yaml:"min_idle_conns" json:"min_idle_conns" mapstructure:"min_idle_conns"`
	DialTimeout  string   `yaml:"dial_timeout" json:"dial_timeout" mapstructure:"dial_timeout"`    // duration string
	ReadTimeout  string   `yaml:"read_timeout" json:"read_timeout" mapstructure:"read_timeout"`    // duration string
	WriteTimeout string   `yaml:"write_timeout" json:"write_timeout" mapstructure:"write_timeout"` // duration string
	// KeyPrefix is the prefix for registry keys and event channels. Empty →
	// DefaultRegistryKeyPrefix (filled in by Validate).
	KeyPrefix string `yaml:"key_prefix" json:"key_prefix" mapstructure:"key_prefix"`
}

// ClusterMode reports whether the registry uses Redis Cluster. Addrs implies
// cluster mode, matching broker.redis.
func (c RegistryRedisConfig) ClusterMode() bool {
	return c.Cluster || len(c.Addrs) > 0
}

// EffectiveAddrs returns normalized registry Redis seed addresses.
func (c RegistryRedisConfig) EffectiveAddrs() []string {
	return normalizeRedisAddrs(c.Addrs, c.Addr, c.Cluster)
}

// Validate checks the configuration for common errors and returns a descriptive error if any are found.
func (c *Config) Validate() error {
	// The startup wiring always constructs the WebSocket listener
	// (newWebSocketServer) and the client gRPC listener (prepareGRPCServers).
	// QUIC is optional: an empty transport.quic.addr leaves it disabled.
	// Validate the required addresses here so a configuration that would
	// mis-bind or panic at startup is rejected up front.
	if c.Transport.WebSocket.Addr == "" {
		return fmt.Errorf("transport.websocket.addr is required")
	}
	if c.Transport.WebSocket.Path == "" {
		return fmt.Errorf("transport.websocket.path is required when websocket transport is enabled")
	}
	if c.Transport.GRPC.Addr == "" {
		return fmt.Errorf("transport.grpc.addr is required")
	}
	if c.Transport.QUIC.Addr != "" {
		hasCert := c.Transport.QUIC.TLS.CertFile != "" || c.Transport.QUIC.TLS.KeyFile != ""
		if !c.Transport.QUIC.Insecure && !hasCert {
			return fmt.Errorf("transport.quic requires tls cert_file and key_file, or set insecure: true to use a self-signed certificate")
		}
	}
	if c.Transport.KCP.Addr != "" {
		hasCert := c.Transport.KCP.TLS.CertFile != "" || c.Transport.KCP.TLS.KeyFile != ""
		if !c.Transport.KCP.Insecure && !hasCert {
			return fmt.Errorf("transport.kcp requires tls cert_file and key_file, or set insecure: true to use a self-signed certificate")
		}
		if c.Transport.KCP.DataShards < 0 || c.Transport.KCP.ParityShards < 0 {
			return fmt.Errorf("transport.kcp.data_shards and transport.kcp.parity_shards must be >= 0")
		}
		if c.Transport.KCP.ParityShards > 0 && c.Transport.KCP.DataShards <= 0 {
			return fmt.Errorf("transport.kcp.parity_shards requires transport.kcp.data_shards > 0")
		}
	}

	// Validate duration fields.
	for _, entry := range []struct {
		name  string
		value string
	}{
		{"server.heartbeat.idle_timeout", c.Server.Heartbeat.IdleTimeout},
		{"server.heartbeat.ping_interval", c.Server.Heartbeat.PingInterval},
		{"server.heartbeat.ping_timeout", c.Server.Heartbeat.PingTimeout},
		{"server.rpc_timeout", c.Server.RPCTimeout},
		{"transport.websocket.read_timeout", c.Transport.WebSocket.ReadTimeout},
		{"transport.websocket.write_timeout", c.Transport.WebSocket.WriteTimeout},
		{"transport.grpc.write_timeout", c.Transport.GRPC.WriteTimeout},
		{"transport.quic.write_timeout", c.Transport.QUIC.WriteTimeout},
		{"transport.quic.read_timeout", c.Transport.QUIC.ReadTimeout},
		{"transport.kcp.write_timeout", c.Transport.KCP.WriteTimeout},
		{"transport.kcp.read_timeout", c.Transport.KCP.ReadTimeout},
	} {
		if entry.value != "" {
			if _, err := time.ParseDuration(entry.value); err != nil {
				return fmt.Errorf("invalid duration for %s: %w", entry.name, err)
			}
		}
	}

	// A zero write timeout removes the only bound on the synchronous
	// broadcast wait: one stuck peer could hold delivery workers, Close and
	// DrainAll paths indefinitely (the C4 appendix recommendation). Omit the
	// field to use the 10s default instead of zeroing it.
	for _, entry := range []struct {
		name  string
		value string
	}{
		{"transport.websocket.write_timeout", c.Transport.WebSocket.WriteTimeout},
		{"transport.grpc.write_timeout", c.Transport.GRPC.WriteTimeout},
		{"transport.quic.write_timeout", c.Transport.QUIC.WriteTimeout},
		{"transport.kcp.write_timeout", c.Transport.KCP.WriteTimeout},
	} {
		if d, err := time.ParseDuration(entry.value); err == nil && d <= 0 {
			return fmt.Errorf("%s must be positive (omit the field to use the default; 0 would let one stuck peer stall delivery indefinitely)", entry.name)
		}
	}

	// Heartbeat durations must be second-scale when enabled: a non-zero
	// idle_timeout / ping_interval / ping_timeout below 1s is rejected.
	// "0s" keeps its existing meaning (disable that probe).
	hb := c.Server.Heartbeat
	parsed := map[string]time.Duration{}
	for _, entry := range []struct {
		name  string
		value string
	}{
		{"server.heartbeat.idle_timeout", hb.IdleTimeout},
		{"server.heartbeat.ping_interval", hb.PingInterval},
		{"server.heartbeat.ping_timeout", hb.PingTimeout},
	} {
		if entry.value == "" {
			continue
		}
		d, err := time.ParseDuration(entry.value)
		if err != nil {
			return fmt.Errorf("invalid duration for %s: %w", entry.name, err)
		}
		parsed[entry.name] = d
		if d != 0 && d < time.Second {
			return fmt.Errorf("%s must be at least 1s (or 0s to disable), got %q", entry.name, entry.value)
		}
	}

	// ping_timeout=0s is only meaningful when server pings are disabled:
	// enabling ping_interval with an explicit zero timeout would arm a
	// deadline that fires instantly. An empty ping_timeout falls back to
	// ping_interval at NewNode time, so it is not an error here.
	if interval, ok := parsed["server.heartbeat.ping_interval"]; ok && interval > 0 {
		// An empty ping_timeout falls back to ping_interval at NewNode time.
		effectiveTimeout := interval
		if timeout, ok := parsed["server.heartbeat.ping_timeout"]; ok {
			effectiveTimeout = timeout
		}
		if timeout, ok := parsed["server.heartbeat.ping_timeout"]; ok && timeout == 0 {
			return fmt.Errorf("server.heartbeat.ping_timeout: 0s is not allowed when server.heartbeat.ping_interval is enabled")
		}
		if idle, ok := parsed["server.heartbeat.idle_timeout"]; ok && idle > 0 && idle < interval+effectiveTimeout {
			log.WarnContext(context.Background(),
				"server.heartbeat.idle_timeout is shorter than ping_interval+ping_timeout; unresponded pings will disconnect clients before the idle check",
				"idle_timeout", hb.IdleTimeout,
				"ping_interval", hb.PingInterval,
				"ping_timeout", hb.PingTimeout)
		}
	}

	// server.limits.max_connections (S1M-04; design §3.5): parsed and
	// validated here; the startup fd preflight reads it. S1M-14 wires the
	// reject path: connections beyond the ceiling are refused with
	// Redirect{SERVER_BUSY} + 3515 before authentication.
	if c.Server.Limits.MaxConnections < 0 {
		return fmt.Errorf("server.limits.max_connections must be >= 0 (0 = unlimited), got %d", c.Server.Limits.MaxConnections)
	}
	// server.limits admission keys (S1M-14, design §3.3 准入控制): omitted
	// pointers take the active defaults (5000 / 1000); an explicit value
	// must be >= 0 with 0 = unlimited — the same 0-semantics all three
	// admission keys share.
	if v := c.Server.Limits.MaxPendingConnections; v != nil && *v < 0 {
		return fmt.Errorf("server.limits.max_pending_connections must be >= 0 (0 = unlimited), got %d", *v)
	}
	if v := c.Server.Limits.MaxConnectsPerSecond; v != nil && *v < 0 {
		return fmt.Errorf("server.limits.max_connects_per_second must be >= 0 (0 = unlimited), got %d", *v)
	}

	// server.shutdown.drain_window (S1M-15, design §3.3:304-313): the drain
	// window must fit the process shutdown budget — a drain that the
	// supervisor's termination grace would cut off mid-flight is worse than
	// no drain protocol at all (design :716), so Validate refuses the
	// configuration up front instead of truncating the sequence at runtime.
	// The budget is ProcessShutdownBudget, the same value cmd/server passes
	// to igniti.WithDrainFuncTimeout: it covers the drain's steps 1-3, while
	// the node shutdown and the registry closers run afterwards under their
	// own 10s / 5s budgets (end-to-end worst case 30s+10s+5s = 45s; the
	// realistic path stays within the drain-func budget).
	drainWindow := DefaultShutdownDrainWindow
	if raw := c.Server.Shutdown.DrainWindow; raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil {
			return fmt.Errorf("invalid duration for server.shutdown.drain_window: %w", err)
		}
		if d <= 0 {
			return fmt.Errorf("server.shutdown.drain_window must be > 0 (omit the field for the %s default), got %q", DefaultShutdownDrainWindow, raw)
		}
		drainWindow = d
	}
	if drainWindow+ShutdownDrainValidationHeadroom > ProcessShutdownBudget {
		return fmt.Errorf(
			"server.shutdown.drain_window (%s) + %s must not exceed the process shutdown budget (%s); lower drain_window or raise the termination grace period",
			drainWindow, ShutdownDrainValidationHeadroom, ProcessShutdownBudget)
	}

	// Validate TLS pair completeness.
	for _, entry := range []struct {
		name string
		tls  TLSConfig
	}{
		{"server.api.tls", c.Server.API.TLS},
		{"transport.websocket.tls", c.Transport.WebSocket.TLS},
		{"transport.grpc.tls", c.Transport.GRPC.TLS},
		{"transport.quic.tls", c.Transport.QUIC.TLS},
		{"transport.kcp.tls", c.Transport.KCP.TLS},
	} {
		if (entry.tls.CertFile == "") != (entry.tls.KeyFile == "") {
			return fmt.Errorf("%s: cert_file and key_file must both be set or both be empty", entry.name)
		}
	}

	// Server API gRPC authentication (design §2.7): static token list
	// integrity, positive cache TTL, the api_auth assignment uniqueness (G3),
	// the fail-closed G5 startup gates, and the three-way auth requirement.
	if err := c.validateAPIAuth(); err != nil {
		return err
	}

	// Validate broker config.
	switch c.Broker.Type {
	case "", "memory":
		// ok
	case "redis":
		redisCfg := &c.Broker.Redis
		if redisCfg.ClusterMode() {
			if redisCfg.Addr != "" && len(redisCfg.Addrs) > 0 {
				return fmt.Errorf("broker.redis.addr and broker.redis.addrs cannot both be set when Redis Cluster mode is enabled")
			}
			if len(redisCfg.EffectiveAddrs()) == 0 {
				return fmt.Errorf("broker.redis.addrs is required when broker.redis.cluster is enabled (or set broker.redis.addr to one seed)")
			}
			// Redis Cluster has no SELECT: only database 0 exists.
			if redisCfg.DB != 0 {
				return fmt.Errorf("broker.redis.db must be 0 in Redis Cluster mode")
			}
		} else if redisCfg.Addr == "" {
			return fmt.Errorf("broker.redis.addr is required when broker.type is redis")
		}
		// live_connections is the live-bus pub/sub connection count
		// (S1M-16): 0 selects the default (4); an explicit value must be
		// within 1-64 so the fnv1a channel sharding stays bounded.
		if redisCfg.LiveConnections < 0 || redisCfg.LiveConnections > 64 {
			return fmt.Errorf("broker.redis.live_connections must be between 1 and 64 (0 selects the default of 4)")
		}
		// consumer_group is declared but never consumed by the Redis broker;
		// reject it instead of silently accepting a configuration that
		// appears to do something.
		if redisCfg.ConsumerGroup != "" {
			return fmt.Errorf("broker.redis.consumer_group is not implemented; remove it from the configuration")
		}
		// stream_approximate=false is silently ignored by the broker (only
		// approximate trimming is implemented, so it always behaves as true).
		// An unset field is indistinguishable from an explicit false after
		// parsing, so the field must be set to true explicitly — omitting it
		// is rejected as well.
		if !redisCfg.StreamApproximate {
			return fmt.Errorf("broker.redis.stream_approximate must be set to true explicitly (only approximate trimming is implemented; an omitted field parses as false)")
		}
	default:
		return fmt.Errorf("unknown broker.type: %q (expected \"memory\" or \"redis\")", c.Broker.Type)
	}

	// Validate the registry config (v1.1 PR-A, design §4.4). Runs after the
	// broker block because registry.redis inherits unset fields from
	// broker.redis.
	if err := c.validateRegistry(); err != nil {
		return err
	}

	// Validate cluster requires redis broker.
	if c.Cluster.Enabled && c.Broker.Type != "redis" {
		return fmt.Errorf("cluster requires broker.type=redis")
	}

	// An enabled cluster must carry an HMAC key for the command bus: writing
	// to Redis must not be enough to inject cluster commands (KD-K31).
	if c.Cluster.Enabled {
		key, keyFile := c.Cluster.HMACKey, c.Cluster.HMACKeyFile
		switch {
		case key == "" && keyFile == "":
			return fmt.Errorf("cluster.hmac_key is required when cluster is enabled (or set cluster.hmac_key_file)")
		case key != "" && keyFile != "":
			return fmt.Errorf("only one of hmac_key or hmac_key_file may be set")
		case key != "" && len([]byte(key)) < minClusterHMACKeyBytes:
			return fmt.Errorf("cluster.hmac_key must be at least 32 bytes")
		}
	}

	// cluster.resume_window (S1M-10, design §3.2 detached 保留期): an explicit
	// value must parse as a duration and be non-negative. Omitted keeps the
	// runtime default; an explicit 0 disables the detached retention timer
	// (the detached handover resolves synchronously, as today).
	if c.Cluster.ResumeWindow != "" {
		d, err := time.ParseDuration(c.Cluster.ResumeWindow)
		if err != nil {
			return fmt.Errorf("invalid duration for cluster.resume_window: %w", err)
		}
		if d < 0 {
			return fmt.Errorf("cluster.resume_window must be >= 0 (0 disables the detached retention timer), got %q", c.Cluster.ResumeWindow)
		}
	}

	// cluster.offset_flush_interval (S1M-13, design §3.7): an explicit value
	// must parse and be non-negative — 0 is meaningful (it disables ONLY the
	// periodic offsets flush; the detach write stays), so unlike the
	// control-plane periods above it is not required to be positive.
	if c.Cluster.OffsetFlushInterval != "" {
		d, err := time.ParseDuration(c.Cluster.OffsetFlushInterval)
		if err != nil {
			return fmt.Errorf("invalid duration for cluster.offset_flush_interval: %w", err)
		}
		if d < 0 {
			return fmt.Errorf("cluster.offset_flush_interval must be >= 0 (0 disables the periodic offsets flush), got %q", c.Cluster.OffsetFlushInterval)
		}
	}

	// cluster.projection_flush_interval (S1M-18, design §3.4:353): the same
	// 0-is-meaningful duration family as offset_flush_interval — 0 disables
	// the batch flush and falls back to one round trip per adjustment.
	if c.Cluster.ProjectionFlushInterval != "" {
		d, err := time.ParseDuration(c.Cluster.ProjectionFlushInterval)
		if err != nil {
			return fmt.Errorf("invalid duration for cluster.projection_flush_interval: %w", err)
		}
		if d < 0 {
			return fmt.Errorf("cluster.projection_flush_interval must be >= 0 (0 disables the batch flush, per-adjustment round trips), got %q", c.Cluster.ProjectionFlushInterval)
		}
	}

	// cluster.* control-plane periods and windows (S1M-11, design §3.3 检测 /
	// §3.2 自审): explicit values must parse and be positive — a zero or
	// negative lease TTL would make every peer instantly "dead", and a
	// non-positive scan/grace/reconcile period would spin the repair loop.
	for key, raw := range map[string]string{
		"cluster.node_lease_ttl":      c.Cluster.NodeLeaseTTL,
		"cluster.membership_interval": c.Cluster.MembershipInterval,
		"cluster.reconcile_interval":  c.Cluster.ReconcileInterval,
		"cluster.presence_grace":      c.Cluster.PresenceGrace,
		// cluster.takeover_timeout (S1M-14, design §3.3 resume): the takeover
		// command family's budget — a zero or negative value would make every
		// takeover fail instantly, so it follows the positive-period rule.
		"cluster.takeover_timeout": c.Cluster.TakeoverTimeout,
	} {
		if raw == "" {
			continue
		}
		d, err := time.ParseDuration(raw)
		if err != nil {
			return fmt.Errorf("invalid duration for %s: %w", key, err)
		}
		if d <= 0 {
			return fmt.Errorf("%s must be > 0, got %q", key, raw)
		}
	}
	if c.Cluster.LeaveRate < 0 {
		return fmt.Errorf("cluster.leave_rate must be >= 0 (0 applies the default), got %d", c.Cluster.LeaveRate)
	}
	// cluster resume-storm keys (S1M-14, design §3.3 resume): explicit values
	// must be non-negative; 0 applies the runtime default (the LeaveRate
	// form), so an operator cannot accidentally run a ceiling-less node by
	// spelling 0.
	if c.Cluster.MaxConcurrentResumes < 0 {
		return fmt.Errorf("cluster.max_concurrent_resumes must be >= 0 (0 applies the default), got %d", c.Cluster.MaxConcurrentResumes)
	}
	if c.Cluster.ResumeReplayRate < 0 {
		return fmt.Errorf("cluster.resume_replay_rate must be >= 0 (0 applies the default), got %d", c.Cluster.ResumeReplayRate)
	}

	// cluster.cells (S1M-19, design §3.6:399): entry shape plus the
	// one-namespace-one-cell invariant. An empty table is the rollback form —
	// every routing checkpoint passes through.
	if err := c.Cluster.validateCells(); err != nil {
		return err
	}

	// Validate the Server API capability names: the set is closed, unknown
	// names are rejected up front (PR-KA-A4 §7).
	for i, name := range c.Server.API.Capabilities {
		if _, ok := CapabilityNames[name]; !ok {
			return fmt.Errorf("server.api.capabilities[%d]: unknown capability %q", i, name)
		}
	}

	// Validate broadcast batching (server.broadcast). The frame-budget gate
	// keeps a full batch under the outbound frame cap for every wire
	// encoding: accumulated raw payload bytes inflate on the JSON wire
	// (base64 for binary payloads, protojson escaping), so the budget times
	// the inflation factor must fit max_message_size. An explicit
	// `enabled: false` skips the gate: with the batcher not constructed the
	// remaining keys are static documentation and their values are inert
	// (S1M-18); the bounds apply again the moment batching is turned back on.
	if c.Server.Broadcast != nil && (c.Server.Broadcast.Enabled == nil || *c.Server.Broadcast.Enabled) {
		s, err := c.Server.Broadcast.Resolve()
		if err != nil {
			return err
		}
		if budget := batchFrameInflationFactor * s.MaxBatchBytes; budget > c.EffectiveMaxMessageSize() {
			return fmt.Errorf(
				"broadcast.batching.max_batch_bytes (%d) × %d exceeds server.limits.max_message_size (%d effective); lower max_batch_bytes or raise max_message_size",
				s.MaxBatchBytes, batchFrameInflationFactor, c.EffectiveMaxMessageSize())
		}
	}

	// Validate presence batching (server.presence_batching, S1M-22). The
	// block is the switch — nil (the default) is off and skips every gate;
	// non-nil turns batching on, so the bounds and the frame-budget gate
	// always apply. The gate mirrors the broadcast one: accumulated raw
	// event bytes inflate on the JSON wire (protojson escaping, envelope
	// overhead), so the budget times the conservative inflation factor must
	// fit max_message_size (design §3.4:354: "2× ≤ max_message_size").
	if c.Server.PresenceBatching != nil {
		s, err := c.Server.PresenceBatching.Resolve()
		if err != nil {
			return err
		}
		if budget := batchFrameInflationFactor * s.MaxBatchBytes; budget > c.EffectiveMaxMessageSize() {
			return fmt.Errorf(
				"presence_batching.max_batch_bytes (%d) × %d exceeds server.limits.max_message_size (%d effective); lower max_batch_bytes or raise max_message_size",
				s.MaxBatchBytes, batchFrameInflationFactor, c.EffectiveMaxMessageSize())
		}
	}

	// The removed authorization blocks must not reappear (KD-K31: no
	// compatibility period). The fields stay declared so YAML still parses
	// and this explicit check can reject them.
	if len(c.Server.ACL.Rules) > 0 {
		return fmt.Errorf("server.acl is removed; move rules to server.authorizer.rules")
	}
	if len(c.Server.Channels.Policies) > 0 || channelPolicySpecSet(c.Server.Channels.Default) {
		return fmt.Errorf("server.channels is removed; move policy to server.authorizer")
	}
	if c.Server.Presence.ClusterEmit != nil {
		return fmt.Errorf("server.presence.cluster_emit is removed; occupancy always crosses nodes over the live bus (exact channel + compiled Interest)")
	}

	// Validate the authorizer table: the default Effects spec and every rule.
	// Rule patterns must be part of the subscription key language (§5.1) and
	// every inline Effects spec follows the channel policy constraints.
	if err := validateChannelPolicySpec("server.authorizer.default", c.Server.Authorizer.Default); err != nil {
		return err
	}
	for i, rule := range c.Server.Authorizer.Rules {
		prefix := fmt.Sprintf("server.authorizer.rules[%d]", i)
		if rule.Pattern == "" {
			return fmt.Errorf("%s.pattern is required", prefix)
		}
		if err := validateAuthorizerPattern(rule.Pattern); err != nil {
			return fmt.Errorf("%s.pattern %q: %w", prefix, rule.Pattern, err)
		}
		if err := validateChannelPolicySpec(prefix, rule.ChannelPolicySpec); err != nil {
			return err
		}
	}

	// Namespace isolation: the static fallback namespace must be a valid
	// namespace identifier, and a deployment without require_auth has no auth
	// proxy to return one per connection — so the static namespace is
	// mandatory there (fail-closed: no namespace, no channels).
	if c.Server.Namespace != "" {
		if err := topics.ValidateNamespace(c.Server.Namespace); err != nil {
			return fmt.Errorf("server.namespace %q: %w", c.Server.Namespace, err)
		}
	} else if !c.Server.RequireAuth {
		return fmt.Errorf("server.namespace is required when server.require_auth is disabled (no auth proxy to supply a namespace)")
	}

	// The Server API gRPC listener is always constructed (prepareGRPCServers);
	// an empty address would only fail late in startup, after the cluster and
	// broker have already been wired. The check runs last so the more
	// specific field errors above are reported first.
	if c.Server.API.Addr == "" {
		return fmt.Errorf("server.api.addr is required")
	}
	return nil
}

// validateRegistry validates the registry block (v1.1 PR-A, design §4.4).
// When registry is disabled every check is skipped, except the PR-B coupling
// (design §4.4 rule 2): a service-type proxy has no discovery stack to
// resolve instances from without the registry, so that combination is
// rejected at startup. When enabled with the redis backend it also
// normalizes the redis section in place — Validate otherwise never mutates
// the config, but the inheritance contract (unset registry.redis fields
// adopt broker.redis values, key_prefix defaults to ml:registry/) is
// defined to happen exactly at this stage so the assembly in cmd/server can
// consume the resolved values directly.
func (c *Config) validateRegistry() error {
	reg := &c.Registry
	if !reg.Enabled {
		for i := range c.Proxy {
			if c.Proxy[i].Service != "" {
				return fmt.Errorf("proxy[%d] (%s) uses service discovery; registry must be enabled (set registry.enabled=true)", i, c.Proxy[i].Name)
			}
		}
		return nil
	}
	switch reg.Backend {
	case "":
		return fmt.Errorf("registry.backend is required when registry is enabled")
	case "redis":
		// ok; inherit broker.redis below
	case "consul":
		return fmt.Errorf("registry.backend=consul is not supported in this phase (planned for the next release); use redis")
	default:
		return fmt.Errorf("unknown registry.backend: %q (expected \"redis\")", reg.Backend)
	}

	// Inherit unset connection fields from broker.redis field-by-field;
	// explicit registry values win. Zero means unset for scalar fields
	// (the same convention the broker config itself uses).
	r := &reg.Redis
	b := &c.Broker.Redis
	// Connection mode/address are inherited as one unit: an explicitly
	// configured registry address selects its own topology, while an unset
	// registry connection follows the broker (including Redis Cluster seeds).
	explicitRegistryAddress := r.Addr != "" || len(r.Addrs) > 0 || r.Cluster
	if !explicitRegistryAddress {
		if b.ClusterMode() {
			r.Cluster = true
			if len(b.Addrs) > 0 {
				r.Addrs = append([]string(nil), b.EffectiveAddrs()...)
			} else {
				r.Addr = b.Addr
			}
		} else {
			r.Addr = b.Addr
		}
	} else if r.ClusterMode() && len(r.EffectiveAddrs()) == 0 && b.ClusterMode() {
		// A bare registry.redis.cluster=true inherits the broker's seed list.
		r.Addrs = append([]string(nil), b.EffectiveAddrs()...)
		r.Addr = ""
	}
	if r.Password == "" {
		r.Password = b.Password
	}
	if !r.ClusterMode() && r.DB == 0 {
		r.DB = b.DB
	}
	if r.PoolSize == 0 {
		r.PoolSize = b.PoolSize
	}
	if r.MinIdleConns == 0 {
		r.MinIdleConns = b.MinIdleConns
	}
	if r.DialTimeout == "" {
		r.DialTimeout = b.DialTimeout
	}
	if r.ReadTimeout == "" {
		r.ReadTimeout = b.ReadTimeout
	}
	if r.WriteTimeout == "" {
		r.WriteTimeout = b.WriteTimeout
	}

	if r.ClusterMode() {
		if r.Addr != "" && len(r.Addrs) > 0 {
			return fmt.Errorf("registry.redis.addr and registry.redis.addrs cannot both be set when Redis Cluster mode is enabled")
		}
		if len(r.EffectiveAddrs()) == 0 {
			return fmt.Errorf("registry.redis.addrs is required when registry.redis.cluster is enabled (set registry.redis.addrs or broker.redis.addrs)")
		}
		if r.DB != 0 {
			return fmt.Errorf("registry.redis.db must be 0 in Redis Cluster mode")
		}
	} else if r.Addr == "" {
		return fmt.Errorf("registry.redis.addr is required when registry.backend is redis (set registry.redis.addr or broker.redis.addr)")
	}

	// Duration fields must parse (the assembly parses them into the redis
	// client options; reject garbage here instead of silently defaulting).
	for _, entry := range []struct {
		name  string
		value string
	}{
		{"registry.redis.dial_timeout", r.DialTimeout},
		{"registry.redis.read_timeout", r.ReadTimeout},
		{"registry.redis.write_timeout", r.WriteTimeout},
	} {
		if entry.value != "" {
			if _, err := time.ParseDuration(entry.value); err != nil {
				return fmt.Errorf("invalid duration for %s: %w", entry.name, err)
			}
		}
	}

	if r.KeyPrefix == "" {
		r.KeyPrefix = DefaultRegistryKeyPrefix
	}
	return nil
}

// isLoopbackAddr reports whether the host part of addr is an explicit
// loopback address. Same implementation as the former cmd/server copy; the
// G5 startup gates need it at Validate time, so it lives here.
//
// An empty host ("addr: \":9091\"") is NOT loopback: it is a wildcard bind
// that listens on every interface. Treating it as loopback let
// allow_insecure pair with a bind that exposed the unauthenticated
// superadmin Server API (and the tokenless admin HTTP listener) on every
// interface while Validate passed — fail-closed means an ambiguous host
// counts as exposed (P0-4).
func isLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	if host == "" {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// validateAPIAuth validates the Server API gRPC authentication configuration
// (design §2.7): every static token meets the minimum length, the positive
// cache TTL parses and is positive, at most one proxy entry claims
// api_auth (G3), allow_insecure never combines with a non-loopback bind
// (G5, mirrored for the admin HTTP listener), and at least one of the three
// auth paths (auth_tokens / api_auth assignment / allow_insecure) is
// configured when the listener is enabled.
func (c *Config) validateAPIAuth() error {
	ga := c.Server.API

	// Token length gate (D28): a configured static token shorter than the
	// floor would be rejected by the proxy-path length gate at request time
	// and keeps too small a brute-force space.
	for i, token := range ga.AuthTokens {
		if len(token) < minAPIAuthTokenChars {
			return fmt.Errorf("server.api.auth_tokens[%d] must be at least %d characters (got %d)", i, minAPIAuthTokenChars, len(token))
		}
	}

	// Positive cache TTL: empty falls back to DefaultAuthCacheTTL at
	// resolve time; an explicit value must parse and be positive (the
	// resolver additionally floors the effective TTL at 1s).
	if ga.AuthCacheTTL != "" {
		d, err := time.ParseDuration(ga.AuthCacheTTL)
		if err != nil {
			return fmt.Errorf("invalid duration for server.api.auth_cache_ttl: %w", err)
		}
		if d <= 0 {
			return fmt.Errorf("server.api.auth_cache_ttl must be positive, got %q (omit the field for the %s default)", ga.AuthCacheTTL, DefaultAuthCacheTTL)
		}
	}

	// api_auth assignment (G3): explicit, unique, and nameable — the fill
	// point resolves the proxy instance by entry name.
	assigned := 0
	for i := range c.Proxy {
		if !c.Proxy[i].APIAuth {
			continue
		}
		assigned++
		if c.Proxy[i].Name == "" {
			return fmt.Errorf("proxy[%d].api_auth requires proxy[%d].name so the proxy can be resolved", i, i)
		}
	}
	if assigned > 1 {
		return fmt.Errorf("proxy.api_auth must be assigned to exactly one proxy entry (got %d)", assigned)
	}

	// G5 fail-closed startup gate: allow_insecure plus a non-loopback Server
	// API listener used to be a startup WARN (silent fail-open); it is now a
	// Validate error. The admin HTTP listener follows the same rule with its
	// auth_token standing in for allow_insecure.
	if ga.Addr != "" && ga.AllowInsecure && !isLoopbackAddr(ga.Addr) {
		return fmt.Errorf("server.api.allow_insecure requires a loopback server.api.addr (got %q); configure auth_tokens instead", ga.Addr)
	}
	if c.Server.Http.Addr != "" && !isLoopbackAddr(c.Server.Http.Addr) && c.Server.Http.AuthToken == "" {
		return fmt.Errorf("server.http.addr %q is a non-loopback bind and requires server.http.auth_token (or a loopback address)", c.Server.Http.Addr)
	}

	// Three-way requirement: the Server API listener must have static tokens,
	// an api_auth proxy assignment, or an explicit allow_insecure — serving
	// it with no credential path at all would expose session takeover,
	// publish, and disconnect capabilities to anyone on the wire.
	if ga.Addr != "" && len(ga.AuthTokens) == 0 && assigned == 0 && !ga.AllowInsecure {
		return fmt.Errorf("server.api requires auth_tokens, a proxy entry with api_auth: true, or allow_insecure: true to explicitly run without authentication")
	}
	return nil
}

// validateAuthorizerPattern checks that a rule pattern is part of the
// subscription key language: a valid topic whose wildcard (if any) is a final
// single "*" or "**" preceded by a non-empty literal prefix. "a.**.b",
// "*.room", "im.*.tick" and bare "*" / "**" are all rejected.
func validateAuthorizerPattern(pattern string) error {
	if err := topics.ValidateTopic(pattern); err != nil {
		return err
	}
	if !strings.Contains(pattern, "*") {
		return nil
	}
	segments := topics.SplitSegments(pattern)
	last := segments[len(segments)-1]
	if last != "*" && last != "**" {
		return fmt.Errorf("wildcard must be the final segment (last segment must be * or **)")
	}
	for _, seg := range segments[:len(segments)-1] {
		if strings.Contains(seg, "*") {
			return fmt.Errorf("only the final segment may be a wildcard")
		}
	}
	if len(segments) == 1 {
		return fmt.Errorf("empty literal prefix is not allowed")
	}
	return nil
}

// channelPolicySpecSet reports whether the spec carries any explicit value
// (used to detect a non-empty server.channels.default).
func channelPolicySpecSet(spec ChannelPolicySpec) bool {
	return spec.History != nil ||
		spec.HistorySize != nil ||
		spec.HistoryTTL != "" ||
		spec.Presence != nil ||
		spec.Recover != nil ||
		spec.Survey != nil ||
		spec.TransientOnly != nil ||
		spec.RecoverLimit != nil ||
		spec.MaxSurveySubscribers != nil ||
		spec.MaxSurveyTimeout != "" ||
		spec.LegacyPresenceChannel != nil ||
		spec.PresenceSnapshotLimit != nil ||
		spec.Batching != nil ||
		spec.PresenceBatching != nil
}

// validateChannelPolicySpec validates the scalar constraints shared by the
// default spec and each policy rule.
func validateChannelPolicySpec(prefix string, spec ChannelPolicySpec) error {
	if spec.HistorySize != nil && *spec.HistorySize < 0 {
		return fmt.Errorf("%s.history_size must be >= 0", prefix)
	}
	if spec.HistoryTTL != "" {
		if _, err := time.ParseDuration(spec.HistoryTTL); err != nil {
			return fmt.Errorf("invalid duration for %s.history_ttl: %w", prefix, err)
		}
	}
	if spec.MaxSurveyTimeout != "" {
		if _, err := time.ParseDuration(spec.MaxSurveyTimeout); err != nil {
			return fmt.Errorf("invalid duration for %s.max_survey_timeout: %w", prefix, err)
		}
	}
	return nil
}
