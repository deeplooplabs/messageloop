package cluster

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// ClusterOptions configures the cluster control-plane runtime.
type ClusterOptions struct {
	Enabled       bool
	NodeID        string
	Backend       string
	IncarnationID string
}

func (o ClusterOptions) Normalize() (ClusterOptions, error) {
	if !o.Enabled {
		return ClusterOptions{}, nil
	}

	nodeID := strings.TrimSpace(o.NodeID)
	if nodeID == "" {
		return ClusterOptions{}, errors.New("cluster node_id is required when cluster is enabled")
	}

	backend := strings.TrimSpace(o.Backend)
	if backend == "" {
		backend = "redis"
	}

	switch backend {
	case "redis", "memory", "noop":
	default:
		return ClusterOptions{}, fmt.Errorf("unsupported cluster backend: %s", backend)
	}

	incarnationID := strings.TrimSpace(o.IncarnationID)

	return ClusterOptions{
		Enabled: true,
		NodeID:  nodeID,
		Backend: backend,
		// An empty IncarnationID is left for the node epoch allocator in
		// NewCluster (KD-K27): production generations come from a monotonic
		// node_epoch (Redis INCR / process-local counter), never a random
		// UUID. Callers that pass an explicit ID (tests, C1 sim) keep it.
		IncarnationID: incarnationID,
	}, nil
}

// ClusterLifecycle is the lifecycle contract shared by cluster control-plane components.
type ClusterLifecycle interface {
	Start(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

// SessionDirectory stores cluster-visible ownership and resumable session state.
// The user→sessions index (AddUserSession/RemoveUserSession/ListUserSessions)
// is a hint for user-targeted admin operations: it is never authoritative,
// expansions always re-check the session lease.
//
// Lease writes on production hot paths must go through
// CompareAndSwapSessionLease (same-fence refresh, or CAS(nil) for first
// registration). The unconditional-SET lease put method was removed in
// PR-KA-B4: a blind write would write a fenced owner's lease back over the
// new owner (KD-K4), so no write path may bypass the CAS.
type SessionDirectory interface {
	ClusterLifecycle
	PutNodeLease(ctx context.Context, lease *ClusterNodeLease, ttl time.Duration) error
	GetNodeLease(ctx context.Context, nodeID, incarnationID string) (*ClusterNodeLease, error)
	CompareAndSwapSessionLease(ctx context.Context, expected, desired *ClusterSessionLease, ttl time.Duration) (bool, error)
	GetSessionLease(ctx context.Context, sessionID string) (*ClusterSessionLease, error)
	DeleteSessionLease(ctx context.Context, sessionID string) error
	PutSessionSnapshot(ctx context.Context, snapshot *ClusterSessionSnapshot, ttl time.Duration) error
	GetSessionSnapshot(ctx context.Context, sessionID string) (*ClusterSessionSnapshot, error)
	DeleteSessionSnapshot(ctx context.Context, sessionID string) error
	// AddUserSession records that sessionID currently belongs to (namespace,
	// userID), with the same TTL as the session lease. Empty user IDs never
	// enter the index.
	AddUserSession(ctx context.Context, namespace, userID, sessionID string, ttl time.Duration) error
	// RemoveUserSession drops a session's membership from a (namespace, user)
	// index.
	RemoveUserSession(ctx context.Context, namespace, userID, sessionID string) error
	// ListUserSessions returns the indexed session IDs of (namespace, userID).
	// The result is a hint: callers must verify each session's lease before
	// acting.
	ListUserSessions(ctx context.Context, namespace, userID string) ([]string, error)
}

// ClusterCommandBus delivers cluster commands and command results between node incarnations.
type ClusterCommandBus interface {
	ClusterLifecycle
	SetHandler(handler ClusterCommandHandler)
	SendCommand(ctx context.Context, cmd *ClusterCommand) (*ClusterCommandResult, error)
	BroadcastCommand(ctx context.Context, cmd *ClusterCommand) ([]*ClusterCommandResult, error)
}

// ClusterNodeProjection identifies one node's owner projection key.
type ClusterNodeProjection struct {
	NodeID        string
	IncarnationID string
}

// ClusterQueryStore stores cluster-visible query projections.
type ClusterQueryStore interface {
	ClusterLifecycle
	AdjustChannelSubscriptions(ctx context.Context, channel string, delta int64, ttl time.Duration) error
	// AdjustChannelSubscriptionsBatch applies a map of per-channel net deltas
	// in ONE round trip (S1M-18, design §3.4:353 — the projection flush
	// pipeline): each non-zero delta goes through the same per-channel
	// adjustment as AdjustChannelSubscriptions (HGET + net increment +
	// delete-at-zero + EXPIRE), the whole batch lands as one transaction.
	// Net-zero channels must be omitted by the caller (no write, no TTL
	// refresh). The per-channel script is unchanged.
	AdjustChannelSubscriptionsBatch(ctx context.Context, deltas map[string]int64, ttl time.Duration) error
	ReplaceNodeChannels(ctx context.Context, channels map[string]int64, ttl time.Duration) error
	ListChannels(ctx context.Context) ([]ClusterChannelInfo, error)
	// ListNodeProjections returns the node:incarnation pairs with stored
	// owner projections.
	ListNodeProjections(ctx context.Context) ([]ClusterNodeProjection, error)
	// DeleteNodeProjection removes the owner projection of node:incarnation.
	DeleteNodeProjection(ctx context.Context, nodeID, incarnationID string) error
}

// ClusterNodeLeaseManager renews cluster node liveness.
type ClusterNodeLeaseManager interface {
	ClusterLifecycle
}

// ClusterRepairer is the single cluster control-plane repair loop (PR-KA-B4):
// it republishes this node's channel projections, reaps dead node
// projections, rebuilds the user→sessions index, and drives membership
// OnLeave from a short-period node-lease SCAN. NewCluster starts at most one
// repairer.
type ClusterRepairer interface {
	ClusterLifecycle
}

// ClusterSessionLeaseLister enumerates every session lease stored in the
// directory; only a lease-capable backend (e.g. Redis with SCAN) implements
// it. The repairer uses it to rebuild user-index memberships and to
// invalidate a dead incarnation's session fencing on OnLeave.
type ClusterSessionLeaseLister interface {
	ListSessionLeases(ctx context.Context) ([]*ClusterSessionLease, error)
}

// SessionStateClaimer is the optional SessionDirectory extension for the
// node-scoped ownership model (S1M-09, design §3.2 注册): one round trip
// registers or re-enters a session's whole cluster state (lease without TTL,
// snapshot, owner-set join, user-index entry).
//
// It is an optional interface wired by type assertion (the
// SessionStateCompareAndSwapper / SessionLeaseBatchGetter precedent): the
// test fakes in this repository do not implement it, and callers keep the
// legacy two-step path until the S1M-10 cutover.
type SessionStateClaimer interface {
	// ClaimSessionState registers or re-enters a session's cluster state in one
	// round trip (§3.2 注册): absent lease → allocate epoch, write lease (no TTL) +
	// snapshot, join the owner set; same-fence re-entry → refresh snapshot,
	// idempotent SADD; any other owner → claim refused, nothing written.
	// leaseVersion carries the adopted epoch either way.
	ClaimSessionState(ctx context.Context, lease *ClusterSessionLease, snapshot *ClusterSessionSnapshot, snapshotTTL time.Duration) (claimed bool, leaseVersion uint64, err error)
}

// SessionStateReleaser is the optional SessionDirectory extension for the
// node-scoped ownership model (S1M-09, design §3.2 注销): one round trip
// performs the owner-exact cleanup of a session's whole cluster state.
// Wired by type assertion like SessionStateClaimer; the S1M-10 cutover moves
// the close path onto it.
type SessionStateReleaser interface {
	// ReleaseSessionState performs the owner-exact cleanup of one session's
	// cluster state in one round trip (§3.2 注销): lease absent or owned by
	// expectedOwner → delete lease, snapshot and offsets, SREM owner set and user
	// set; any other owner → released=false, nothing written.
	// namespace/userID key the user-set entry; empty userID keys the owner set
	// key itself (SREM idempotent, the entry must go anyway).
	ReleaseSessionState(ctx context.Context, sessionID string, expectedOwner ClusterNodeProjection, namespace, userID string) (released bool, err error)
}

// SessionLeaseBatchGetter is the optional bulk-read extension of
// SessionDirectory (S1M-03): a backend with a multi-key read (Redis MGET)
// implements it so a user-index expansion resolves N leases in one round
// trip instead of N GETs. Callers detect it by interface assertion and fall
// back to per-session GetSessionLease when the directory does not implement
// it (fakes, noop).
type SessionLeaseBatchGetter interface {
	// GetSessionLeases returns the session leases positionally aligned with
	// sessionIDs: element i is the lease of sessionIDs[i], or nil when that
	// lease is absent (never stored or expired). An error fails the whole
	// batch; callers fall back to per-session reads.
	GetSessionLeases(ctx context.Context, sessionIDs []string) ([]*ClusterSessionLease, error)
}

// ClusterNodeLeaseLister enumerates every node lease stored in the directory;
// only a lease-capable backend (e.g. Redis with SCAN) implements it. The
// repairer uses it to detect node incarnations that left the cluster.
type ClusterNodeLeaseLister interface {
	ListNodeLeases(ctx context.Context) ([]*ClusterNodeLease, error)
}

// Cleanup phases of the three-phase dead-node cleanup (S1M-11, design §3.2
// 节点死亡清理三段式). The cleanup record starts at CleanupPhaseDetected (T0:
// death confirmed, record written, nothing deleted yet — the dead owner's
// sessions are already resumable through the dead-owner bypass), advances to
// CleanupPhasePresenceSwept (presence removed + synthetic leaves emitted at
// T0+presence_grace) and finishes with CleanupPhaseReleased (sessions released
// at T0+resume_window, owner set / record / lock deleted).
const (
	CleanupPhaseDetected = 0
	// CleanupPhasePresenceSwept marks the presence segment as completed.
	CleanupPhasePresenceSwept = 1
	// CleanupPhaseReleased marks the release segment as completed; once the
	// owner set is empty the same advance finalizes the cleanup.
	CleanupPhaseReleased = 2
)

// Sentinel phases reported by SessionStateCleaner.TryBeginSessionCleanup
// when it did NOT grant the executor role.
const (
	// CleanupPhaseDone reports the cleanup is finished: the owner set key,
	// the record and the lock are gone (or never existed — nothing to clean).
	// The caller drops its pending entry.
	CleanupPhaseDone = -1
	// CleanupPhaseBusy reports another executor holds the execution lock.
	CleanupPhaseBusy = -2
)

// SessionStateCleaner is the optional SessionDirectory extension for the
// three-phase dead-node cleanup (S1M-11, design §3.2): the record + execution
// lock bookkeeping every executor of a dead incarnation's cleanup needs.
// Wired by type assertion like the other optional extensions; the invariants
// the interface carries are: record-first (T0 writes the record before any
// deletion), owner-exact and idempotent segment actions, and cross-executor
// relay (a new executor resumes from the recorded phase).
//
// The executor identity travels on the context (CleanupExecutorContext): the
// implementations key the execution lock by it, so an executor re-claiming
// mid-cleanup refreshes its own hold while a competitor is refused with
// CleanupPhaseBusy. The Redis implementation falls back to a per-directory
// instance token when the context carries none.
//
// The Redis implementation scripts the lock + record transitions (one atomic
// script per call, same {messageloop} slot as the owner sets); the sim mirrors
// them in memory; a noop directory returns zero values (no cleanup can ever
// begin without a remote state to clean).
type SessionStateCleaner interface {
	// TryBeginSessionCleanup claims the executor role for nodeID:incarnationID.
	// It acquires the execution lock (SET NX PX 300000) and reads — creating it
	// first when absent — the cleanup record. began=true hands the caller the
	// role together with the recorded state (detectedAt, phase) to resume from;
	// the caller must keep re-claiming on every iteration, which both refreshes
	// the lock and re-reads the record. began=false reports the role is not
	// available, with phase telling why: CleanupPhaseBusy (another executor
	// holds the lock) or CleanupPhaseDone (no record and no owner set exist —
	// nothing to clean, the caller may drop its pending entry).
	TryBeginSessionCleanup(ctx context.Context, nodeID, incarnationID string) (began bool, detectedAt time.Time, phase int, err error)
	// AdvanceSessionCleanup commits the completion of phase's segment work.
	// The detectedAt argument is the record's own timestamp: a mismatch means
	// another executor restarted the cleanup — nothing is written and the
	// record's own state is returned so the caller re-syncs. On a match the
	// implementation writes phase into the record, refreshes the lock, and
	// returns the phase to run next plus the number of sessions still owned by
	// the dead incarnation. Reaching CleanupPhaseReleased with an empty owner
	// set finalizes the cleanup inside the same atomic step (owner set key,
	// record and lock deleted) and returns CleanupPhaseDone.
	AdvanceSessionCleanup(ctx context.Context, nodeID, incarnationID string, detectedAt time.Time, phase int) (next int, remaining int, err error)
}

// cleanupExecutorKeyType is the context key of the cleanup executor identity
// (SessionStateCleaner's execution-lock holder).
type cleanupExecutorKeyType struct{}

// CleanupExecutorContext returns ctx carrying the executor identity the
// SessionStateCleaner implementations key their execution lock with.
func CleanupExecutorContext(ctx context.Context, executorID string) context.Context {
	return context.WithValue(ctx, cleanupExecutorKeyType{}, executorID)
}

// CleanupExecutorID extracts the executor identity ("" when the context
// carries none — the implementations then fall back to their instance-local
// identity).
func CleanupExecutorID(ctx context.Context) string {
	if id, ok := ctx.Value(cleanupExecutorKeyType{}).(string); ok {
		return id
	}
	return ""
}

// OwnerSessionLister enumerates the session IDs recorded in ONE owner session
// set (S1M-11): dead-node cleanup and the node self-audit traverse exactly
// their subject incarnation's set — never the whole lease keyspace. The Redis
// implementation is SSCAN-based (1000-count batches); the sim mirrors from its
// ownerSessions maps.
type OwnerSessionLister interface {
	// ListOwnerSessions returns the session IDs currently recorded for
	// (nodeID, incarnationID). A set that vanished (cleanup finalized) returns
	// an empty slice without error.
	ListOwnerSessions(ctx context.Context, nodeID, incarnationID string) ([]string, error)
}

// SessionStateBatchReleaser is the optional bulk-release extension of
// SessionStateReleaser (S1M-11, phase 3): a backend with a pipeline (Redis
// TxPipeline over the release script, 100 sessions per round trip) implements
// it so a dead incarnation's release sweep costs round trips proportional to
// sessions/100 instead of sessions. Callers detect it by interface assertion
// and fall back to per-session ReleaseSessionState (then the lease-only
// deletes) when the directory does not implement it.
type SessionStateBatchReleaser interface {
	// ReleaseSessionStates releases every entry of leases with the owner-exact
	// release semantics (SessionStateReleaser): a lease that is absent or
	// still owned by expectedOwner is released whole (lease, snapshot,
	// offsets, owner-set member, user-set member keyed by namespace/userID);
	// a lease re-owned by a concurrent takeover is never touched. Each entry
	// must be non-nil and carry SessionID; only SessionID, Namespace and
	// UserID are read — the ownership compare happens server-side inside the
	// script, so a stale caller-side lease blob cannot delete a new owner's
	// state (an entry whose session is no longer owned by expectedOwner
	// releases nothing and reports false). The returned booleans are
	// positionally aligned with leases (true = released or already absent).
	// An error fails the whole batch; the caller retries the sweep.
	ReleaseSessionStates(ctx context.Context, leases []*ClusterSessionLease, expectedOwner ClusterNodeProjection) ([]bool, error)
}

// OwnerSessionSetRefresher refreshes the TTL of one owner session set
// (S1M-11): the node lease renewal calls it alongside PutNodeLease so the
// owner-set TTL horizon (the cleanup-failure backstop) tracks the renewal
// liveness instead of the last ownership write. In-memory mirrors accept the
// call as a no-op (their sets carry no TTL).
type OwnerSessionSetRefresher interface {
	// TouchOwnerSessions refreshes the TTL of (nodeID, incarnationID)'s owner
	// session set to ttl. A set that does not exist is a no-op.
	TouchOwnerSessions(ctx context.Context, nodeID, incarnationID string, ttl time.Duration) error
}

// SessionOffsetWriter is the optional SessionDirectory extension for the
// per-session offsets HASH (S1M-13, design §3.2 快照与偏移、键布局 :137): the
// write face of ml:cluster:session:offsets:{sid} (HASH channel → max written
// offset). Writers: the detach-time write (once per detach) and the node's
// periodic flush of sessions whose offsets changed. The release script
// deletes the key alongside the lease and snapshot (SessionStateReleaser).
// Wired by type assertion like the other optional extensions; a directory
// without it keeps the legacy behavior of "offsets never persisted" — H is
// absent from the max(S,H,C) resume checkpoint, which is always safe.
type SessionOffsetWriter interface {
	// WriteSessionOffsets writes one session's offsets HASH: every non-zero
	// offsets entry is HSET into the session's key and the key's TTL is set
	// to ttl (the snapshot TTL). Zero-valued and empty-channel entries are
	// skipped (the same omission rule as ClusterSessionSnapshot.ChannelOffsets).
	// An empty map writes nothing (a session that never delivered history
	// leaves no key). One pipeline round trip per call.
	WriteSessionOffsets(ctx context.Context, sessionID string, offsets map[string]uint64, ttl time.Duration) error
}

// SessionResumeStateGetter is the optional fused-read extension of
// SessionDirectory (S1M-13, design §3.2 resume 检查点): the cross-node resume
// path needs the lease, the snapshot AND the offsets HASH, and the fused read
// collapses the two serial GET round trips (lease, snapshot) plus the new
// HGETALL into ONE pipeline round trip. Wired by type assertion; callers
// without it keep the two standalone GETs with no offsets (H absent).
type SessionResumeStateGetter interface {
	// GetSessionResumeState reads the triple in one round trip. The per-value
	// nil semantics mirror the standalone reads exactly: an absent lease is a
	// nil pointer, an absent snapshot is a nil pointer, and an absent or empty
	// offsets HASH is a nil map. An error fails the whole read.
	GetSessionResumeState(ctx context.Context, sessionID string) (lease *ClusterSessionLease, snapshot *ClusterSessionSnapshot, offsets map[string]uint64, err error)
}

// RedisErrorObserver is the optional extension reporting the most recent
// backend error the directory observed (S1M-11 stable window, design §3.3).
// Only network/timeout-class errors count; redis.Nil (a missing key reply) is
// explicitly not an error signal. The repairer consumes it to hold off OnLeave
// cleanup until now − lastRedisErrorAt ≥ node_lease_ttl, so one slow Redis
// failover cannot be misread as the whole cluster dying.
type RedisErrorObserver interface {
	// LastRedisErrorAt returns the wall time of the most recent backend error
	// and whether any error was observed at all.
	LastRedisErrorAt() (time.Time, bool)
}

// ClusterCommandType identifies a cluster control-plane command.
type ClusterCommandType string

const (
	// ClusterCommandDisconnect closes a remote session.
	ClusterCommandDisconnect ClusterCommandType = "disconnect"
	// ClusterCommandSubscribe subscribes a remote session to a channel.
	ClusterCommandSubscribe ClusterCommandType = "subscribe"
	// ClusterCommandUnsubscribe unsubscribes a remote session from a channel.
	ClusterCommandUnsubscribe ClusterCommandType = "unsubscribe"
	// ClusterCommandPublish publishes a payload to a remote session.
	ClusterCommandPublish ClusterCommandType = "publish"
	// ClusterCommandTakeover transfers session ownership to another node incarnation.
	ClusterCommandTakeover ClusterCommandType = "takeover"
	// ClusterCommandReactivateLease explicitly re-activates the original owner
	// after a failed takeover rolled the lease back with a new, monotonically
	// larger epoch. It is never inferred from a directory read.
	ClusterCommandReactivateLease ClusterCommandType = "reactivate_lease"
	// ClusterCommandSurvey runs a cluster-scoped survey.
	ClusterCommandSurvey ClusterCommandType = "survey"
)

// ClusterCommandStatus represents the terminal or in-flight status of a cluster command.
type ClusterCommandStatus string

const (
	// ClusterCommandStatusPending indicates the command has been accepted but not completed.
	ClusterCommandStatusPending ClusterCommandStatus = "pending"
	// ClusterCommandStatusSucceeded indicates the command completed successfully.
	ClusterCommandStatusSucceeded ClusterCommandStatus = "succeeded"
	// ClusterCommandStatusFailed indicates the command completed with an error.
	ClusterCommandStatusFailed ClusterCommandStatus = "failed"
	// ClusterCommandStatusInProgress indicates another owner is already processing the command.
	ClusterCommandStatusInProgress ClusterCommandStatus = "in_progress"
	// ClusterCommandStatusUnknownFinalState indicates the side effect may have happened but no terminal result was observed.
	ClusterCommandStatusUnknownFinalState ClusterCommandStatus = "unknown_final_state"
)

// IsTerminal reports whether the status is a final answer for a command:
// Pending and InProgress only say "still running" and must never be
// consumed as a result by a waiting sender (P1-9) — the side effect may
// still be executing elsewhere, so treating them as terminal turns "no
// answer yet" into a false failure.
func (s ClusterCommandStatus) IsTerminal() bool {
	return s == ClusterCommandStatusSucceeded ||
		s == ClusterCommandStatusFailed ||
		s == ClusterCommandStatusUnknownFinalState
}

// ClusterCommandMetaExcludeSelf is the Metadata key a command broadcaster
// sets to "true" to skip its own node lease while fanning the command out:
// the issuing node has already applied its local share (e.g. its survey
// results) and must not be counted twice.
const ClusterCommandMetaExcludeSelf = "exclude_self"

// ClusterCommand is the transport model for cluster-scoped control-plane operations.
type ClusterCommand struct {
	CommandID           string
	Type                ClusterCommandType
	TargetNodeID        string
	TargetIncarnationID string
	SessionID           string
	Channel             string
	LeaseVersion        uint64
	IssuedAt            time.Time
	// IssuedBy is the NodeID of the command sender, recorded for audit
	// purposes only: it is NOT part of the signed canonical bytes and is
	// forgeable. The security boundary is Signature, not IssuedBy.
	IssuedBy string
	Payload  []byte
	Metadata map[string]string
	// Signature is hex(HMAC-SHA256(canonical(command))) — see
	// internal/cluster/hmac. Commands without a valid signature are rejected
	// by the receiving bus before claiming or handling.
	Signature string
}

// ClusterCommandResult is the normalized result of a cluster command execution.
type ClusterCommandResult struct {
	CommandID     string
	SessionID     string
	NodeID        string
	IncarnationID string
	Status        ClusterCommandStatus
	ErrorCode     string
	ErrorMessage  string
	Metadata      map[string]string
	// IssuedAt is when the answering node emitted the result; verifiers
	// reject results outside the ±30s clock-skew window.
	IssuedAt time.Time
	// Signature is hex(HMAC-SHA256(canonical(result))) — see
	// internal/cluster/hmac. Forged results (unsigned or badly signed) are
	// discarded by the waiting sender as if no reply had arrived.
	Signature string
}
