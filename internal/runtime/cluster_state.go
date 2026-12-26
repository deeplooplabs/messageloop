package runtime

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/lynxland/x/log"

	"github.com/deeplooplabs/messageloop/internal/cluster"
)

const (
	// defaultClusterSessionSnapshotTTL is the snapshot / owner-set TTL.
	defaultClusterSessionSnapshotTTL = 24 * time.Hour
	defaultClusterQueryProjectionTTL = 10 * time.Minute
)

// DefaultResumeWindow is the detached retention window applied when
// cluster.resume_window is not configured (S1M-10, design §3.2 detached
// 保留期): a session left Detached for this long is deregistered (release +
// hub removal). It is deliberately decoupled from the heartbeat configuration
// — session leases carry no TTL anymore, so nothing else times a detached
// session out.
const DefaultResumeWindow = 10 * time.Minute

func (noopSessionDirectory) PutNodeLease(context.Context, *ClusterNodeLease, time.Duration) error {
	return nil
}

func (noopSessionDirectory) GetNodeLease(context.Context, string, string) (*ClusterNodeLease, error) {
	return nil, nil
}

// CompareAndSwapSessionLease on the noop directory always succeeds: there is
// no remote directory to conflict with, so the local sync must never be
// fenced by a lease it cannot even read back.
func (noopSessionDirectory) CompareAndSwapSessionLease(context.Context, *ClusterSessionLease, *ClusterSessionLease, time.Duration) (bool, error) {
	return true, nil
}

// CompareAndSwapSessionState on the noop directory always succeeds, like the
// lease-only CAS above: with no remote directory there is nothing to write
// atomically.
func (noopSessionDirectory) CompareAndSwapSessionState(context.Context, *ClusterSessionLease, *ClusterSessionLease, *ClusterSessionSnapshot, time.Duration, time.Duration) (bool, error) {
	return true, nil
}

func (noopSessionDirectory) GetSessionLease(context.Context, string) (*ClusterSessionLease, error) {
	return nil, nil
}

// GetSessionLeases on the noop directory returns only nils, positionally
// aligned with the input (SessionLeaseBatchGetter): there is no remote
// directory behind the call, so every lease reads as absent.
func (noopSessionDirectory) GetSessionLeases(_ context.Context, sessionIDs []string) ([]*ClusterSessionLease, error) {
	return make([]*ClusterSessionLease, len(sessionIDs)), nil
}

func (noopSessionDirectory) DeleteSessionLease(context.Context, string) error {
	return nil
}

// DeleteSessionLeaseIfOwner on the noop directory never deletes anything:
// there is no remote lease behind the call. Implementing the extension (like
// the SessionStateCompareAndSwapper above) keeps the noop directory drop-in
// for call sites that prefer the atomic path — the caller's remaining local
// cleanup (snapshot deletion) is unaffected by deleted=false.
func (noopSessionDirectory) DeleteSessionLeaseIfOwner(context.Context, string, string, string) (bool, error) {
	return false, nil
}

// ClaimSessionState on the noop directory never claims: there is no remote
// directory to register the session state with (SessionStateClaimer,
// S1M-09). claimed=false tells the S1M-10 call sites to keep the legacy
// two-step path, which on the noop directory always succeeds — the local
// sync must never be fenced by a state it cannot even read back.
func (noopSessionDirectory) ClaimSessionState(context.Context, *ClusterSessionLease, *ClusterSessionSnapshot, time.Duration) (bool, uint64, error) {
	return false, 0, nil
}

// ReleaseSessionState on the noop directory never releases anything: there
// is no remote state behind the call (SessionStateReleaser, S1M-09), and
// released=false keeps the S1M-10 call sites on their legacy cleanup path.
func (noopSessionDirectory) ReleaseSessionState(context.Context, string, ClusterNodeProjection, string, string) (bool, error) {
	return false, nil
}

func (noopSessionDirectory) PutSessionSnapshot(context.Context, *ClusterSessionSnapshot, time.Duration) error {
	return nil
}

func (noopSessionDirectory) GetSessionSnapshot(context.Context, string) (*ClusterSessionSnapshot, error) {
	return nil, nil
}

func (noopSessionDirectory) DeleteSessionSnapshot(context.Context, string) error {
	return nil
}

// SessionStateCleaner on the noop directory never begins a cleanup: there is
// no remote record or owner set behind the call (S1M-11 — zero values), so no
// node can ever claim the executor role against a noop directory.
func (noopSessionDirectory) TryBeginSessionCleanup(context.Context, string, string) (bool, time.Time, int, error) {
	return false, time.Time{}, 0, nil
}

// AdvanceSessionCleanup on the noop directory is a no-op advance: no record
// exists, so the cleanup already reports done.
func (noopSessionDirectory) AdvanceSessionCleanup(context.Context, string, string, time.Time, int) (int, int, error) {
	return cluster.CleanupPhaseDone, 0, nil
}

// ListOwnerSessions on the noop directory returns an empty enumeration: there
// is no owner set behind the call (OwnerSessionLister, S1M-11).
func (noopSessionDirectory) ListOwnerSessions(context.Context, string, string) ([]string, error) {
	return nil, nil
}

// ReleaseSessionStates on the noop directory releases nothing (the
// SessionStateBatchReleaser mirror of ReleaseSessionState above): every
// element reads as already-absent, positionally aligned with the input.
func (noopSessionDirectory) ReleaseSessionStates(_ context.Context, leases []*ClusterSessionLease, _ ClusterNodeProjection) ([]bool, error) {
	results := make([]bool, len(leases))
	for i := range results {
		results[i] = true
	}
	return results, nil
}

// TouchOwnerSessions on the noop directory is a no-op: there is no owner set
// to refresh (OwnerSessionSetRefresher, S1M-11).
func (noopSessionDirectory) TouchOwnerSessions(context.Context, string, string, time.Duration) error {
	return nil
}

func (noopSessionDirectory) AddUserSession(context.Context, string, string, string, time.Duration) error {
	return nil
}

func (noopSessionDirectory) RemoveUserSession(context.Context, string, string, string) error {
	return nil
}

func (noopSessionDirectory) ListUserSessions(context.Context, string, string) ([]string, error) {
	return nil, nil
}

func (noopClusterCommandBus) SetHandler(ClusterCommandHandler) {}

func (noopClusterCommandBus) SendCommand(context.Context, *ClusterCommand) (*ClusterCommandResult, error) {
	return nil, ErrClusterCommandUnsupported
}

func (noopClusterCommandBus) BroadcastCommand(context.Context, *ClusterCommand) ([]*ClusterCommandResult, error) {
	return nil, ErrClusterCommandUnsupported
}

func (noopClusterQueryStore) AdjustChannelSubscriptions(context.Context, string, int64, time.Duration) error {
	return nil
}

func (noopClusterQueryStore) ReplaceNodeChannels(context.Context, map[string]int64, time.Duration) error {
	return nil
}

func (noopClusterQueryStore) ListChannels(context.Context) ([]ClusterChannelInfo, error) {
	return nil, nil
}

func (noopClusterQueryStore) ListNodeProjections(context.Context) ([]ClusterNodeProjection, error) {
	return nil, nil
}

func (noopClusterQueryStore) DeleteNodeProjection(context.Context, string, string) error {
	return nil
}

// SessionDirectory returns the cluster session directory adapter.
func (r *Cluster) SessionDirectory() SessionDirectory {
	if r == nil {
		return &noopSessionDirectory{}
	}
	return r.deps.SessionDirectory
}

// SessionDirectory returns the node's cluster session directory (a noop when
// the cluster is disabled). Exported for integrations and tests.
func (n *Node) SessionDirectory() SessionDirectory {
	return n.clusterSessionDirectory()
}

// CommandBus returns the cluster command bus adapter.
func (r *Cluster) CommandBus() ClusterCommandBus {
	if r == nil {
		return &noopClusterCommandBus{}
	}
	return r.deps.CommandBus
}

// QueryStore returns the cluster query store adapter.
func (r *Cluster) QueryStore() ClusterQueryStore {
	if r == nil {
		return &noopClusterQueryStore{}
	}
	return r.deps.QueryStore
}

// ClusterEnabled reports whether distributed control-plane behavior is enabled.
func (n *Node) ClusterEnabled() bool {
	return n.cluster != nil && n.cluster.Enabled()
}

// ClusterNodeID returns the configured cluster node identifier.
func (n *Node) ClusterNodeID() string {
	if n.cluster == nil {
		return ""
	}
	return n.cluster.NodeID()
}

// ClusterIncarnationID returns the generated cluster incarnation identifier.
func (n *Node) ClusterIncarnationID() string {
	if n.cluster == nil {
		return ""
	}
	return n.cluster.IncarnationID()
}

func (n *Node) clusterSessionDirectory() SessionDirectory {
	if n.cluster == nil {
		return &noopSessionDirectory{}
	}
	return n.cluster.SessionDirectory()
}

func (n *Node) clusterCommandBus() ClusterCommandBus {
	if n.cluster == nil {
		return &noopClusterCommandBus{}
	}
	return n.cluster.CommandBus()
}

func (n *Node) clusterQueryStore() ClusterQueryStore {
	if n.cluster == nil {
		return &noopClusterQueryStore{}
	}
	return n.cluster.QueryStore()
}

// syncClusterSessionState writes the cluster-visible lease and snapshot for a
// client session (AddClient, subscription saga, the connect-path sync). The
// lease is never blindly PUT: it is claimed or refreshed with an atomic
// compare step so a fencing taken over by another node is never written back
// (KD-K4). A refresh keeps the lease version unchanged; only
// resumeRemoteSession bumps it during a cross-node takeover.
//
// S1M-10 cutover (design §3.2 注册/订阅变化):
//   - Directories implementing SessionStateClaimer serve EVERY sync through
//     the one-round-trip claim script — an absent lease is registered (lease
//     without TTL + snapshot + owner-set join + user-index entry in one
//     pipeline), a same-fence re-entry refreshes the snapshot idempotently,
//     and any other fencing refuses without touching a key. No leading GET.
//   - The refusal falls through to the legacy classification below: the noop
//     directory keeps its S1M-09 contract (claimed=false → legacy path, which
//     always succeeds there), and a real directory's refusal is a fence
//     mismatch that the same classification reports as ErrSessionFenced.
//   - The legacy path (fakes, noop) also reads nothing first: it CASes with
//     the locally adopted fencing as the expected state. A lost CAS triggers
//     exactly one GET to classify the failure (nil → claim re-entry, foreign
//     or newer fencing → ErrSessionFenced, same-fence → one retry CAS).
func (n *Node) syncClusterSessionState(ctx context.Context, client *Client) error {
	if !n.ClusterEnabled() || client == nil {
		return nil
	}

	directory := n.clusterSessionDirectory()
	desired := n.clusterSessionLease(client)
	snapshot := n.clusterSessionSnapshot(client)

	// Registration / same-fence re-entry in one round trip (SessionStateClaimer,
	// S1M-09): the claim script allocates the epoch for an absent lease, joins
	// the owner set and the user index in the same pipeline, and refuses any
	// other fencing without writing. The returned version is the epoch actually
	// granted; AdoptLeaseVersion records it.
	if claimer, ok := directory.(SessionStateClaimer); ok {
		claimed, leaseVersion, err := claimer.ClaimSessionState(ctx, desired, snapshot, defaultClusterSessionSnapshotTTL)
		if err != nil {
			return err
		}
		if claimed {
			client.AdoptLeaseVersion(leaseVersion)
			// S1M-11: the ownership write won before the hub import — mark it
			// so the self-audit's orphan branch never sees this session.
			n.markRecentClaim(client.SessionID())
			return nil
		}
		// Refused: the lease exists with a non-matching fencing. The noop
		// directory must keep its legacy path (S1M-09: claimed=false there
		// means "no remote state", and the legacy CAS always succeeds), and a
		// real directory's refusal is classified by the same fallback below.
	}

	// Refresh path: no leading GET — the locally adopted fencing (node,
	// incarnation, lease version) IS the expected state (design §3.2 订阅变化).
	ok, err := n.compareAndSwapSessionState(ctx, directory, desired, desired, snapshot)
	if err != nil {
		return err
	}
	if ok {
		client.AdoptLeaseVersion(desired.LeaseVersion)
		n.markRecentClaim(client.SessionID())
		return nil
	}
	return n.classifySyncCASFailure(ctx, client, directory, desired, snapshot)
}

// classifySyncCASFailure runs after a lost refresh CAS and spends exactly one
// GET to decide the outcome (design §3.2 订阅变化 fallback):
//   - the lease is absent → the session was never registered (or was
//     released): re-enter through the claim path — the claimer's script, or
//     the legacy CAS(nil) for directories without the extension. A lost claim
//     counts towards bind_fenced_total, exactly like the old first-registration
//     CAS(nil) failure.
//   - the lease names another node incarnation, or a version newer than the
//     local one → this attachment is fenced (3502 path): count
//     bind_refresh_fail_total and refuse without writing anything back.
//   - the lease still names this fencing → a transient compare loss: one
//     retry CAS with the observed record as expected. A local version greater
//     than the observed one is the local-takeover path: the directory CAS
//     allocates the next monotonic epoch for it.
func (n *Node) classifySyncCASFailure(ctx context.Context, client *Client, directory SessionDirectory, desired *ClusterSessionLease, snapshot *ClusterSessionSnapshot) error {
	current, err := directory.GetSessionLease(ctx, desired.SessionID)
	if err != nil {
		return err
	}

	// Absent lease → claim re-entry (§2).
	if current == nil {
		if claimer, ok := directory.(SessionStateClaimer); ok {
			claimed, leaseVersion, claimErr := claimer.ClaimSessionState(ctx, desired, snapshot, defaultClusterSessionSnapshotTTL)
			if claimErr != nil {
				return claimErr
			}
			if claimed {
				client.AdoptLeaseVersion(leaseVersion)
				return nil
			}
		}
		// Legacy CAS(nil) claim (fakes, noop).
		ok, claimErr := n.compareAndSwapSessionState(ctx, directory, nil, desired, snapshot)
		if claimErr != nil {
			return claimErr
		}
		if !ok {
			if n.metrics != nil {
				n.metrics.BindFencedTotal.Inc()
			}
			return ErrSessionFenced
		}
		client.AdoptLeaseVersion(desired.LeaseVersion)
		return nil
	}

	// The directory records a different fencing (another node's CAS won the
	// session): this attachment is fenced and must not write anything back.
	if current.NodeID != n.ClusterNodeID() || current.IncarnationID != n.ClusterIncarnationID() {
		if n.metrics != nil {
			n.metrics.BindRefreshFailTotal.Inc()
		}
		return ErrSessionFenced
	}
	// A directory version newer than the local one means this attachment is
	// stale (a newer generation already synced).
	if current.LeaseVersion > desired.LeaseVersion {
		if n.metrics != nil {
			n.metrics.BindRefreshFailTotal.Inc()
		}
		return ErrSessionFenced
	}

	// Same fencing (equal or locally-newer version): one retry CAS with the
	// observed record as expected. An equal version is the same-fence refresh
	// (lease version unchanged); a strictly greater local version allocates
	// the next epoch (the local-takeover path). The CAS writes the granted
	// epoch into desired.LeaseVersion, so the client adopts what landed.
	ok, err := n.compareAndSwapSessionState(ctx, directory, current, desired, snapshot)
	if err != nil {
		return err
	}
	if !ok {
		if n.metrics != nil {
			n.metrics.BindRefreshFailTotal.Inc()
		}
		return ErrSessionFenced
	}
	client.AdoptLeaseVersion(desired.LeaseVersion)
	return nil
}

// compareAndSwapSessionState runs the lease CAS and the snapshot write as one
// atomic step when the directory implements SessionStateCompareAndSwapper
// (the Redis directory does, via a single Lua script; PR-KA-D10 §1.2).
// Directories without the extension fall back to the two-step CAS +
// PutSessionSnapshot, which is NOT atomic: a stale in-flight refresh can land
// its snapshot after another node won the lease between the two writes. That
// residual window is accepted for the fakes and the noop directory; the
// production Redis path never takes it.
func (n *Node) compareAndSwapSessionState(ctx context.Context, directory SessionDirectory, expected, desired *ClusterSessionLease, snapshot *ClusterSessionSnapshot) (bool, error) {
	// S1M-10: session leases carry no TTL, so the leaseTTL argument is 0 —
	// the signature stays (S1M-09 ruled the parameter ignored by the
	// production backends) so the optional-interface shape is unchanged.
	if cas, ok := directory.(SessionStateCompareAndSwapper); ok {
		return cas.CompareAndSwapSessionState(ctx, expected, desired, snapshot, 0, defaultClusterSessionSnapshotTTL)
	}
	ok, err := directory.CompareAndSwapSessionLease(ctx, expected, desired, 0)
	if err != nil || !ok {
		return ok, err
	}
	return true, directory.PutSessionSnapshot(ctx, snapshot, defaultClusterSessionSnapshotTTL)
}

// deleteClusterSessionState ends a session's cluster-visible state (the close
// path and the resume_window expiry). S1M-10 cutover (design §3.2 注销):
// directories implementing SessionStateReleaser pay ONE owner-exact round
// trip — lease, snapshot and offsets are deleted and the owner-set / user-set
// members are SREM'd inside the release script; a lease re-owned by a
// concurrent takeover is never touched (released=false, nothing written).
// namespace/userID key the user-set entry; an empty userID makes the script
// SREM the owner set as KEYS[5] (idempotent — the member must go regardless),
// matching the design's anonymous-session rule.
//
// Directories without the extension keep the legacy path whole.
func (n *Node) deleteClusterSessionState(ctx context.Context, sessionID, namespace, userID string) error {
	if !n.ClusterEnabled() || sessionID == "" {
		return nil
	}

	directory := n.clusterSessionDirectory()

	if releaser, ok := directory.(SessionStateReleaser); ok {
		_, err := releaser.ReleaseSessionState(ctx, sessionID, ClusterNodeProjection{
			NodeID:        n.ClusterNodeID(),
			IncarnationID: n.ClusterIncarnationID(),
		}, namespace, userID)
		return err
	}

	// Ownership pre-check (fast path): only delete state that this node
	// incarnation owns, or whose lease is already gone. A fresh lease
	// identifying another node incarnation means the session is still being
	// served there, and the state must be left intact.
	lease, err := directory.GetSessionLease(ctx, sessionID)
	if err != nil {
		return err
	}
	if lease != nil &&
		(lease.NodeID != "" || lease.IncarnationID != "") &&
		(lease.NodeID != n.ClusterNodeID() || lease.IncarnationID != n.ClusterIncarnationID()) {
		return nil
	}

	// Review 2026-09-14 #14: the GET above and the delete below must not be a
	// read-then-unconditional-DEL pair — between the two steps a peer's resume
	// CAS can re-own the lease (lease_version+1, new owner), and the stale
	// reader's DEL would then delete the NEW owner's fencing, re-opening the
	// session to yet another takeover (double takeover). When the directory
	// offers the atomic compare-and-delete, the delete only lands while the
	// lease still names this node incarnation. Directories without the
	// extension keep the plain delete (fakes, noop).
	if ownerDeleter, ok := directory.(SessionLeaseOwnerDeleter); ok {
		if _, err := ownerDeleter.DeleteSessionLeaseIfOwner(ctx, sessionID, n.ClusterNodeID(), n.ClusterIncarnationID()); err != nil {
			return err
		}
	} else if err := directory.DeleteSessionLease(ctx, sessionID); err != nil {
		return err
	}
	// The snapshot carries no fencing of its own and is cleaned up as before.
	return directory.DeleteSessionSnapshot(ctx, sessionID)
}

func (n *Node) adjustClusterChannelSubscriptions(ctx context.Context, channel string, delta int64) error {
	if !n.ClusterEnabled() || channel == "" || delta == 0 {
		return nil
	}
	return n.clusterQueryStore().AdjustChannelSubscriptions(ctx, channel, delta, defaultClusterQueryProjectionTTL)
}

func (n *Node) clusterSessionLease(client *Client) *ClusterSessionLease {
	id := client.SnapshotIdentity()

	leaseVersion := id.LeaseVersion
	if leaseVersion == 0 {
		leaseVersion = 1
	}

	return &ClusterSessionLease{
		SessionID:      id.SessionID,
		NodeID:         n.ClusterNodeID(),
		IncarnationID:  n.ClusterIncarnationID(),
		UserID:         id.UserID,
		Namespace:      id.Namespace,
		ClientID:       id.ClientID,
		LeaseVersion:   leaseVersion,
		Authenticated:  id.Authenticated,
		ConnectedAt:    id.ConnectedAt.UnixMilli(),
		LastActivityAt: id.LastActivity.UnixMilli(),
	}
}

func (n *Node) clusterSessionSnapshot(client *Client) *ClusterSessionSnapshot {
	id := client.SnapshotIdentity()
	channels := client.SubscribedChannels()
	authenticated := id.Authenticated
	sessionID := id.SessionID
	userID := id.UserID
	clientID := id.ClientID
	protocol := id.Protocol
	connectedAt := id.ConnectedAt.UnixMilli()

	sort.Strings(channels)
	subscriptions := make([]ClusterSubscriptionSnapshot, 0, len(channels))
	// Per-channel last delivered offset: read back from the hub subscriber
	// record (the same re-read pattern as the ephemeral flag). Zero offsets
	// (nothing delivered, or transient-only) are omitted from the snapshot.
	channelOffsets := make(map[string]uint64, len(channels))
	for _, channel := range channels {
		ephemeral := false
		var deliveredOffset uint64
		if sub, ok := n.hub.LookupSubscriber(channel, client); ok {
			ephemeral = sub.Ephemeral
			deliveredOffset = sub.DeliveredOffset
		}
		subscriptions = append(subscriptions, ClusterSubscriptionSnapshot{Channel: channel, Ephemeral: ephemeral})
		if deliveredOffset > 0 {
			channelOffsets[channel] = deliveredOffset
		}
	}

	snapshot := &ClusterSessionSnapshot{
		SessionID:     sessionID,
		UserID:        userID,
		Namespace:     id.Namespace,
		ClientID:      clientID,
		Authenticated: authenticated,
		Protocol:      protocol,
		ConnectedAt:   connectedAt,
		Subscriptions: subscriptions,
		// ChannelOffsets feeds the exact cross-node resume: the resuming
		// node recovers from ChannelOffsets[ch]+1 (see the field comment).
		ChannelOffsets: channelOffsets,
		// BrokerEpoch lets the resuming node detect broker history
		// invalidation across the resume (see the field comment).
		AuthContext: map[string]string{
			"user_id":   userID,
			"client_id": clientID,
			"protocol":  protocol,
		},
		UpdatedAt: time.Now(),
	}
	if id.Namespace != "" {
		snapshot.AuthContext["namespace"] = id.Namespace
	}
	if n.broker != nil {
		snapshot.BrokerEpoch = n.broker.Epoch()
	}
	return snapshot
}

// recentClaims tracks the session IDs whose lease ownership this node
// incarnation recently won (claim, same-fence CAS, takeover CAS). The node
// self-audit (S1M-11 §3) skips them in its orphan branch: between a winning
// ownership write and the hub import (AddClient / the resume commit) there is
// a window where the owner set already names the session but the hub does not
// — a mid-import session is not an orphan, and releasing it would rip the
// state out from under the in-flight takeover (observed live by the takeover
// race tests). Entries age out after DefaultSelfAuditMinAge, so a genuinely
// orphaned session (a lost release) becomes auditable one floor later.
type recentClaims struct {
	mu      sync.Mutex
	entries map[string]time.Time
}

func newRecentClaims() *recentClaims {
	return &recentClaims{entries: make(map[string]time.Time)}
}

// mark records one ownership win and prunes expired entries.
func (r *recentClaims) mark(sessionID string, now time.Time, window time.Duration) {
	if sessionID == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, at := range r.entries {
		if now.Sub(at) >= window {
			delete(r.entries, id)
		}
	}
	r.entries[sessionID] = now
}

// contains reports whether the session won ownership inside the window.
func (r *recentClaims) contains(sessionID string, now time.Time, window time.Duration) bool {
	if sessionID == "" {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	at, ok := r.entries[sessionID]
	return ok && now.Sub(at) < window
}

// ClusterNodeLeaseManagerConfig configures the generic node lease renewer.
type ClusterNodeLeaseManagerConfig struct {
	NodeID        string
	IncarnationID string
	// TTL is the node lease liveness horizon (S1M-11: cluster.node_lease_ttl,
	// default 20s). It is the window peers allow before judging this
	// incarnation departed.
	TTL time.Duration
	// RenewInterval is the renewal period; when unset it derives from the
	// lease TTL (S1M-11: TTL/4, i.e. 5s at the default TTL) so the lease is
	// refreshed well inside the horizon peers watch.
	RenewInterval time.Duration
}

// NewClusterNodeLeaseManager creates a generic node lease renewer backed by SessionDirectory.
func NewClusterNodeLeaseManager(directory SessionDirectory, cfg ClusterNodeLeaseManagerConfig) ClusterNodeLeaseManager {
	if directory == nil || cfg.NodeID == "" || cfg.IncarnationID == "" {
		return &noopClusterNodeLeaseManager{}
	}
	if cfg.TTL <= 0 {
		cfg.TTL = DefaultNodeLeaseTTL
	}
	if cfg.RenewInterval <= 0 {
		cfg.RenewInterval = nodeLeaseRenewInterval(cfg.TTL)
	}
	return &clusterNodeLeaseManager{
		directory: directory,
		config:    cfg,
	}
}

// nodeLeaseRenewInterval derives the renewal period from the lease TTL
// (S1M-11: TTL/4). A degenerate TTL below 4s keeps a 1s floor so the renewer
// never spins.
func nodeLeaseRenewInterval(ttl time.Duration) time.Duration {
	interval := ttl / 4
	if interval <= 0 {
		interval = time.Second
	}
	return interval
}

type clusterNodeLeaseManager struct {
	directory SessionDirectory
	config    ClusterNodeLeaseManagerConfig
	// metrics is optional, injected via SetMetrics (the command bus SetMetrics
	// precedent); nil disables metric accounting.
	metrics *Metrics

	mu     sync.Mutex
	cancel context.CancelFunc
	wg     sync.WaitGroup
	start  bool
	stop   bool

	// renewMu guards the consecutive-renewal-failure state shared by the
	// Start caller (first renewal) and the loop goroutine.
	renewMu            sync.Mutex
	renewFailureStreak int
	renewEscalated     bool
}

// SetMetrics wires the shared Prometheus registry handle into the manager.
// It is injected by type assertion where the node attaches its cluster (the
// same optional-interface pattern cmd/server uses for the command bus),
// because the manager is assembled in cmd wiring without a metrics handle.
func (m *clusterNodeLeaseManager) SetMetrics(metrics *Metrics) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.metrics = metrics
}

// renewEscalationThreshold returns the number of consecutive renewal failures
// after which the failure escalates from Warn to Error. One failure per
// RenewInterval means a streak of this length has spanned a full lease TTL —
// exactly the horizon after which every peer's membership SCAN expires this
// node's lease and the repairer's OnLeave starts the three-phase cleanup of
// its session fencing (review 2026-09-14 #8; with the S1M-11 defaults, TTL
// 20s / interval TTL/4 = 5s, that is 4 consecutive failures).
func (m *clusterNodeLeaseManager) renewEscalationThreshold() int {
	ttl := m.config.TTL
	interval := m.config.RenewInterval
	if ttl <= 0 {
		ttl = DefaultNodeLeaseTTL
	}
	if interval <= 0 {
		interval = nodeLeaseRenewInterval(ttl)
	}
	if threshold := int(ttl / interval); threshold > 1 {
		return threshold
	}
	return 1
}

// recordRenewal accounts one renewal outcome. Each failure bumps the
// consecutive-failure streak and messageloop_cluster_node_lease_renew_failures_total;
// once the streak spans one lease TTL the log escalates from Warn to Error —
// the minimum upgrade that lets operations notice a node whose peers are
// about to (or already do) treat it as departed. The first success after a
// streak resets the state and logs recovery. Note: this is observability
// only — auto-disconnecting this node's own sessions on a broken renewal is
// a behavior change left to a follow-up task (review #8 semantic part).
func (m *clusterNodeLeaseManager) recordRenewal(ctx context.Context, err error) {
	m.renewMu.Lock()
	if err == nil {
		streak, escalated := m.renewFailureStreak, m.renewEscalated
		m.renewFailureStreak = 0
		m.renewEscalated = false
		m.renewMu.Unlock()
		if escalated {
			log.InfoContext(ctx, "cluster node lease renewal recovered",
				"node_id", m.config.NodeID, "incarnation_id", m.config.IncarnationID,
				"consecutive_failures", streak)
		}
		return
	}
	m.renewFailureStreak++
	streak := m.renewFailureStreak
	if m.metrics != nil {
		m.metrics.ClusterNodeLeaseRenewFailures.Inc()
	}
	m.renewEscalated = streak >= m.renewEscalationThreshold()
	escalated := m.renewEscalated
	m.renewMu.Unlock()

	if escalated {
		log.ErrorContext(ctx, "cluster node lease renewal failing for at least one lease TTL; peers will treat this node as departed and reap its session fencing",
			err, "node_id", m.config.NodeID, "incarnation_id", m.config.IncarnationID,
			"consecutive_failures", streak)
		return
	}
	log.WarnContext(ctx, "cluster node lease renewal failed",
		"node_id", m.config.NodeID, "incarnation_id", m.config.IncarnationID, "error", err)
}

func (m *clusterNodeLeaseManager) Start(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.start {
		return nil
	}
	leaseCtx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.start = true

	if err := m.renewOnce(leaseCtx); err != nil {
		cancel()
		m.cancel = nil
		m.start = false
		return err
	}

	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		ticker := time.NewTicker(m.config.RenewInterval)
		defer ticker.Stop()
		for {
			select {
			case <-leaseCtx.Done():
				return
			case <-ticker.C:
				m.recordRenewal(leaseCtx, m.renewOnce(leaseCtx))
			}
		}
	}()

	return nil
}

func (m *clusterNodeLeaseManager) Shutdown(ctx context.Context) error {
	m.mu.Lock()
	if m.stop {
		m.mu.Unlock()
		return nil
	}
	m.stop = true
	if m.cancel != nil {
		m.cancel()
	}
	m.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		m.wg.Wait()
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return nil
	}
}

// renewOnce refreshes the node lease and — S1M-11 (OwnerSessionSetRefresher),
// closing the promise the owner-set key comment has carried since S1M-09 —
// the TTL of this incarnation's owner session set, so the cleanup-failure
// backstop horizon of the set tracks the renewal liveness instead of the last
// ownership write. The refresh is best-effort: a failure only warns (the
// renewal outcome itself is accounted by recordRenewal).
func (m *clusterNodeLeaseManager) renewOnce(ctx context.Context) error {
	lease := &ClusterNodeLease{
		NodeID:        m.config.NodeID,
		IncarnationID: m.config.IncarnationID,
		StartedAt:     time.Now(),
		ExpiresAt:     time.Now().Add(m.config.TTL),
	}
	if err := m.directory.PutNodeLease(ctx, lease, m.config.TTL); err != nil {
		return err
	}
	if refresher, ok := m.directory.(cluster.OwnerSessionSetRefresher); ok {
		if err := refresher.TouchOwnerSessions(ctx, m.config.NodeID, m.config.IncarnationID, defaultClusterSessionSnapshotTTL); err != nil {
			log.WarnContext(ctx, "failed to refresh the owner session set TTL alongside the node lease",
				err, "node_id", m.config.NodeID, "incarnation_id", m.config.IncarnationID)
		}
	}
	return nil
}
