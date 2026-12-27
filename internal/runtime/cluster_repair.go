package runtime

import (
	"context"
	"math/rand"
	"sync"
	"time"

	"github.com/deeplooplabs/messageloop/internal/cluster"
	"github.com/deeplooplabs/messageloop/internal/log"
	"github.com/deeplooplabs/messageloop/internal/occupancy"
)

// Defaults for the cluster control-plane periods and windows (S1M-11, design
// §3.3 检测 and §3.2 自审). cmd wiring parses the cluster.* config keys into
// these; NewClusterRepairer applies them when a value arrives unset.
const (
	// DefaultNodeLeaseTTL is the node lease liveness horizon
	// (cluster.node_lease_ttl): the window after which peers judge a silent
	// incarnation departed. It is also the stable window a directory error
	// must have aged past before OnLeave cleanup may fire.
	DefaultNodeLeaseTTL = 20 * time.Second
	// DefaultMembershipInterval is the base period of the node-lease SCAN
	// that drives membership OnLeave (cluster.membership_interval); each tick
	// is jittered by ±20%.
	DefaultMembershipInterval = 2 * time.Second
	// DefaultReconcileInterval is the period of the projection republish and
	// the node self-audit (cluster.reconcile_interval).
	DefaultReconcileInterval = 30 * time.Second
	// DefaultPresenceGrace is the phase-2 boundary of the three-phase death
	// cleanup (cluster.presence_grace): T0 + presence_grace is when a dead
	// incarnation's presence is removed and synthetic leaves emitted —
	// sessions recovered elsewhere inside the grace never observe a leave.
	DefaultPresenceGrace = 60 * time.Second
	// DefaultLeaveRate caps the synthetic presence leaves of the cleanup
	// phase 2 (cluster.leave_rate), per second.
	DefaultLeaveRate = 2000
	// DefaultSelfAuditMinAge is the registration-age floor under which a
	// local session missing from the node's owner set is skipped by the
	// self-audit (a registration may simply still be in flight).
	DefaultSelfAuditMinAge = 30 * time.Second
)

const (
	// clusterMembershipJitterFraction is the ± fraction applied to the
	// membership SCAN period so nodes do not synchronize their scans.
	clusterMembershipJitterFraction = 0.2
	// cleanupRetryDelay paces the executor loop after a failed claim or a
	// failed segment; the membership beats relay the same entries anyway.
	cleanupRetryDelay = time.Second
	// cleanupWaitChunk bounds each boundary wait so the executor's lock is
	// re-claimed (and thereby renewed) well inside its TTL.
	cleanupWaitChunk = 30 * time.Second
	// cleanupReleaseBatch is the pipeline batch of the phase-3 release sweep
	// (design §3.2: 批量执行 releaseSessionState，pipeline 100).
	cleanupReleaseBatch = 100
	// cleanupLeaseReadBatch is the MGET batch of the owner-set lease reads.
	cleanupLeaseReadBatch = 500
)

// ClusterRepairerConfig configures the single cluster repair loop.
type ClusterRepairerConfig struct {
	// Interval is the period of the projection/self-audit work
	// (cluster.reconcile_interval, default 30s).
	Interval time.Duration
	// MembershipInterval is the base period of the node-lease SCAN driving
	// OnLeave (cluster.membership_interval, default 2s, ±20% jitter per
	// tick).
	MembershipInterval time.Duration
	// NodeLeaseTTL is the node lease liveness horizon
	// (cluster.node_lease_ttl, default 20s). It sizes the stable window of
	// the OnLeave trigger: cleanup may only fire when the last directory
	// error is at least this old (design §3.3:281).
	NodeLeaseTTL time.Duration
	// PresenceGrace is the phase-2 boundary of the three-phase death cleanup
	// (cluster.presence_grace, default 60s).
	PresenceGrace time.Duration
	// CleanupResumeWindow is the phase-3 boundary (T0 + resume_window of the
	// dead-node cleanup). When unset it derives from the wired node's
	// ResumeWindow (cluster.resume_window), else the DefaultResumeWindow.
	CleanupResumeWindow time.Duration
	// LeaveRate caps synthetic presence leaves per second during the phase-2
	// sweep (cluster.leave_rate, default 2000).
	LeaveRate int
	// SelfAuditMinAge is the registration-age floor of the self-audit skip
	// branch (default 30s). A negative value disables the floor (every local
	// session is audited regardless of age) — the test/sim escape hatch.
	SelfAuditMinAge time.Duration
	// NodeID and IncarnationID identify this node; the repairer never fires
	// OnLeave for its own incarnation. When the repairer is constructed with
	// a *Node, the node's identity takes precedence.
	NodeID        string
	IncarnationID string
	// OnLeave, when set, is invoked by the cleanup executor once its T0
	// (death confirmed + cleanup record written) is committed. It exists for
	// tests and optional integrations; the cleanup itself does not depend on
	// it.
	OnLeave func(nodeID, incarnationID string)
	// Now overrides the wall clock (deterministic tests / the fencing sim).
	// A set Now switches the repairer into event-driven mode: cleanup steps
	// never block on real sleeps — every membership beat re-evaluates the
	// pending cleanups against the injected clock instead. Nil → time.Now.
	Now func() time.Time
}

// NewClusterRepairer creates the single cluster repairer (PR-KA-B4): one
// lifecycle component, one ticker, driving projection republish, dead
// projection reaping, the node self-audit, and membership OnLeave with the
// three-phase dead-node cleanup (S1M-11).
// node and store may be nil (projection work and the self-audit's hub
// reconciliation are skipped); a directory without lease enumeration,
// owner-set listing, or the cleanup coordinator disables the corresponding
// work. A repairer with no work to do at all is a no-op.
func NewClusterRepairer(node *Node, directory SessionDirectory, store ClusterQueryStore, cfg ClusterRepairerConfig) ClusterRepairer {
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultReconcileInterval
	}
	if cfg.MembershipInterval <= 0 {
		cfg.MembershipInterval = DefaultMembershipInterval
	}
	if cfg.NodeLeaseTTL <= 0 {
		cfg.NodeLeaseTTL = DefaultNodeLeaseTTL
	}
	if cfg.PresenceGrace <= 0 {
		cfg.PresenceGrace = DefaultPresenceGrace
	}
	if cfg.LeaveRate <= 0 {
		cfg.LeaveRate = DefaultLeaveRate
	}
	if cfg.SelfAuditMinAge == 0 {
		cfg.SelfAuditMinAge = DefaultSelfAuditMinAge
	}
	if cfg.CleanupResumeWindow <= 0 {
		if node != nil {
			cfg.CleanupResumeWindow = node.ResumeWindow()
		}
		if cfg.CleanupResumeWindow <= 0 {
			cfg.CleanupResumeWindow = DefaultResumeWindow
		}
	}
	sessionLister, _ := directory.(ClusterSessionLeaseLister)
	nodeLister, _ := directory.(ClusterNodeLeaseLister)
	cleaner, _ := directory.(cluster.SessionStateCleaner)
	ownerLister, _ := directory.(cluster.OwnerSessionLister)
	noLeaseWork := directory == nil || (sessionLister == nil && nodeLister == nil && cleaner == nil && ownerLister == nil)
	noProjectionWork := node == nil || store == nil
	noSelfAuditWork := node == nil || ownerLister == nil
	if noLeaseWork && noProjectionWork && noSelfAuditWork {
		return &noopClusterRepairer{}
	}
	return &clusterRepairer{
		node:          node,
		directory:     directory,
		sessionLister: sessionLister,
		nodeLister:    nodeLister,
		cleaner:       cleaner,
		ownerLister:   ownerLister,
		store:         store,
		cfg:           cfg,
		rand:          rand.New(rand.NewSource(time.Now().UnixNano())),
		pending:       make(map[nodeIncarnation]*cleanupEntry),
	}
}

type clusterRepairer struct {
	node          *Node
	directory     SessionDirectory
	sessionLister ClusterSessionLeaseLister
	nodeLister    ClusterNodeLeaseLister
	// cleaner coordinates the three-phase death cleanup (record + execution
	// lock); nil keeps the legacy immediate OnLeave invalidation.
	cleaner cluster.SessionStateCleaner
	// ownerLister enumerates ONE owner session set (SSCAN face, S1M-11); the
	// cleanup segments and the self-audit traverse only single sets.
	ownerLister cluster.OwnerSessionLister
	store       ClusterQueryStore
	cfg         ClusterRepairerConfig
	rand        *rand.Rand

	mu     sync.Mutex
	cancel context.CancelFunc
	wg     sync.WaitGroup
	start  bool
	stop   bool

	// membership tracks the (NodeID, IncarnationID) set seen alive on the
	// previous SCAN beat. The first beat only primes the set: a repairer that
	// starts after a peer died must not fire OnLeave for incarnations it has
	// never seen alive.
	membershipMu sync.Mutex
	alive        map[nodeIncarnation]struct{}
	primed       bool

	// pending tracks departed incarnations whose three-phase cleanup has not
	// finished. Every membership beat re-attempts executor pickup for them —
	// the relay that lets a successor continue from the recorded phase after
	// the previous executor died with its lock (design §3.2:210).
	cleanupMu sync.Mutex
	pending   map[nodeIncarnation]*cleanupEntry
}

// cleanupEntry is one pending dead-incarnation cleanup. running claims the
// executor loop (production) or the inline deterministic step, so beats skip
// entries already being worked on. fired pins the OnLeave callback to the
// first executor grant of this entry (exactly once per observing node).
type cleanupEntry struct {
	nodeID        string
	incarnationID string

	mu      sync.Mutex
	running bool
	fired   bool
}

func (e *cleanupEntry) claimRunning() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.running {
		return false
	}
	e.running = true
	return true
}

func (e *cleanupEntry) releaseRunning() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.running = false
}

// markFired reports whether the caller is the first to fire the entry's
// OnLeave callback.
func (e *cleanupEntry) markFired() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fired {
		return false
	}
	e.fired = true
	return true
}

// nodeIncarnation identifies one (NodeID, IncarnationID) pair of the
// membership view and the cleanup relay set.
type nodeIncarnation struct {
	nodeID        string
	incarnationID string
}

func (r *clusterRepairer) Start(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.start {
		return nil
	}
	repairCtx, cancel := context.WithCancel(ctx)
	r.cancel = cancel
	r.start = true

	// The first passes run synchronously so a freshly started node immediately
	// has an up-to-date projection, self-audit, and membership view. Repair is
	// best-effort: a first-pass failure only warns and is retried on tick.
	if err := r.repairOnce(repairCtx); err != nil {
		log.WarnContext(repairCtx, "cluster repair failed", "error", err)
	}
	if err := r.membershipOnce(repairCtx); err != nil {
		log.WarnContext(repairCtx, "cluster membership scan failed", "error", err)
	}

	r.wg.Add(1)
	go r.loop(repairCtx)
	return nil
}

func (r *clusterRepairer) Shutdown(ctx context.Context) error {
	r.mu.Lock()
	if r.stop {
		r.mu.Unlock()
		return nil
	}
	r.stop = true
	if r.cancel != nil {
		r.cancel()
	}
	r.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		r.wg.Wait()
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return nil
	}
}

// loop is the single ticker of the cluster control plane: every
// (jittered) membership beat it SCANs node leases for OnLeave, and every
// cfg.Interval it runs the repair pass (projection republish + self-audit).
func (r *clusterRepairer) loop(ctx context.Context) {
	defer r.wg.Done()
	timer := time.NewTimer(r.nextMembershipDelay())
	defer timer.Stop()
	lastRepair := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-timer.C:
			if err := r.membershipOnce(ctx); err != nil {
				log.WarnContext(ctx, "cluster membership scan failed", "error", err)
			}
			if now.Sub(lastRepair) >= r.cfg.Interval {
				lastRepair = now
				if err := r.repairOnce(ctx); err != nil {
					log.WarnContext(ctx, "cluster repair failed", "error", err)
				}
			}
			timer.Reset(r.nextMembershipDelay())
		}
	}
}

// nextMembershipDelay returns the membership SCAN period with ±20% jitter.
// Only the loop goroutine calls it, so the rand source needs no locking.
func (r *clusterRepairer) nextMembershipDelay() time.Duration {
	base := r.cfg.MembershipInterval
	jitter := (r.rand.Float64()*2 - 1) * clusterMembershipJitterFraction
	delay := time.Duration(float64(base) * (1 + jitter))
	if delay <= 0 {
		return base
	}
	return delay
}

// now is the repairer's wall clock (injected in deterministic tests).
func (r *clusterRepairer) now() time.Time {
	if r.cfg.Now != nil {
		return r.cfg.Now()
	}
	return time.Now()
}

// repairOnce runs the reconcile-interval work: republish this node's channel
// projections, reap dead node projections, and self-audit the node's own
// owner set against the local Hub (S1M-11 replaced the user-index rebuild).
func (r *clusterRepairer) repairOnce(ctx context.Context) error {
	if err := r.repairProjections(ctx); err != nil {
		return err
	}
	return r.selfAudit(ctx)
}

// repairProjections republishes this node's local channel projections and
// reaps owner projections whose node lease has expired (without reaping they
// linger until the projection TTL and keep phantom channels visible).
//
// S1M-18 consistency with the projection batch flush (design §3.4:353): the
// node's dirty deltas are absorbed (taken and cleared) BEFORE the hub
// snapshot, so every in-flight increment the snapshot already reflects is
// never re-applied on top of the replace. The absorbed pair is atomic under
// the dirty set's own mutex, but the hub commit and the delta mark of an
// in-flight saga are two steps — a delta marked between the take and the
// snapshot read can double-count for one flush interval (bounded), and one
// marked after the snapshot read is correctly re-applied by the flush loop.
// The minimum invariant holds: after this replace — and, for the narrow
// interleave, after the NEXT one — the projection converges on the hub
// truth. On a replace failure the deltas are merged back so the flush loop
// and the next repair round retry them (不丢变化).
func (r *clusterRepairer) repairProjections(ctx context.Context) error {
	if r.node == nil || r.store == nil {
		return nil
	}
	// Absorb the in-flight dirty increments first (see the doc comment for
	// the interleaving analysis and the lock-order note: this takes the
	// projection mutex alone, never a subLock — no ABBA with the sagas).
	absorbed := r.node.takeProjectionDeltas()
	channels := r.node.Hub().GetActiveChannels()
	counts := make(map[string]int64, len(channels))
	for _, channel := range channels {
		if channel.Name == "" || channel.Subscribers <= 0 {
			continue
		}
		counts[channel.Name] = int64(channel.Subscribers)
	}
	if err := r.store.ReplaceNodeChannels(ctx, counts, defaultClusterQueryProjectionTTL); err != nil {
		r.node.mergeProjectionDeltas(absorbed)
		if r.node.metrics != nil {
			r.node.metrics.ClusterProjectionRepairFailures.Inc()
		}
		return err
	}
	if r.node.metrics != nil {
		r.node.metrics.ClusterProjectionRepairs.Inc()
	}

	projections, err := r.store.ListNodeProjections(ctx)
	if err != nil {
		log.WarnContext(ctx, "failed to list node projections for reaping", err)
		return nil
	}
	directory := r.directory
	if directory == nil {
		directory = r.node.clusterSessionDirectory()
	}
	for _, projection := range projections {
		if projection.NodeID == r.node.ClusterNodeID() && projection.IncarnationID == r.node.ClusterIncarnationID() {
			// The node's own projection is refreshed above; never reap it.
			continue
		}
		lease, err := directory.GetNodeLease(ctx, projection.NodeID, projection.IncarnationID)
		if err != nil {
			log.WarnContext(ctx, "failed to check node lease for projection reaping",
				err, "node_id", projection.NodeID, "incarnation_id", projection.IncarnationID)
			continue
		}
		if lease != nil {
			continue
		}
		if err := r.store.DeleteNodeProjection(ctx, projection.NodeID, projection.IncarnationID); err != nil {
			log.WarnContext(ctx, "failed to reap dead owner projection",
				err, "node_id", projection.NodeID, "incarnation_id", projection.IncarnationID)
			continue
		}
		log.DebugContext(ctx, "reaped dead owner projection",
			"node_id", projection.NodeID, "incarnation_id", projection.IncarnationID)
	}

	log.DebugContext(ctx, "cluster projection repair applied", "channels", len(counts))
	return nil
}

// selfAudit is the node's own reconciliation pass (S1M-11 §3, design §3.2
// 214-224), replacing the repairUserIndex full lease SCAN — the user index is
// maintained by the claim/release/CAS scripts since S1M-10. Every reconcile
// interval the node enumerates ITS OWN owner set (never a full SCAN) and
// reconciles it against the local Hub:
//
//	owner set has it, hub does not  → orphan: owner-exact release;
//	                                  counted on cluster_orphan_sessions
//	hub has it, owner set does not  → GET the lease: absent → re-register
//	                                  through the claim path; foreign →
//	                                  local fence (3502)
//	hub has it, registered < 30s    → skip (registration race)
//
// The foreign-lease branch is also the bottom line for a takeover Evict lost
// to the command-bus inbox trimming (design §3.2:224): the stale local
// attachment is fenced at most one reconcile interval later.
func (r *clusterRepairer) selfAudit(ctx context.Context) error {
	if r.node == nil || r.ownerLister == nil || r.directory == nil {
		return nil
	}
	selfNode, selfIncarnation := r.self()
	owned, err := r.ownerLister.ListOwnerSessions(ctx, selfNode, selfIncarnation)
	if err != nil {
		return err
	}
	ownedIndex := make(map[string]struct{}, len(owned))
	for _, sessionID := range owned {
		ownedIndex[sessionID] = struct{}{}
	}
	local := make(map[string]*Session, 64)
	for _, sess := range r.node.Hub().Sessions() {
		if sid := sess.SessionID(); sid != "" {
			local[sid] = sess
		}
	}

	// Branch A — owner-set members without a local session: orphans.
	orphans := 0
	for _, sessionID := range owned {
		if _, ok := local[sessionID]; ok {
			continue
		}
		if r.node.recentlyClaimed(sessionID) {
			// A winning ownership write (claim / takeover CAS) may still be
			// importing the session into the hub: mid-import, not an orphan.
			continue
		}
		lease, err := r.directory.GetSessionLease(ctx, sessionID)
		if err != nil {
			return err
		}
		// A lease re-owned by another incarnation moved sets atomically with
		// the CAS, so a lingering member naming a foreign owner is a stale
		// enumeration snapshot — the owner-exact release refuses it anyway.
		if lease != nil && (lease.NodeID != selfNode || lease.IncarnationID != selfIncarnation) {
			continue
		}
		if err := r.releaseOrphanSession(ctx, lease); err != nil {
			log.WarnContext(ctx, "failed to release orphaned session state",
				err, "session_id", sessionID, "node_id", selfNode, "incarnation_id", selfIncarnation)
			continue
		}
		orphans++
		log.InfoContext(ctx, "released orphaned session state",
			"session_id", sessionID, "node_id", selfNode, "incarnation_id", selfIncarnation)
	}
	if r.node.metrics != nil {
		r.node.metrics.ClusterOrphanSessions.Set(float64(orphans))
	}

	// Branches B/C — local sessions missing from the owner set.
	minAge := r.cfg.SelfAuditMinAge
	now := r.now()
	for sessionID, sess := range local {
		if _, ok := ownedIndex[sessionID]; ok {
			continue
		}
		if sess.State() != SessionAttached {
			// A Detached session resolves synchronously (reattach or the
			// resume_window release); auditing its half-torn state would
			// re-register a lease the close path just released.
			continue
		}
		if minAge > 0 && now.Sub(sess.ConnectedAt()) < minAge {
			// Branch C — registered less than the floor ago: a registration
			// may still be in flight; skipping avoids fencing a session that
			// is about to appear in the owner set.
			continue
		}
		lease, err := r.directory.GetSessionLease(ctx, sessionID)
		if err != nil {
			return err
		}
		if lease == nil {
			// Branch B1 — the lease is gone (e.g. released while this node
			// was partitioned): re-register through the claim path.
			if err := r.node.syncClusterSessionState(ctx, sess); err != nil {
				log.WarnContext(ctx, "self-audit failed to re-register an unindexed local session",
					err, "session_id", sessionID)
			}
			continue
		}
		if lease.NodeID != selfNode || lease.IncarnationID != selfIncarnation {
			// Branch B2 — the lease belongs to another incarnation: the
			// local attachment is stale (a lost takeover Evict, or a lease
			// moved while this node could not reach the directory). Fence it
			// locally (3502); the new owner's state is never touched.
			log.InfoContext(ctx, "self-audit fencing a stale local attachment",
				"session_id", sessionID, "owner_node", lease.NodeID, "owner_incarnation", lease.IncarnationID)
			if err := sess.FenceForTakeover(DisconnectStale); err != nil {
				log.WarnContext(ctx, "self-audit failed to fence a stale local attachment",
					err, "session_id", sessionID)
			}
		}
		// A lease naming this incarnation whose owner-set member is missing
		// heals on the next successful claim re-entry (idempotent SADD).
	}
	return nil
}

// releaseOrphanSession releases one orphaned session's cluster state with the
// node's own fencing (the SessionStateReleaser face wired in S1M-10;
// directories without it keep the owner-exact lease delete + snapshot
// cleanup).
func (r *clusterRepairer) releaseOrphanSession(ctx context.Context, lease *ClusterSessionLease) error {
	if lease == nil || lease.SessionID == "" {
		return nil
	}
	selfNode, selfIncarnation := r.self()
	owner := ClusterNodeProjection{NodeID: selfNode, IncarnationID: selfIncarnation}
	if releaser, ok := r.directory.(cluster.SessionStateReleaser); ok {
		_, err := releaser.ReleaseSessionState(ctx, lease.SessionID, owner, lease.Namespace, lease.UserID)
		return err
	}
	if ownerDeleter, ok := r.directory.(SessionLeaseOwnerDeleter); ok {
		if _, err := ownerDeleter.DeleteSessionLeaseIfOwner(ctx, lease.SessionID, selfNode, selfIncarnation); err != nil {
			return err
		}
		return r.directory.DeleteSessionSnapshot(ctx, lease.SessionID)
	}
	if err := r.directory.DeleteSessionLease(ctx, lease.SessionID); err != nil {
		return err
	}
	return r.directory.DeleteSessionSnapshot(ctx, lease.SessionID)
}

// membershipOnce SCANs the node leases, updates the alive-incarnation set,
// and starts the three-phase cleanup for every incarnation that was alive on
// the previous beat and is gone now. The first beat only primes the set.
// This is control-plane work; no hot path (publish/subscribe/ping) ever
// SCANs.
func (r *clusterRepairer) membershipOnce(ctx context.Context) error {
	if r.nodeLister == nil {
		return nil
	}
	leases, err := r.nodeLister.ListNodeLeases(ctx)
	if err != nil {
		return err
	}

	now := r.now()
	current := make(map[nodeIncarnation]struct{}, len(leases))
	for _, lease := range leases {
		if lease == nil || lease.NodeID == "" || lease.IncarnationID == "" {
			continue
		}
		if !lease.ExpiresAt.IsZero() && !lease.ExpiresAt.After(now) {
			// The lease record exists but has already expired.
			continue
		}
		current[nodeIncarnation{nodeID: lease.NodeID, incarnationID: lease.IncarnationID}] = struct{}{}
	}

	r.membershipMu.Lock()
	if !r.primed {
		r.alive = current
		r.primed = true
		r.membershipMu.Unlock()
		return nil
	}
	previous := r.alive
	r.alive = current
	r.membershipMu.Unlock()

	selfNode, selfIncarnation := r.self()
	for member := range previous {
		if _, ok := current[member]; ok {
			continue
		}
		if member.nodeID == selfNode && member.incarnationID == selfIncarnation {
			// Never OnLeave ourselves: a SCAN hiccup must not invalidate our
			// own session fencing.
			continue
		}
		// Authoritative re-check before cleanup (P1-7): a SCAN is not a
		// point read — a primary/promote handover mid-iteration (go-redis
		// retries the failed leg against the new primary, so the scan can
		// succeed while incomplete) or an eviction burst can drop a live
		// member from one sweep. Before recording a death (and eventually
		// releasing every session of a possibly-alive incarnation), GET its
		// node lease directly; only a miss (or an authoritative expired
		// record) confirms the departure. Errors keep the member alive for
		// one more beat — a wrong cleanup costs far more (lease release,
		// presence loss) than a delayed one (grace extends by one SCAN
		// period).
		if !r.confirmDeparture(ctx, member) {
			continue
		}
		r.beginDepartureCleanup(ctx, member.nodeID, member.incarnationID)
	}
	// Relay pass: departed incarnations whose cleanup has not finished yet.
	// Every beat re-attempts executor pickup — the recorded phase carries the
	// progress, so a successor continues after the previous executor died
	// with its lock (design §3.2:210).
	r.relayPendingCleanups(ctx, current)
	return nil
}

// confirmDeparture reports whether the incarnation is authoritatively gone:
// the lease GET fails (error — keep alive, return false) or misses / holds
// an expired record. A live lease means the SCAN dropped the member and the
// departure is not confirmed.
func (r *clusterRepairer) confirmDeparture(ctx context.Context, member nodeIncarnation) bool {
	getter, ok := r.directory.(interface {
		GetNodeLease(ctx context.Context, nodeID, incarnationID string) (*ClusterNodeLease, error)
	})
	if !ok {
		// No point-read available: keep the SCAN-only contract.
		return true
	}
	lease, err := getter.GetNodeLease(ctx, member.nodeID, member.incarnationID)
	if err != nil {
		log.WarnContext(ctx, "membership departure re-check failed; keeping the member alive for one more beat",
			"node", member.nodeID, "incarnation", member.incarnationID, "error", err)
		return false
	}
	if lease == nil {
		return true
	}
	return !lease.ExpiresAt.IsZero() && !lease.ExpiresAt.After(time.Now())
}

// OwnerAlive implements the presence read-repair gate's view stage
// (occupancy.OwnerLiveness, S1M-12, design §3.2:226-232): whether the
// membership SCAN's alive set currently contains the incarnation. The view
// may lag up to one membership beat, so callers must confirm a miss before
// pruning anything. The node's own incarnation is always alive: a SCAN
// hiccup must not make the node read-repair its own members (the same rule
// that keeps membershipOnce from OnLeave-ing itself). An unprimed view
// (repairer without a node-lease lister, or before the first SCAN) reports
// everything alive — a view that never observed the cluster must not prune.
func (r *clusterRepairer) OwnerAlive(nodeID, incarnationID string) bool {
	selfNode, selfIncarnation := r.self()
	if nodeID == selfNode && incarnationID == selfIncarnation {
		return true
	}
	r.membershipMu.Lock()
	defer r.membershipMu.Unlock()
	if !r.primed {
		return true
	}
	_, ok := r.alive[nodeIncarnation{nodeID: nodeID, incarnationID: incarnationID}]
	return ok
}

// ConfirmOwnerAlive implements the gate's conclusive stage: a direct GET of
// the node lease (the confirmDeparture pattern) after the view said dead.
// A live lease vetoes the view (the member stays); a miss or an
// authoritative expired record confirms the death (read repair authorized);
// a backend error keeps the member alive — a wrong prune costs more than a
// delayed one.
func (r *clusterRepairer) ConfirmOwnerAlive(ctx context.Context, nodeID, incarnationID string) bool {
	selfNode, selfIncarnation := r.self()
	if nodeID == selfNode && incarnationID == selfIncarnation {
		return true
	}
	getter, ok := r.directory.(interface {
		GetNodeLease(ctx context.Context, nodeID, incarnationID string) (*ClusterNodeLease, error)
	})
	if !ok {
		// No point-read available: the view alone never authorizes a prune.
		return true
	}
	lease, err := getter.GetNodeLease(ctx, nodeID, incarnationID)
	if err != nil {
		log.WarnContext(ctx, "presence owner re-check failed; keeping the member",
			"node", nodeID, "incarnation", incarnationID, "error", err)
		return true
	}
	if lease == nil {
		return false
	}
	return lease.ExpiresAt.IsZero() || lease.ExpiresAt.After(time.Now())
}

// stabilityWindowSatisfied implements the stable window rule (S1M-11, design
// §3.3:281): OnLeave cleanup may only fire when now − lastRedisErrorAt ≥
// node_lease_ttl — otherwise one slow Redis failover (longer than the lease
// TTL) would be misread as the whole cluster dying. Without an error source
// on the directory, or without any observed error, the window is always
// satisfied.
func (r *clusterRepairer) stabilityWindowSatisfied(now time.Time) bool {
	observer, ok := r.directory.(cluster.RedisErrorObserver)
	if !ok {
		return true
	}
	last, known := observer.LastRedisErrorAt()
	if !known {
		return true
	}
	return now.Sub(last) >= r.cfg.NodeLeaseTTL
}

// beginDepartureCleanup reacts to one freshly observed departure: log the
// event and start (or resume) the three-phase cleanup. The OnLeave callback
// contract fires from attemptCleanup once this node's executor claim lands on
// a recorded T0.
func (r *clusterRepairer) beginDepartureCleanup(ctx context.Context, nodeID, incarnationID string) {
	if r.cleaner == nil {
		// No cleanup coordinator on this directory: keep the legacy immediate
		// invalidation so third-party directories never lose fencing.
		r.legacyOnLeave(ctx, nodeID, incarnationID)
		return
	}
	log.InfoContext(ctx, "cluster node incarnation left, starting its three-phase cleanup",
		"node_id", nodeID, "incarnation_id", incarnationID)
	r.attemptCleanup(ctx, nodeID, incarnationID)
}

// relayPendingCleanups re-attempts executor pickup for every departed
// incarnation whose cleanup has not finished. Entries whose incarnation is
// alive again are dropped (the node renewed its lease — no cleanup must
// continue against it).
func (r *clusterRepairer) relayPendingCleanups(ctx context.Context, current map[nodeIncarnation]struct{}) {
	r.cleanupMu.Lock()
	entries := make([]*cleanupEntry, 0, len(r.pending))
	var returned []*cleanupEntry
	for key, entry := range r.pending {
		if _, alive := current[key]; alive {
			returned = append(returned, entry)
			delete(r.pending, key)
			continue
		}
		entries = append(entries, entry)
	}
	r.cleanupMu.Unlock()
	for _, entry := range returned {
		log.InfoContext(ctx, "departed incarnation reappeared alive; abandoning its cleanup relay",
			"node_id", entry.nodeID, "incarnation_id", entry.incarnationID)
	}
	selfNode, selfIncarnation := r.self()
	for _, entry := range entries {
		if entry.nodeID == selfNode && entry.incarnationID == selfIncarnation {
			continue
		}
		r.attemptCleanup(ctx, entry.nodeID, entry.incarnationID)
	}
}

// attemptCleanup claims the executor role for one dead incarnation and starts
// its work. In production the executor loop runs on its own goroutine (large
// presence sweeps must not stall the membership beats); with an injected
// clock (the deterministic sim) one step runs inline and every membership
// beat drives the next one.
func (r *clusterRepairer) attemptCleanup(ctx context.Context, nodeID, incarnationID string) {
	// The entry joins the relay set before the stable-window gate: a blocked
	// beat (a recent directory error) must re-examine the departure on the
	// next beat instead of losing it (design §3.3:281 不满足则跳过本轮).
	entry := r.ensureCleanupPending(nodeID, incarnationID)
	if !r.stabilityWindowSatisfied(r.now()) {
		log.DebugContext(ctx, "stable window unsatisfied; skipping OnLeave cleanup for one beat",
			"node_id", nodeID, "incarnation_id", incarnationID)
		return
	}
	// The executor identity keys the execution lock: this repairer's
	// re-claims refresh its own hold while competitors are refused.
	callCtx := cluster.CleanupExecutorContext(ctx, r.cleanupExecutorID())
	if !entry.claimRunning() {
		return
	}
	began, detectedAt, phase, err := r.cleaner.TryBeginSessionCleanup(callCtx, nodeID, incarnationID)
	if err != nil {
		entry.releaseRunning()
		log.WarnContext(ctx, "cleanup executor claim failed; the next beat retries",
			err, "node_id", nodeID, "incarnation_id", incarnationID)
		return
	}
	if !began {
		entry.releaseRunning()
		if phase == cluster.CleanupPhaseDone {
			// Finished by another executor (or nothing to clean).
			r.dropCleanupPending(nodeID, incarnationID)
		}
		return
	}
	// This node incarnation now executes the cleanup. T0's side effects, once
	// per entry: drop the dead owner projection eagerly (idempotent — the
	// repair pass would reap it within one reconcile interval anyway) and fire
	// the OnLeave contract (the death is confirmed and recorded; no session
	// state has been touched yet).
	if r.store != nil {
		if err := r.store.DeleteNodeProjection(ctx, nodeID, incarnationID); err != nil {
			log.WarnContext(ctx, "failed to delete the dead incarnation's projection", err,
				"node_id", nodeID, "incarnation_id", incarnationID)
		}
	}
	if r.cfg.OnLeave != nil && entry.markFired() {
		r.cfg.OnLeave(nodeID, incarnationID)
	}

	runStep := func(fromDetectedAt time.Time, fromPhase int) (finished, keepGoing, stop bool) {
		return r.cleanupOnceFrom(callCtx, entry, fromDetectedAt, fromPhase)
	}
	if r.cfg.Now != nil {
		// Deterministic mode: one inline step; the next beat re-invokes.
		finished, _, _ := runStep(detectedAt, phase)
		entry.releaseRunning()
		if finished {
			r.dropCleanupPending(nodeID, incarnationID)
		}
		return
	}
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer entry.releaseRunning()
		finished, keepGoing, stop := runStep(detectedAt, phase)
		if finished {
			r.dropCleanupPending(nodeID, incarnationID)
			return
		}
		if stop || !keepGoing {
			return
		}
		for {
			finished, keepGoing, stop = r.cleanupOnce(callCtx, entry)
			if finished {
				r.dropCleanupPending(nodeID, incarnationID)
				return
			}
			if stop || !keepGoing {
				return
			}
		}
	}()
}

// cleanupExecutorID is the execution-lock holder identity of this repairer.
func (r *clusterRepairer) cleanupExecutorID() string {
	selfNode, selfIncarnation := r.self()
	return selfNode + "/" + selfIncarnation
}

// ensureCleanupPending registers the dead incarnation in the relay set.
func (r *clusterRepairer) ensureCleanupPending(nodeID, incarnationID string) *cleanupEntry {
	key := nodeIncarnation{nodeID: nodeID, incarnationID: incarnationID}
	r.cleanupMu.Lock()
	defer r.cleanupMu.Unlock()
	entry, ok := r.pending[key]
	if !ok {
		entry = &cleanupEntry{nodeID: nodeID, incarnationID: incarnationID}
		r.pending[key] = entry
	}
	return entry
}

// dropCleanupPending removes a finished cleanup from the relay set.
func (r *clusterRepairer) dropCleanupPending(nodeID, incarnationID string) {
	r.cleanupMu.Lock()
	defer r.cleanupMu.Unlock()
	delete(r.pending, nodeIncarnation{nodeID: nodeID, incarnationID: incarnationID})
}

// cleanupOnce performs one executor iteration for a pending cleanup entry
// (S1M-11 §2.2): re-claim the executor role — refreshing the lock and
// re-reading the record — and run the reached segment.
func (r *clusterRepairer) cleanupOnce(ctx context.Context, entry *cleanupEntry) (finished, keepGoing, stop bool) {
	if ctx.Err() != nil {
		return false, false, true
	}
	began, detectedAt, phase, err := r.cleaner.TryBeginSessionCleanup(ctx, entry.nodeID, entry.incarnationID)
	if err != nil {
		log.WarnContext(ctx, "cleanup executor claim failed; retrying",
			err, "node_id", entry.nodeID, "incarnation_id", entry.incarnationID)
		return false, r.cleanupWait(ctx, entry, r.now().Add(cleanupRetryDelay)), false
	}
	if !began {
		if phase == cluster.CleanupPhaseDone {
			// Finished by another executor (or nothing to clean): the relay
			// entry is done.
			return true, false, false
		}
		// CleanupPhaseBusy: another executor owns the cleanup; stand down
		// and let the beats keep watching for its completion.
		return false, false, true
	}
	return r.cleanupOnceFrom(ctx, entry, detectedAt, phase)
}

// cleanupOnceFrom runs one executor iteration from a known recorded state:
// wait out the next phase boundary when it has not been reached, run the
// boundary-reached segment's owner-exact sweep, and commit the phase. Returns:
//
//	finished  — the cleanup completed; the caller drops the pending entry.
//	keepGoing — iterate again (production loop) / the next beat re-invokes
//	            (deterministic mode).
//	stop      — the record vanished mid-flight or the context ended; the
//	            caller exits without dropping the entry.
func (r *clusterRepairer) cleanupOnceFrom(ctx context.Context, entry *cleanupEntry, detectedAt time.Time, phase int) (finished, keepGoing, stop bool) {
	nodeID, incarnationID := entry.nodeID, entry.incarnationID
	if ctx.Err() != nil {
		return false, false, true
	}
	now := r.now()
	var boundary time.Time
	switch phase {
	case cluster.CleanupPhaseDetected:
		boundary = detectedAt.Add(r.cfg.PresenceGrace)
	case cluster.CleanupPhasePresenceSwept, cluster.CleanupPhaseReleased:
		boundary = detectedAt.Add(r.cfg.CleanupResumeWindow)
	default:
		log.WarnContext(ctx, "unknown cleanup phase recorded; standing down",
			"node_id", nodeID, "incarnation_id", incarnationID, "phase", phase)
		return false, false, true
	}
	if now.Before(boundary) {
		return false, r.cleanupWait(ctx, entry, boundary), false
	}
	done, err := r.runCleanupSegment(ctx, nodeID, incarnationID, detectedAt, phase, boundary)
	if err != nil {
		log.WarnContext(ctx, "cleanup segment failed; retrying on the next beat",
			err, "node_id", nodeID, "incarnation_id", incarnationID, "phase", phase)
		return false, r.cleanupWait(ctx, entry, now.Add(cleanupRetryDelay)), false
	}
	return done, true, false
}

// cleanupWait parks the executor until `until` (production: chunked real
// sleeps that stay inside the lock TTL; deterministic mode: yield — every
// membership beat re-invokes the step against the injected clock).
func (r *clusterRepairer) cleanupWait(ctx context.Context, entry *cleanupEntry, until time.Time) bool {
	if r.cfg.Now != nil {
		return false
	}
	if ctx.Err() != nil {
		return false
	}
	for {
		now := time.Now()
		if !now.Before(until) {
			return true
		}
		chunk := until.Sub(now)
		if chunk > cleanupWaitChunk {
			chunk = cleanupWaitChunk
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(chunk):
		}
	}
}

// runCleanupSegment runs the boundary-reached segment and commits the phase.
// It reports whether the cleanup finished (the advance finalized the record).
func (r *clusterRepairer) runCleanupSegment(ctx context.Context, nodeID, incarnationID string, detectedAt time.Time, phase int, boundary time.Time) (bool, error) {
	commitPhase := phase + 1
	if phase == cluster.CleanupPhaseDetected {
		// Phase 2 (T0 + presence_grace): remove the still-owned sessions'
		// presence and emit rate-limited synthetic leaves.
		removed, err := r.sweepDeadPresence(ctx, nodeID, incarnationID)
		if err != nil {
			return false, err
		}
		log.InfoContext(ctx, "cleanup presence segment applied",
			"node_id", nodeID, "incarnation_id", incarnationID, "presence_leaves", removed)
	} else {
		// Phase 3 (T0 + resume_window) and its recorded-but-undrained re-runs:
		// release every still-owned session's whole cluster state.
		if err := r.sweepDeadReleases(ctx, nodeID, incarnationID); err != nil {
			return false, err
		}
		log.InfoContext(ctx, "cleanup release segment applied",
			"node_id", nodeID, "incarnation_id", incarnationID)
		commitPhase = cluster.CleanupPhaseReleased
	}
	next, remaining, err := r.cleaner.AdvanceSessionCleanup(ctx, nodeID, incarnationID, detectedAt, commitPhase)
	if err != nil {
		return false, err
	}
	if r.node != nil && r.node.metrics != nil {
		r.node.metrics.CleanupLagSeconds.Observe(r.now().Sub(boundary).Seconds())
	}
	if next == cluster.CleanupPhaseDone {
		log.InfoContext(ctx, "dead incarnation cleanup finished",
			"node_id", nodeID, "incarnation_id", incarnationID, "remaining", remaining)
		return true, nil
	}
	return false, nil
}

// sweepDeadPresence runs the phase-2 segment: enumerate ONLY the dead
// incarnation's owner set (zero full-keyspace SCAN), resolve its leases in
// batches, and for every session still owned by the dead incarnation remove
// the presence of its snapshot subscriptions and emit synthetic leaves at the
// configured rate. Owner-exact: sessions re-owned by a resume are skipped.
func (r *clusterRepairer) sweepDeadPresence(ctx context.Context, nodeID, incarnationID string) (int, error) {
	if r.ownerLister == nil || r.directory == nil {
		return 0, nil
	}
	sessionIDs, err := r.ownerLister.ListOwnerSessions(ctx, nodeID, incarnationID)
	if err != nil {
		return 0, err
	}
	if len(sessionIDs) == 0 {
		return 0, nil
	}
	leases, err := r.resolveOwnerLeases(ctx, sessionIDs)
	if err != nil {
		return 0, err
	}
	pacer := newLeavePacer(r.cfg.LeaveRate, r.now)
	removed := 0
	for _, lease := range leases {
		if lease == nil || lease.NodeID != nodeID || lease.IncarnationID != incarnationID {
			// Re-owned (or already gone): skip — owner-exact.
			continue
		}
		snapshot, err := r.directory.GetSessionSnapshot(ctx, lease.SessionID)
		if err != nil {
			log.WarnContext(ctx, "failed to read the dead session's snapshot for presence cleanup",
				err, "session_id", lease.SessionID, "node_id", nodeID, "incarnation_id", incarnationID)
			continue
		}
		if snapshot == nil {
			continue
		}
		for _, sub := range snapshot.Subscriptions {
			if sub.Ephemeral {
				continue
			}
			if err := pacer.wait(ctx); err != nil {
				return removed, err
			}
			r.removeDeadPresence(ctx, sub.Channel, lease.SessionID)
			removed++
		}
	}
	return removed, nil
}

// removeDeadPresence removes one dead session's presence on a channel and
// synthesizes the leave event. The node side gates on the channel policy and
// wildcards exactly like the live presence paths.
func (r *clusterRepairer) removeDeadPresence(ctx context.Context, ch, sessionID string) {
	if r.node == nil || ch == "" {
		return
	}
	r.node.cleanupDeadSessionPresence(ctx, ch, sessionID)
}

// sweepDeadReleases runs the phase-3 segment: enumerate the dead incarnation's
// owner set, resolve the leases in batches, and release every entry's whole
// cluster state in pipeline batches of 100 (SessionStateBatchReleaser). Every
// step is owner-exact and idempotent: sessions re-owned by a resume are never
// touched, already-absent leases just drain their stale owner-set members.
// Directories without the batch release fall back to per-session
// ReleaseSessionState, then to the lease-only deletes of the pre-S1M-11
// OnLeave.
func (r *clusterRepairer) sweepDeadReleases(ctx context.Context, nodeID, incarnationID string) error {
	if r.ownerLister == nil || r.directory == nil {
		return nil
	}
	sessionIDs, err := r.ownerLister.ListOwnerSessions(ctx, nodeID, incarnationID)
	if err != nil {
		return err
	}
	if len(sessionIDs) == 0 {
		return nil
	}
	leases, err := r.resolveOwnerLeases(ctx, sessionIDs)
	if err != nil {
		return err
	}
	owner := ClusterNodeProjection{NodeID: nodeID, IncarnationID: incarnationID}
	if batch, ok := r.directory.(cluster.SessionStateBatchReleaser); ok {
		// Identity leases: SessionID from the owner-set enumeration (even for
		// an absent lease — the release script still drains the stale
		// member), Namespace/UserID from the resolved lease for the user-set
		// SREM. Ownership is re-checked server-side, owner-exact.
		identities := make([]*ClusterSessionLease, len(sessionIDs))
		for i, sessionID := range sessionIDs {
			namespace, userID := "", ""
			if i < len(leases) && leases[i] != nil {
				namespace, userID = leases[i].Namespace, leases[i].UserID
			}
			identities[i] = &ClusterSessionLease{SessionID: sessionID, Namespace: namespace, UserID: userID}
		}
		for start := 0; start < len(identities); start += cleanupReleaseBatch {
			end := start + cleanupReleaseBatch
			if end > len(identities) {
				end = len(identities)
			}
			if _, err := batch.ReleaseSessionStates(ctx, identities[start:end], owner); err != nil {
				return err
			}
		}
		return nil
	}
	if releaser, ok := r.directory.(cluster.SessionStateReleaser); ok {
		for i, sessionID := range sessionIDs {
			namespace, userID := "", ""
			if i < len(leases) && leases[i] != nil {
				namespace, userID = leases[i].Namespace, leases[i].UserID
			}
			if _, err := releaser.ReleaseSessionState(ctx, sessionID, owner, namespace, userID); err != nil {
				log.WarnContext(ctx, "failed to release a dead incarnation's session state",
					err, "session_id", sessionID, "node_id", nodeID, "incarnation_id", incarnationID)
			}
		}
		return nil
	}
	// Legacy lease-only fallback (the pre-S1M-11 OnLeave delete semantics):
	// review 2026-09-14 #14's owner-exact compare-delete when available.
	for _, sessionID := range sessionIDs {
		if ownerDeleter, ok := r.directory.(SessionLeaseOwnerDeleter); ok {
			if _, err := ownerDeleter.DeleteSessionLeaseIfOwner(ctx, sessionID, nodeID, incarnationID); err != nil {
				log.WarnContext(ctx, "failed to delete a dead incarnation's session lease",
					err, "session_id", sessionID, "node_id", nodeID, "incarnation_id", incarnationID)
			}
			continue
		}
		if err := r.directory.DeleteSessionLease(ctx, sessionID); err != nil {
			log.WarnContext(ctx, "failed to delete a dead incarnation's session lease",
				err, "session_id", sessionID, "node_id", nodeID, "incarnation_id", incarnationID)
		}
	}
	return nil
}

// resolveOwnerLeases resolves the leases of one owner set in MGET batches
// (SessionLeaseBatchGetter), falling back to per-session reads (whole set, or
// a failed chunk only). The result is positionally aligned with sessionIDs
// (nil = absent).
func (r *clusterRepairer) resolveOwnerLeases(ctx context.Context, sessionIDs []string) ([]*ClusterSessionLease, error) {
	leases := make([]*ClusterSessionLease, len(sessionIDs))
	batch, hasBatch := r.directory.(cluster.SessionLeaseBatchGetter)
	for start := 0; start < len(sessionIDs); {
		end := start + cleanupLeaseReadBatch
		if end > len(sessionIDs) {
			end = len(sessionIDs)
		}
		if hasBatch {
			resolved, err := batch.GetSessionLeases(ctx, sessionIDs[start:end])
			if err == nil {
				copy(leases[start:], resolved)
				start = end
				continue
			}
			log.WarnContext(ctx, "batch owner lease lookup failed; falling back to per-session reads", err)
		}
		for i := start; i < end; i++ {
			lease, err := r.directory.GetSessionLease(ctx, sessionIDs[i])
			if err != nil {
				return nil, err
			}
			leases[i] = lease
		}
		start = end
	}
	return leases, nil
}

// leavePacer spaces synthetic presence leaves at leave_rate per second
// (design §3.2:207). A nil pacer (rate ≤ 0 configured) emits unpaced.
type leavePacer struct {
	interval time.Duration
	next     time.Time
	now      func() time.Time
}

func newLeavePacer(rate int, now func() time.Time) *leavePacer {
	if rate <= 0 {
		return nil
	}
	if now == nil {
		now = time.Now
	}
	interval := time.Second / time.Duration(rate)
	if interval <= 0 {
		interval = time.Nanosecond
	}
	return &leavePacer{interval: interval, next: now(), now: now}
}

// wait blocks until the next leave may be emitted.
func (p *leavePacer) wait(ctx context.Context) error {
	if p == nil {
		return nil
	}
	for {
		now := p.now()
		if !p.next.After(now) {
			p.next = now.Add(p.interval)
			return nil
		}
		delay := p.next.Sub(now)
		if delay > cleanupWaitChunk {
			delay = cleanupWaitChunk
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

// legacyOnLeave is the pre-S1M-11 immediate invalidation, kept for
// directories without the SessionStateCleaner extension: every session lease
// naming the dead incarnation is deleted (owner-exact where the extension
// exists) and its owner projection is dropped. The grace period is one
// membership SCAN period.
func (r *clusterRepairer) legacyOnLeave(ctx context.Context, nodeID, incarnationID string) {
	log.InfoContext(ctx, "cluster node incarnation left, invalidating its session fencing",
		"node_id", nodeID, "incarnation_id", incarnationID)

	if r.sessionLister != nil && r.directory != nil {
		leases, err := r.sessionLister.ListSessionLeases(ctx)
		if err != nil {
			log.WarnContext(ctx, "failed to list session leases for OnLeave", err,
				"node_id", nodeID, "incarnation_id", incarnationID)
		} else {
			for _, lease := range leases {
				if lease == nil || lease.SessionID == "" {
					continue
				}
				if lease.NodeID != nodeID || lease.IncarnationID != incarnationID {
					continue
				}
				// Review 2026-09-14 #14: the SCAN snapshot can be stale by the
				// time the delete runs — a live node's resume CAS may have
				// re-owned the lease (lease_version+1, new owner) in the
				// meantime. The atomic compare-and-delete only lands while the
				// lease still names the dead incarnation, so a stale snapshot
				// can no longer delete the NEW owner's fencing; the
				// "delete every lease of the dead incarnation" semantics are
				// unchanged, only made owner-exact. Directories without the
				// extension keep the plain delete.
				if ownerDeleter, ok := r.directory.(SessionLeaseOwnerDeleter); ok {
					deleted, err := ownerDeleter.DeleteSessionLeaseIfOwner(ctx, lease.SessionID, lease.NodeID, lease.IncarnationID)
					if err != nil {
						log.WarnContext(ctx, "failed to delete dead incarnation's session lease", err,
							"session_id", lease.SessionID, "node_id", nodeID, "incarnation_id", incarnationID)
						continue
					}
					if !deleted {
						log.DebugContext(ctx, "dead incarnation's session lease already re-owned, kept",
							"session_id", lease.SessionID, "node_id", nodeID, "incarnation_id", incarnationID)
					}
					continue
				}
				if err := r.directory.DeleteSessionLease(ctx, lease.SessionID); err != nil {
					log.WarnContext(ctx, "failed to delete dead incarnation's session lease", err,
						"session_id", lease.SessionID, "node_id", nodeID, "incarnation_id", incarnationID)
				}
			}
		}
	}

	if r.store != nil {
		if err := r.store.DeleteNodeProjection(ctx, nodeID, incarnationID); err != nil {
			log.WarnContext(ctx, "failed to delete dead incarnation's projection", err,
				"node_id", nodeID, "incarnation_id", incarnationID)
		}
	}

	if r.cfg.OnLeave != nil {
		r.cfg.OnLeave(nodeID, incarnationID)
	}
}

func (r *clusterRepairer) self() (string, string) {
	if r.node != nil {
		return r.node.ClusterNodeID(), r.node.ClusterIncarnationID()
	}
	return r.cfg.NodeID, r.cfg.IncarnationID
}

var _ ClusterRepairer = (*clusterRepairer)(nil)

// The repairer doubles as the presence read-repair gate (S1M-12): the
// membership view feeds OwnerAlive, the directory's node-lease point read
// backs ConfirmOwnerAlive.
var _ occupancy.OwnerLiveness = (*clusterRepairer)(nil)
