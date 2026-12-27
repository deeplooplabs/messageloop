package runtime

import (
	"context"
	"sort"

	"github.com/deeplooplabs/messageloop/internal/cluster"
	"github.com/deeplooplabs/messageloop/internal/log"
	"github.com/deeplooplabs/messageloop/internal/occupancy"
)

// ExpandUserSessions resolves (namespace, userID) to the deduplicated, sorted
// set of session IDs that should receive user-targeted admin operations
// (Publish/Disconnect/Subscribe/Unsubscribe). Local hub sessions are trusted
// directly (the session identity is authoritative); cluster index entries are
// only accepted when the session lease still carries the requested identity —
// the index is a hint, never the source of truth. An empty userID returns nil
// without scanning anything. No full-cluster SCAN is ever performed on an
// index miss: stale index entries converge via the periodic repair.
func (n *Node) ExpandUserSessions(ctx context.Context, namespace, userID string) []string {
	if userID == "" {
		return nil
	}

	seen := make(map[string]struct{})
	for _, c := range n.hub.SessionsByUser(namespace, userID) {
		if c.UserID() == userID && c.Namespace() == namespace {
			seen[c.SessionID()] = struct{}{}
		}
	}

	if n.ClusterEnabled() {
		directory := n.clusterSessionDirectory()
		ids, err := directory.ListUserSessions(ctx, namespace, userID)
		if err != nil {
			log.WarnContext(ctx, "failed to list user sessions from cluster index", err, "namespace", namespace, "user_id", userID)
		}
		for _, sid := range expandClusterLeases(ctx, directory, n.ownerLivenessGate(), ids, namespace, userID) {
			seen[sid] = struct{}{}
		}
	}

	result := make([]string, 0, len(seen))
	for sid := range seen {
		result = append(result, sid)
	}
	sort.Strings(result)
	return result
}

// expandClusterLeases resolves the leases of the indexed session IDs and
// returns those whose lease still carries the requested identity (the index
// is a hint, never authoritative). It prefers the directory's batch getter
// (one MGET round trip, S1M-03) and falls back to the per-session reads of
// the plain SessionDirectory interface when the directory does not implement
// the extension or the batch call fails. The filter semantics are identical
// on both paths: the lease must exist and its UserID/Namespace must match.
// Since S1M-12 the lease carries no TTL — liveness derives from the owner
// incarnation — so a matched lease additionally passes the owner-alive gate:
// an entry whose owner is dead per the membership view AND the conclusive
// node-lease re-check is skipped (a conclusive admin operation must not act
// on it); a view lag is vetoed by the re-check and the entry stays.
func expandClusterLeases(ctx context.Context, directory SessionDirectory, gate occupancy.OwnerLiveness, ids []string, namespace, userID string) []string {
	if len(ids) == 0 {
		return nil
	}
	ownerAlive := func(lease *cluster.ClusterSessionLease) bool {
		if gate == nil || lease.NodeID == "" || lease.IncarnationID == "" {
			return true
		}
		if gate.OwnerAlive(lease.NodeID, lease.IncarnationID) {
			return true
		}
		return gate.ConfirmOwnerAlive(ctx, lease.NodeID, lease.IncarnationID)
	}
	if batch, ok := directory.(cluster.SessionLeaseBatchGetter); ok {
		leases, err := batch.GetSessionLeases(ctx, ids)
		if err == nil {
			matched := make([]string, 0, len(ids))
			for i, lease := range leases {
				if lease == nil || lease.UserID != userID || lease.Namespace != namespace {
					continue
				}
				if !ownerAlive(lease) {
					continue
				}
				matched = append(matched, ids[i])
			}
			return matched
		}
		log.WarnContext(ctx, "batch session lease lookup failed; falling back to per-session reads", err, "sessions", len(ids))
	}
	matched := make([]string, 0, len(ids))
	for _, sid := range ids {
		lease, err := directory.GetSessionLease(ctx, sid)
		if err != nil || lease == nil || lease.UserID != userID || lease.Namespace != namespace {
			continue
		}
		if !ownerAlive(lease) {
			continue
		}
		matched = append(matched, sid)
	}
	return matched
}

// ObserveAPIUserFanout records the fan-out size (number of sessions) of one
// user-targeted admin operation (op: publish|disconnect|subscribe|unsubscribe).
func (n *Node) ObserveAPIUserFanout(op string, sessions int) {
	if n.metrics != nil {
		n.metrics.ServerAPIUserFanout.WithLabelValues(op).Observe(float64(sessions))
	}
}
