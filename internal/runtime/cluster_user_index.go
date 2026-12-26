package runtime

import (
	"context"
	"sort"

	"github.com/lynxland/x/log"

	"github.com/deeplooplabs/messageloop/internal/cluster"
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
		for _, sid := range expandClusterLeases(ctx, directory, ids, namespace, userID) {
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
func expandClusterLeases(ctx context.Context, directory SessionDirectory, ids []string, namespace, userID string) []string {
	if len(ids) == 0 {
		return nil
	}
	if batch, ok := directory.(cluster.SessionLeaseBatchGetter); ok {
		leases, err := batch.GetSessionLeases(ctx, ids)
		if err == nil {
			matched := make([]string, 0, len(ids))
			for i, lease := range leases {
				if lease == nil || lease.UserID != userID || lease.Namespace != namespace {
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
