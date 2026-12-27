package runtime

// Shared channel projection batch flush (S1M-18, design §3.4:353).
//
// Before S1M-18 every subscription adjustment (subscribe/unsubscribe saga,
// resume restore, fence) paid one AdjustChannelSubscriptions round trip — a
// subscription storm translated one Redis RT into the M2 command budget per
// adjustment. The node now accumulates the per-channel net deltas in a dirty
// set and flushes them once per interval (default 1s) as ONE pipeline, so a
// burst of N adjustments on a channel costs one round trip per flush window
// and GetChannels counts lag at most one interval.
//
// Consistency with the repairer's ReplaceNodeChannels full replace
// (cluster_repair.go repairProjections): the replace side absorbs the dirty
// set — it takes (clears) the in-flight deltas immediately BEFORE reading the
// hub snapshot, so every absorbed delta's subscription is included in the
// replaced counts. On a replace failure the deltas are merged back for the
// next tick. See repairProjections for the interleaving analysis; the minimum
// invariant is that the next successful replace converges the projection to
// the hub truth and every transient deviation is bounded by one reconcile
// interval.

import (
	"context"
	"time"

	"github.com/deeplooplabs/messageloop/internal/log"
)

// DefaultProjectionFlushInterval is the dirty-set flush period
// (cluster.projection_flush_interval, design §3.4:353 — GetChannels counts
// lag at most this long). 0 disables the batch flush entirely and falls back
// to one round trip per adjustment (the test / direct-mode escape hatch).
const DefaultProjectionFlushInterval = time.Second

// markProjectionDirty accumulates one channel's net delta into the dirty set.
// Infallible by contract: the flush loop (and the repairer's reconcile net)
// carries the increment to Redis, so callers — including the subscription
// sagas, which previously failed (and rolled back) on a store error — never
// block or unwind on the projection step anymore.
//
// Lock order: this mutex is only ever taken while the caller holds a channel
// subLock (the saga steps) or none at all; nothing ever takes a subLock while
// holding it, so the nesting is uniformly subLock → projectionMu and no ABBA
// cycle exists (the repairer and the flush loop take projectionMu alone).
func (n *Node) markProjectionDirty(channel string, delta int64) {
	if channel == "" || delta == 0 {
		return
	}
	n.projectionMu.Lock()
	if next := n.projectionDirty[channel] + delta; next != 0 {
		n.projectionDirty[channel] = next
	} else {
		// A fully cancelled channel leaves the set entirely: the flush makes
		// no call for it (no write, no TTL refresh).
		delete(n.projectionDirty, channel)
	}
	n.projectionMu.Unlock()
}

// takeProjectionDeltas snapshots and clears the dirty set (atomic under
// projectionMu). Returns nil when nothing is pending so callers skip the
// store call entirely (no pipeline, no commands).
func (n *Node) takeProjectionDeltas() map[string]int64 {
	n.projectionMu.Lock()
	defer n.projectionMu.Unlock()
	if len(n.projectionDirty) == 0 {
		return nil
	}
	deltas := n.projectionDirty
	n.projectionDirty = make(map[string]int64)
	return deltas
}

// mergeProjectionDeltas restores previously taken deltas so the next tick
// retries them (不丢变化, the offsets-flush table precedent). Used on a failed
// flush and on a failed repairer replace whose absorbed deltas never landed.
func (n *Node) mergeProjectionDeltas(deltas map[string]int64) {
	if len(deltas) == 0 {
		return
	}
	n.projectionMu.Lock()
	for channel, delta := range deltas {
		if next := n.projectionDirty[channel] + delta; next != 0 {
			n.projectionDirty[channel] = next
		} else {
			delete(n.projectionDirty, channel)
		}
	}
	n.projectionMu.Unlock()
}

// startProjectionFlushLoop launches the periodic projection flush. It runs
// only when the cluster is enabled and the interval is positive — without a
// cluster the dirty set never fills (adjustClusterChannelSubscriptions
// short-circuits), and interval 0 selects the per-adjustment direct path.
func (n *Node) startProjectionFlushLoop(ctx context.Context) {
	if !n.ClusterEnabled() || n.projectionFlushInterval <= 0 {
		return
	}
	n.projectionFlushMu.Lock()
	if n.projectionFlushCancel != nil {
		n.projectionFlushMu.Unlock()
		return
	}
	loopCtx, cancel := context.WithCancel(ctx)
	n.projectionFlushCancel = cancel
	n.projectionFlushMu.Unlock()

	n.projectionFlushWG.Add(1)
	go func() {
		defer n.projectionFlushWG.Done()
		ticker := time.NewTicker(n.projectionFlushInterval)
		defer ticker.Stop()
		for {
			select {
			case <-loopCtx.Done():
				return
			case <-ticker.C:
				n.flushProjectionDeltas(loopCtx)
			}
		}
	}()
}

// stopProjectionFlushLoop cancels the periodic flush, waits (bounded) for the
// goroutine to exit, then drains whatever the dirty set still holds with a
// bounded store budget — the Shutdown 排空 of S1M-18. Called from Node.Shutdown
// BEFORE the cluster control plane (and its Redis clients) are torn down.
// The drain is best-effort: a failed final flush only warns — the projection
// key is owner-scoped (node:incarnation), so it dies with the incarnation
// anyway and the repair net never depended on shutdown-time state.
func (n *Node) stopProjectionFlushLoop() {
	n.projectionFlushMu.Lock()
	cancel := n.projectionFlushCancel
	n.projectionFlushCancel = nil
	n.projectionFlushMu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	done := make(chan struct{})
	go func() {
		n.projectionFlushWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(clusterStepTimeout):
		// The tick never blocks longer than its bounded store budget; leaving
		// the goroutine to exit on its own after the canceled context is
		// observed is safe (the store closes only after this budget elapses).
	}
	// Final drain (bounded by clusterStepTimeout inside the flush). A delta
	// the exiting goroutine re-merged after this drain would be lost — the
	// same bounded window as the offsets flush stop, accepted because the
	// incarnation-scoped key is torn down with the process anyway.
	n.flushProjectionDeltas(context.Background())
}

// flushProjectionDeltas is one flush tick: the dirty set is snapshotted and
// cleared, and every non-zero net delta is applied in ONE store pipeline
// (each non-zero channel one adjustment call; net-zero channels omitted —
// no write, no TTL refresh). The TTL rides the shared projection TTL. A
// failed flush merges the deltas back so the next tick retries; the
// TxPipeline is all-or-nothing for the failure shapes a same-script batch
// can produce (connection errors, script errors), so the re-merge cannot
// double-apply on partial success.
func (n *Node) flushProjectionDeltas(ctx context.Context) {
	if !n.ClusterEnabled() {
		return
	}
	deltas := n.takeProjectionDeltas()
	if len(deltas) == 0 {
		return
	}
	fctx, cancel := context.WithTimeout(ctx, clusterStepTimeout)
	err := n.clusterQueryStore().AdjustChannelSubscriptionsBatch(fctx, deltas, defaultClusterQueryProjectionTTL)
	cancel()
	if err != nil {
		if ctx.Err() == nil {
			log.WarnContext(ctx, "failed to flush channel projection deltas",
				err, "channels", len(deltas))
		}
		// Leave the deltas dirty: the next tick retries (不丢变化). On the
		// shutdown path the set simply dies with the process — the owner
		// projection key is incarnation-scoped.
		n.mergeProjectionDeltas(deltas)
	}
}
