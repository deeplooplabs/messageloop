package runtime

// S1M-18 tests (design §3.4:351 batching default-on, §3.4:353 projection
// batch flush). The flush behavior is exercised against a stateful in-memory
// query store that mirrors the Redis Lua semantics (HGET + net increment +
// delete-at-zero + full replace), so the consistency protocol with the
// repairer's ReplaceNodeChannels is hammered without a live Redis; the
// Redis-backed store behavior is covered by the pkg/redisbroker suite.

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/config"
)

// projectionFlushTestStore is a stateful in-memory ClusterQueryStore that
// mirrors the Redis projection semantics: per-channel adjustments apply the
// Lua net-increment (delete at ≤ 0), ReplaceNodeChannels fully replaces the
// key, ListChannels aggregates. It records batch calls (deltas + TTL) and
// replaces so the flush-loop and convergence tests can assert what the store
// saw.
type projectionFlushTestStore struct {
	mu    sync.Mutex
	state map[string]int64

	batches      []map[string]int64
	batchTTLs    []time.Duration
	replaceCalls int

	failBatchErr   error
	failReplaceErr error
}

func newProjectionFlushTestStore() *projectionFlushTestStore {
	return &projectionFlushTestStore{state: make(map[string]int64)}
}

// applyDelta mirrors the adjustment script: net ≤ 0 deletes the field.
func applyProjectionDelta(state map[string]int64, channel string, delta int64) {
	next := state[channel] + delta
	if next <= 0 {
		delete(state, channel)
		return
	}
	state[channel] = next
}

func (s *projectionFlushTestStore) Start(context.Context) error    { return nil }
func (s *projectionFlushTestStore) Shutdown(context.Context) error { return nil }

func (s *projectionFlushTestStore) AdjustChannelSubscriptions(_ context.Context, channel string, delta int64, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	applyProjectionDelta(s.state, channel, delta)
	return nil
}

func (s *projectionFlushTestStore) AdjustChannelSubscriptionsBatch(_ context.Context, deltas map[string]int64, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failBatchErr != nil {
		return s.failBatchErr
	}
	recorded := make(map[string]int64, len(deltas))
	for channel, delta := range deltas {
		recorded[channel] = delta
	}
	s.batches = append(s.batches, recorded)
	s.batchTTLs = append(s.batchTTLs, ttl)
	for channel, delta := range deltas {
		applyProjectionDelta(s.state, channel, delta)
	}
	return nil
}

func (s *projectionFlushTestStore) ReplaceNodeChannels(_ context.Context, channels map[string]int64, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failReplaceErr != nil {
		return s.failReplaceErr
	}
	s.replaceCalls++
	s.state = make(map[string]int64, len(channels))
	for channel, count := range channels {
		if channel == "" || count <= 0 {
			continue
		}
		s.state[channel] = count
	}
	return nil
}

func (s *projectionFlushTestStore) ListChannels(context.Context) ([]ClusterChannelInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	info := make([]ClusterChannelInfo, 0, len(s.state))
	for channel, subscribers := range s.state {
		info = append(info, ClusterChannelInfo{Name: channel, Subscribers: subscribers})
	}
	return info, nil
}

func (s *projectionFlushTestStore) ListNodeProjections(context.Context) ([]ClusterNodeProjection, error) {
	return nil, nil
}

func (s *projectionFlushTestStore) DeleteNodeProjection(context.Context, string, string) error {
	return nil
}

func (s *projectionFlushTestStore) snapshotState() map[string]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make(map[string]int64, len(s.state))
	for k, v := range s.state {
		cp[k] = v
	}
	return cp
}

func (s *projectionFlushTestStore) snapshotBatches() []map[string]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]map[string]int64(nil), s.batches...)
}

func (s *projectionFlushTestStore) snapshotReplaceCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.replaceCalls
}

// multiSessionDirectory is a SessionDirectory fake that keeps one lease PER
// session (fakeSessionDirectory is single-lease by design), so the convergence
// hammer can host many concurrent sessions on one node. CAS compares against
// the per-session record exactly like the real directory; the optional claim
// extension is deliberately not implemented (legacy CAS path).
type multiSessionDirectory struct {
	mu     sync.Mutex
	leases map[string]*ClusterSessionLease
}

func newMultiSessionDirectory() *multiSessionDirectory {
	return &multiSessionDirectory{leases: make(map[string]*ClusterSessionLease)}
}

func (d *multiSessionDirectory) Start(context.Context) error    { return nil }
func (d *multiSessionDirectory) Shutdown(context.Context) error { return nil }
func (d *multiSessionDirectory) PutNodeLease(context.Context, *ClusterNodeLease, time.Duration) error {
	return nil
}
func (d *multiSessionDirectory) GetNodeLease(context.Context, string, string) (*ClusterNodeLease, error) {
	return nil, nil
}
func (d *multiSessionDirectory) CompareAndSwapSessionLease(_ context.Context, expected, desired *ClusterSessionLease, _ time.Duration) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	current := d.leases[desired.SessionID]
	if !fakeLeaseEqual(current, expected) {
		return false, nil
	}
	d.leases[desired.SessionID] = desired
	return true, nil
}
func (d *multiSessionDirectory) GetSessionLease(_ context.Context, sessionID string) (*ClusterSessionLease, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.leases[sessionID], nil
}
func (d *multiSessionDirectory) DeleteSessionLease(context.Context, string) error { return nil }
func (d *multiSessionDirectory) PutSessionSnapshot(context.Context, *ClusterSessionSnapshot, time.Duration) error {
	return nil
}
func (d *multiSessionDirectory) GetSessionSnapshot(context.Context, string) (*ClusterSessionSnapshot, error) {
	return nil, nil
}
func (d *multiSessionDirectory) DeleteSessionSnapshot(context.Context, string) error { return nil }
func (d *multiSessionDirectory) AddUserSession(context.Context, string, string, string, time.Duration) error {
	return nil
}
func (d *multiSessionDirectory) RemoveUserSession(context.Context, string, string, string) error {
	return nil
}
func (d *multiSessionDirectory) ListUserSessions(context.Context, string, string) ([]string, error) {
	return nil, nil
}

// flushTestNode builds a cluster-enabled node wired to the given store with
// the given projection flush interval (the offsetFlushTestNode precedent).
func flushTestNode(t *testing.T, store *projectionFlushTestStore, interval time.Duration) (*Node, SessionDirectory) {
	t.Helper()
	directory := newMultiSessionDirectory()
	clusterRuntime, err := NewCluster(ClusterOptions{Enabled: true, NodeID: "flush-node", IncarnationID: "inc-1", Backend: "memory"}, ClusterDependencies{
		SessionDirectory: directory,
		CommandBus:       &fakeClusterCommandBus{},
		QueryStore:       store,
	})
	require.NoError(t, err)
	node := NewNode(nil)
	node.SetCluster(clusterRuntime)
	node.SetProjectionFlushInterval(interval)
	return node, directory
}

// attachFlushClient registers an attached client with one exact subscription.
func attachFlushClient(t *testing.T, node *Node, sessionID, channel string) *Client {
	t.Helper()
	ctx := context.Background()
	client, _, err := NewClient(ctx, node, noopTransport{}, JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs(sessionID, "user-"+sessionID, "client-"+sessionID)
	require.NoError(t, node.AddClient(client))
	require.NoError(t, node.AddSubscription(ctx, channel, NewSubscriber(client, false)))
	return client
}

// TestNewNode_BatchingDefaultOn pins the S1M-18 §2 default: without any
// server.broadcast block the batcher exists and carries the documented
// default settings.
func TestNewNode_BatchingDefaultOn(t *testing.T) {
	node := NewNode(nil)
	require.NotNil(t, node.batcher, "batching must be on by default (nil broadcast block)")
	assert.Equal(t, config.DefaultBatchMaxDelay, node.batcher.settings.MaxDelay)
	assert.Equal(t, config.DefaultBatchMaxMessages, node.batcher.settings.MaxMessages)
	assert.Equal(t, config.DefaultBatchMaxBytes, node.batcher.settings.MaxBatchBytes)
	assert.Equal(t, config.DefaultBatchMinSubscribers, node.batcher.settings.MinSubscribers)
	assert.Equal(t, config.DefaultBatchIdleReap, node.batcher.settings.IdleReap)
}

// TestNewNode_BatchingBlockDefaultsOn pins that an empty broadcast block
// (enabled omitted) behaves exactly like a nil block.
func TestNewNode_BatchingBlockDefaultsOn(t *testing.T) {
	node := NewNode(&config.Server{Broadcast: &config.BatchingConfig{}})
	require.NotNil(t, node.batcher, "an empty broadcast block keeps batching on")
	assert.Equal(t, config.DefaultBatchMinSubscribers, node.batcher.settings.MinSubscribers)
}

// TestNewNode_BatchingExplicitlyDisabled pins the opt-out: `enabled: false`
// leaves the batcher nil so every publication takes the direct hub fan-out.
func TestNewNode_BatchingExplicitlyDisabled(t *testing.T) {
	off := false
	node := NewNode(&config.Server{Broadcast: &config.BatchingConfig{Enabled: &off}})
	assert.Nil(t, node.batcher, "enabled: false must not construct the batcher")

	// Inert-document rule: with the switch off, invalid bounds stay valid
	// config (Validate skips the gate) and the batcher stays nil.
	on := true
	valid := &config.BatchingConfig{Enabled: &on, MinSubscribers: 100, MaxDelay: "15ms"}
	node = NewNode(&config.Server{Broadcast: valid})
	require.NotNil(t, node.batcher)
	assert.Equal(t, 100, node.batcher.settings.MinSubscribers)
	assert.Equal(t, 15*time.Millisecond, node.batcher.settings.MaxDelay)

	// A Resolve failure must not fail startup — warn and stay disabled.
	node = NewNode(&config.Server{Broadcast: &config.BatchingConfig{MaxDelay: "bogus"}})
	assert.Nil(t, node.batcher, "an invalid broadcast block disables batching without failing startup")
}

// TestProjectionDirtySet_NetZeroSkips pins the unit-level net-0 rule: a
// channel whose deltas cancel is omitted from the take, so the flush makes no
// store call for it (no write, no TTL refresh).
func TestProjectionDirtySet_NetZeroSkips(t *testing.T) {
	node := NewNode(nil)
	node.markProjectionDirty("ch.a", 1)
	node.markProjectionDirty("ch.b", 2)
	node.markProjectionDirty("ch.a", -1)
	node.markProjectionDirty("ch.b", -2)

	deltas := node.takeProjectionDeltas()
	assert.Empty(t, deltas, "fully cancelled channels must not reach the flush")

	// Mixed set: only the non-zero remainder survives.
	node.markProjectionDirty("ch.a", 1)
	node.markProjectionDirty("ch.a", -1)
	node.markProjectionDirty("ch.c", 3)
	deltas = node.takeProjectionDeltas()
	require.Len(t, deltas, 1)
	assert.Equal(t, int64(3), deltas["ch.c"])

	// A take on an empty set returns nil so the flush skips the store call.
	assert.Nil(t, node.takeProjectionDeltas())

	// Merge-back restores taken deltas for retry (不丢变化).
	node.markProjectionDirty("ch.d", 4)
	taken := node.takeProjectionDeltas()
	node.mergeProjectionDeltas(taken)
	again := node.takeProjectionDeltas()
	require.Len(t, again, 1)
	assert.Equal(t, int64(4), again["ch.d"])
}

// TestProjectionFlushLoop_BatchesWithinInterval pins the §3 flush contract:
// dirty deltas reach the store within one interval as ONE batch carrying the
// shared projection TTL, and a steady state costs zero further commands.
func TestProjectionFlushLoop_BatchesWithinInterval(t *testing.T) {
	ctx := context.Background()
	store := newProjectionFlushTestStore()
	node, _ := flushTestNode(t, store, 20*time.Millisecond)
	require.NoError(t, node.Run(ctx))
	t.Cleanup(node.Shutdown)

	attachFlushClient(t, node, "sess-flush-a", "flush.a.ch")
	require.Eventually(t, func() bool {
		batches := store.snapshotBatches()
		return len(batches) >= 1 && batches[len(batches)-1]["flush.a.ch"] == 1
	}, 2*time.Second, 5*time.Millisecond, "the subscription delta must flush within one interval")

	// The batch carries the shared projection TTL (10 min, unchanged).
	ttls := store.batchTTLs
	require.NotEmpty(t, ttls)
	assert.Equal(t, defaultClusterQueryProjectionTTL, ttls[len(ttls)-1], "the flush TTL rides defaultClusterQueryProjectionTTL")

	// Steady state: no more writes without new adjustments.
	time.Sleep(80 * time.Millisecond)
	assert.Len(t, store.snapshotBatches(), len(ttls), "an unchanged dirty set must cost zero commands per tick")

	// A second subscription on the same channel flushes the new net delta.
	attachFlushClient(t, node, "sess-flush-b", "flush.a.ch")
	require.Eventually(t, func() bool {
		batches := store.snapshotBatches()
		return len(batches) >= 2 && batches[len(batches)-1]["flush.a.ch"] == 1
	}, 2*time.Second, 5*time.Millisecond, "the second subscription's delta must flush again")

	assert.Equal(t, int64(2), store.snapshotState()["flush.a.ch"])
}

// TestProjectionFlushLoop_NetZeroChannelMakesNoWrite pins the loop-level
// net-0 rule (§4): a subscribe/unsubscribe pair inside one flush window
// produces no store call at all for the channel (no write, no TTL refresh).
// The node is deliberately not Run — the manual flush below stands in for the
// tick (flushProjectionDeltas IS the tick body), which keeps the pair
// deterministic and lets the interval flip to 0 at the end happen with no
// live loop (the Set* contract is future-starts-only, the SetOffsetFlushInterval
// precedent).
func TestProjectionFlushLoop_NetZeroChannelMakesNoWrite(t *testing.T) {
	ctx := context.Background()
	store := newProjectionFlushTestStore()
	node, _ := flushTestNode(t, store, 10*time.Second)

	client := attachFlushClient(t, node, "sess-flush-zero", "flush.zero.ch")
	require.NoError(t, node.RemoveSubscription("flush.zero.ch", client))

	node.flushProjectionDeltas(ctx)
	assert.Empty(t, store.snapshotBatches(),
		"a net-zero dirty set must skip the store call entirely")
	assert.Empty(t, store.snapshotState(), "no field may be written for the net-zero channel")

	// The interval-0 escape hatch keeps the pre-S1M-18 per-adjustment path.
	node.SetProjectionFlushInterval(0)
	require.NoError(t, node.AddSubscription(ctx, "flush.direct.ch", NewSubscriber(client, false)))
	assert.Equal(t, int64(1), store.snapshotState()["flush.direct.ch"],
		"interval 0 must route the adjustment directly to the store")
}

// TestProjectionFlush_ShutdownDrains pins the bounded Shutdown 排空: deltas
// still dirty when the node stops are flushed once, synchronously, before the
// control plane shuts down (loop interval long enough that only the drain can
// deliver). It also pins the client-teardown interplay: a subscriber that the
// shutdown drain-all unsubscribes nets its delta to zero, so the drain makes
// no write for it — the projection must never outlive its own truth.
func TestProjectionFlush_ShutdownDrains(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	store := newProjectionFlushTestStore()
	node, _ := flushTestNode(t, store, 10*time.Second) // the tick never fires in this test
	require.NoError(t, node.Run(ctx))

	// A dirty delta that no client teardown can cancel must be drained.
	node.markProjectionDirty("flush.drain.ch", 1)
	// A live subscriber whose unsubscribe (during the shutdown drain-all)
	// cancels its own +1 must end at net zero — no phantom write.
	attachFlushClient(t, node, "sess-flush-drain", "flush.drain.ch")
	assert.Empty(t, store.snapshotBatches(), "nothing may flush before shutdown with a 10s interval")

	cancel()
	node.Shutdown()

	batches := store.snapshotBatches()
	require.Len(t, batches, 1, "the shutdown drain must flush exactly once")
	assert.Equal(t, map[string]int64{"flush.drain.ch": 1}, batches[0],
		"the drain carries the orphan delta; the cancelled subscription nets to zero and is omitted")
	assert.Equal(t, defaultClusterQueryProjectionTTL, store.batchTTLs[0], "the drain rides the shared projection TTL")
}

// TestProjectionFlush_GetChannelsLagWithinInterval pins the §3 read-side
// bound: GetChannels (Server API → ListChannels) observes a subscription at
// most one flush interval late.
func TestProjectionFlush_GetChannelsLagWithinInterval(t *testing.T) {
	ctx := context.Background()
	store := newProjectionFlushTestStore()
	interval := 30 * time.Millisecond
	node, _ := flushTestNode(t, store, interval)
	require.NoError(t, node.Run(ctx))
	t.Cleanup(node.Shutdown)

	attachFlushClient(t, node, "sess-flush-lag", "flush.lag.ch")
	start := time.Now()
	require.Eventually(t, func() bool {
		channels, err := node.Channels(ctx)
		if err != nil {
			return false
		}
		for _, ch := range channels {
			if ch.Name == "flush.lag.ch" && ch.Subscribers == 1 {
				return true
			}
		}
		return false
	}, 2*time.Second, 2*time.Millisecond, "GetChannels must see the subscription within one flush interval")
	elapsed := time.Since(start)
	assert.Less(t, elapsed, 10*interval,
		"the projection lag must track the flush interval, not the reconcile period")

	// And the deterministic form: one manual flush makes the store current
	// immediately, independent of ticker scheduling.
	attachFlushClient(t, node, "sess-flush-lag2", "flush.lag2.ch")
	node.flushProjectionDeltas(ctx)
	channels, err := node.Channels(ctx)
	require.NoError(t, err)
	found := false
	for _, ch := range channels {
		if ch.Name == "flush.lag2.ch" && ch.Subscribers == 1 {
			found = true
		}
	}
	assert.True(t, found, "a manual flush must make the projection current")
}

// TestProjectionFlush_ConvergesUnderHammer pins the §3 consistency protocol:
// concurrent subscribe/unsubscribe hammers interleaved with repairer replace
// rounds never wedge the node, and after the clients quiesce the dirty set
// drains and the NEXT replace converges the store on the hub truth (the
// minimum acceptance invariant).
func TestProjectionFlush_ConvergesUnderHammer(t *testing.T) {
	ctx := context.Background()
	store := newProjectionFlushTestStore()
	node, directory := flushTestNode(t, store, 5*time.Millisecond)
	require.NoError(t, node.Run(ctx))
	t.Cleanup(node.Shutdown)

	repairer := NewClusterRepairer(node, directory, store, ClusterRepairerConfig{}).(*clusterRepairer)

	const (
		hammerGoroutines = 6
		hammerIters      = 40
		hammerChannels   = 6
	)
	channels := make([]string, hammerChannels)
	for i := range channels {
		channels[i] = fmt.Sprintf("hammer.ch.%d", i)
	}

	stop := make(chan struct{})
	var repairWG sync.WaitGroup
	repairWG.Add(1)
	go func() {
		defer repairWG.Done()
		ticker := time.NewTicker(3 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				if err := repairer.repairProjections(context.Background()); err != nil {
					t.Logf("repair round failed: %v", err)
				}
			}
		}
	}()

	var hammerWG sync.WaitGroup
	for g := 0; g < hammerGoroutines; g++ {
		hammerWG.Add(1)
		go func(g int) {
			defer hammerWG.Done()
			client, _, err := NewClient(ctx, node, noopTransport{}, JSONMarshaler{})
			if err != nil {
				t.Errorf("hammer client %d: %v", g, err)
				return
			}
			client.ForceTestIDs(fmt.Sprintf("sess-hammer-%d", g), fmt.Sprintf("user-hammer-%d", g), fmt.Sprintf("client-hammer-%d", g))
			if err := node.AddClient(client); err != nil {
				t.Errorf("hammer add client %d: %v", g, err)
				return
			}
			for i := 0; i < hammerIters; i++ {
				ch := channels[(g+i)%hammerChannels]
				if err := node.AddSubscription(ctx, ch, NewSubscriber(client, false)); err != nil {
					t.Errorf("hammer subscribe %d/%d: %v", g, i, err)
					return
				}
				if err := node.RemoveSubscription(ch, client); err != nil {
					t.Errorf("hammer unsubscribe %d/%d: %v", g, i, err)
					return
				}
			}
		}(g)
	}
	hammerWG.Wait()
	close(stop)
	repairWG.Wait()

	// Quiesce: stop the flush loop — its bounded stop performs the final
	// drain, so afterwards no goroutine touches the dirty set or the store.
	node.stopProjectionFlushLoop()
	require.Eventually(t, func() bool {
		node.projectionMu.Lock()
		defer node.projectionMu.Unlock()
		return len(node.projectionDirty) == 0
	}, 2*time.Second, 2*time.Millisecond, "the dirty set must be empty after the shutdown drain")

	// The next replace must converge the store on the hub truth.
	require.NoError(t, repairer.repairProjections(context.Background()))

	want := make(map[string]int64)
	for _, ch := range node.hub.GetActiveChannels() {
		if ch.Name != "" && ch.Subscribers > 0 {
			want[ch.Name] = int64(ch.Subscribers)
		}
	}
	got := store.snapshotState()
	assert.Equal(t, want, got,
		"after the next ReplaceNodeChannels the projection must converge on the hub truth")
	require.Greater(t, store.snapshotReplaceCalls(), 0, "the hammer must have driven at least one replace")
}

// TestRepairProjections_MergesAbsorbedDeltasOnReplaceFailure pins the
// failure branch of the absorption protocol: a failed replace must not lose
// the absorbed deltas — they are merged back so the flush loop retries.
func TestRepairProjections_MergesAbsorbedDeltasOnReplaceFailure(t *testing.T) {
	store := newProjectionFlushTestStore()
	node, directory := flushTestNode(t, store, 0) // direct path fills the store, not the dirty set
	node.SetProjectionFlushInterval(time.Hour)    // re-enable batching, but never tick

	attachFlushClient(t, node, "sess-absorb", "absorb.ch")

	dirty := node.takeProjectionDeltas()
	require.Len(t, dirty, 1, "the subscription delta must be dirty (batching enabled)")
	node.mergeProjectionDeltas(dirty)

	store.mu.Lock()
	store.failReplaceErr = assert.AnError
	store.mu.Unlock()
	repairer := NewClusterRepairer(node, directory, store, ClusterRepairerConfig{}).(*clusterRepairer)
	require.ErrorIs(t, repairer.repairProjections(context.Background()), assert.AnError)

	// The absorbed delta is back in the dirty set for the next flush.
	node.projectionMu.Lock()
	pending := len(node.projectionDirty)
	node.projectionMu.Unlock()
	assert.Equal(t, 1, pending, "a failed replace must merge the absorbed deltas back")

	// A successful replace converges and clears them.
	store.mu.Lock()
	store.failReplaceErr = nil
	store.mu.Unlock()
	require.NoError(t, repairer.repairProjections(context.Background()))
	assert.Equal(t, int64(1), store.snapshotState()["absorb.ch"])
	node.projectionMu.Lock()
	pending = len(node.projectionDirty)
	node.projectionMu.Unlock()
	assert.Zero(t, pending, "a successful replace absorbs the deltas for good")
}
