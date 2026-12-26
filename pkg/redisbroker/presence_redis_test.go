package redisbroker

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/occupancy"
	"github.com/deeplooplabs/messageloop/internal/redistest"
)

// Task 13d → S1M-12: the member key and the channel index are TTL-less (the
// presence liveness derives from the owner incarnation's node lease), and the
// JSON record carries the owner fields. Remove still cleans up the index when
// the last member leaves.
func TestRedisPresenceStore_NoTTLAndCleanup(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	store := NewPresenceStore(redisCfg).(*redisPresenceStore)
	t.Cleanup(func() { _ = store.client.Close() })

	ch := "presence-metrics"
	require.NoError(t, store.Add(context.Background(), ch, &occupancy.PresenceInfo{
		ClientID: "c1", UserID: "u1", NodeID: "node-a", IncarnationID: "inc-a",
	}))
	require.NoError(t, store.Add(context.Background(), ch, &occupancy.PresenceInfo{
		ClientID: "c2", UserID: "u2", NodeID: "node-a", IncarnationID: "inc-a",
	}))

	memberKey := store.memberKey(ch, "c1")
	memberTTL, err := store.client.TTL(context.Background(), memberKey).Result()
	require.NoError(t, err)
	require.Equal(t, time.Duration(-1), memberTTL, "the member key must be written without a TTL (S1M-12)")

	indexKey := store.indexKey(ch)
	indexTTL, err := store.client.TTL(context.Background(), indexKey).Result()
	require.NoError(t, err)
	require.Equal(t, time.Duration(-1), indexTTL, "the index must not carry a TTL either — removal prunes it")

	// The owner incarnation lands in the stored record.
	raw, err := store.client.Get(context.Background(), memberKey).Result()
	require.NoError(t, err)
	require.Contains(t, raw, `"node_id":"node-a"`)
	require.Contains(t, raw, `"incarnation_id":"inc-a"`)

	// Removing one member keeps the index (another member remains).
	require.NoError(t, store.Remove(context.Background(), ch, "c1"))
	exists, err := store.client.Exists(context.Background(), indexKey).Result()
	require.NoError(t, err)
	require.Equal(t, int64(1), exists, "index must survive while members remain")

	// Removing the last member deletes the index entirely.
	require.NoError(t, store.Remove(context.Background(), ch, "c2"))
	exists, err = store.client.Exists(context.Background(), indexKey).Result()
	require.NoError(t, err)
	require.Zero(t, exists, "empty index must be removed")
}

// TestRedisPresenceStore_RemoveIsAtomic verifies P2-11: Remove's
// SCARD->DEL-index decision runs inside the Lua script, so the index can
// never be deleted while the member key still exists ("online but invisible"
// ghost window closed by a concurrent Add).
func TestRedisPresenceStore_RemoveIsAtomic(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	store := NewPresenceStore(redisCfg).(*redisPresenceStore)
	t.Cleanup(func() { _ = store.client.Close() })
	ctx := context.Background()
	ch := "presence-atomic"

	// Hammer Add/Remove concurrently: with the old SCard-then-Del sequence an
	// Add landing between SREM and DEL produced a member key with no index
	// entry. The script makes that state unreachable: every Remove either
	// deletes member+index together or leaves both intact.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = store.Add(ctx, ch, &occupancy.PresenceInfo{ClientID: "c-race", UserID: "u-race"})
				_ = store.Remove(ctx, ch, "c-race")
			}
		}()
	}
	time.Sleep(300 * time.Millisecond)
	close(stop)
	wg.Wait()

	// No ghost state may survive the hammer: if the member key exists, the
	// index must contain it.
	exists, err := store.client.Exists(ctx, store.memberKey(ch, "c-race")).Result()
	require.NoError(t, err)
	members, err := store.client.SMembers(ctx, store.indexKey(ch)).Result()
	require.NoError(t, err)
	if exists == 1 {
		require.Contains(t, members, "c-race",
			"member key must never outlive its index entry (ghost window)")
	}

	// Final Add makes the member online; Get must see it.
	require.NoError(t, store.Add(ctx, ch, &occupancy.PresenceInfo{ClientID: "c-race", UserID: "u-race"}))
	present, err := store.Get(ctx, ch)
	require.NoError(t, err)
	require.Contains(t, present, "c-race", "online member must be visible after Add")
}

// TestRedisPresenceStore_NextOccupancyGenIncr pins B2 §4: the Redis presence
// adapter issues strictly increasing per-channel generations via INCR.
func TestRedisPresenceStore_NextOccupancyGenIncr(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	store := NewPresenceStore(redisCfg).(*redisPresenceStore)
	t.Cleanup(func() { _ = store.client.Close() })
	ctx := context.Background()

	g1, err := store.NextOccupancyGen(ctx, "ch-a")
	require.NoError(t, err)
	require.Greater(t, g1, uint64(0), "the first gen is 1-based, never 0")
	g2, err := store.NextOccupancyGen(ctx, "ch-a")
	require.NoError(t, err)
	require.Greater(t, g2, g1, "gens are strictly increasing per channel")
	gOther, err := store.NextOccupancyGen(ctx, "ch-b")
	require.NoError(t, err)
	require.Equal(t, uint64(1), gOther, "gens are per-channel, not global")
}

// presenceOwnerTestDB isolates the S1M-12 owner-liveness tests from the other
// Redis-backed suites: the 0-7 block is free of 4 (S1M-16 live bus), 5
// (S1M-13 offsets HASH), 6 (S1M-13 offset-resume integration — same DB here
// would collide across package-parallel go test runs) and 7 (S1M-12 read
// repair integration); 3 is the free pick.
const presenceOwnerTestDB = 3

// requirePresenceOwnerRedis pings the owner-liveness test Redis
// (skip-or-fail per MESSAGELOOP_TEST_REDIS_REQUIRED) and hands back a flushed
// config + store pair.
func requirePresenceOwnerRedis(t *testing.T) (*redisPresenceStore, *redis.Client) {
	t.Helper()

	redisCfg := config.RedisConfig{
		Addr:     firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_ADDR"), "127.0.0.1:6379"),
		Password: firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_PASSWORD"), os.Getenv("REDIS_PASSWORD")),
		DB:       presenceOwnerTestDB,
	}

	probe := redis.NewClient(&redis.Options{
		Addr:        redisCfg.Addr,
		Password:    redisCfg.Password,
		DB:          redisCfg.DB,
		DialTimeout: 200 * time.Millisecond,
		MaxRetries:  -1,
	})
	pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := probe.Ping(pingCtx).Err(); err != nil {
		redistest.SkipOrFatal(t, "presence owner-liveness tests", err)
	}
	require.NoError(t, probe.FlushDB(context.Background()).Err())
	t.Cleanup(func() {
		_ = probe.FlushDB(context.Background()).Err()
		_ = probe.Close()
	})

	store := NewPresenceStore(redisCfg).(*redisPresenceStore)
	t.Cleanup(func() { _ = store.client.Close() })
	return store, probe
}

// scriptedOwnerLiveness is a stub occupancy.OwnerLiveness: the view and the
// conclusive confirm verdicts are scripted per "nodeID:incarnationID", and
// every confirm is logged so tests can prove which owners reached the
// conclusive stage.
type scriptedOwnerLiveness struct {
	viewAlive    map[string]bool
	confirmAlive map[string]bool
	// confirmErrKey names one owner whose confirm fails (backend error —
	// the member must stay).
	confirmErrKey string

	mu        sync.Mutex
	confirmed []string
}

func ownerKey(nodeID, incarnationID string) string { return nodeID + ":" + incarnationID }

func (s *scriptedOwnerLiveness) OwnerAlive(nodeID, incarnationID string) bool {
	return s.viewAlive[ownerKey(nodeID, incarnationID)]
}

func (s *scriptedOwnerLiveness) ConfirmOwnerAlive(_ context.Context, nodeID, incarnationID string) bool {
	key := ownerKey(nodeID, incarnationID)
	s.mu.Lock()
	s.confirmed = append(s.confirmed, key)
	s.mu.Unlock()
	if key == s.confirmErrKey {
		return true // backend error: keep the member alive
	}
	return s.confirmAlive[key]
}

func (s *scriptedOwnerLiveness) confirmLog() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.confirmed...)
}

// TestRedisPresenceStore_OwnerDeathReadRepair pins the S1M-12 read repair
// (the assertion property transferred from the retired TTL-evaporation ghost
// path, B2 §5.3): a member whose owner is dead per the membership view AND
// the conclusive node-lease re-check is pruned through presenceRemoveScript
// on the next Get and synthesizes the leave via the hook. A live-owner
// member in the same channel is untouched.
func TestRedisPresenceStore_OwnerDeathReadRepair(t *testing.T) {
	store, admin := requirePresenceOwnerRedis(t)
	ctx := context.Background()
	ch := "owner.death.ch"

	var mu sync.Mutex
	var pruned []string
	store.SetSyntheticLeaveHook(func(_ context.Context, gotCh, clientID string) {
		mu.Lock()
		defer mu.Unlock()
		if gotCh == ch {
			pruned = append(pruned, clientID)
		}
	})
	liveness := &scriptedOwnerLiveness{
		viewAlive: map[string]bool{
			ownerKey("node-dead", "inc-dead"): false,
			ownerKey("node-live", "inc-live"): true,
		},
		confirmAlive: map[string]bool{ownerKey("node-dead", "inc-dead"): false},
	}
	store.SetOwnerLiveness(liveness)

	require.NoError(t, store.Add(ctx, ch, &occupancy.PresenceInfo{
		ClientID: "ghost1", UserID: "u1", NodeID: "node-dead", IncarnationID: "inc-dead",
	}))
	require.NoError(t, store.Add(ctx, ch, &occupancy.PresenceInfo{
		ClientID: "alive1", UserID: "u2", NodeID: "node-live", IncarnationID: "inc-live",
	}))

	present, err := store.Get(ctx, ch)
	require.NoError(t, err)
	require.NotContains(t, present, "ghost1", "the doubly-dead owner's member must be read-repaired away")
	require.Contains(t, present, "alive1", "the live-owner member must survive the same read")

	mu.Lock()
	require.Equal(t, []string{"ghost1"}, pruned, "the read repair must synthesize exactly one leave")
	mu.Unlock()
	require.Equal(t, []string{ownerKey("node-dead", "inc-dead")}, liveness.confirmLog(),
		"only the view-dead owner reaches the conclusive stage")

	// The removal went through presenceRemoveScript: member key gone, index
	// pruned down to the surviving member.
	exists, err := admin.Exists(ctx, store.memberKey(ch, "ghost1")).Result()
	require.NoError(t, err)
	require.Zero(t, exists, "the read repair must delete the member key")
	members, err := admin.SMembers(ctx, store.indexKey(ch)).Result()
	require.NoError(t, err)
	require.Equal(t, []string{"alive1"}, members, "the index must keep only the live member")

	// The next read is stable: no further repair, no further leave.
	present, err = store.Get(ctx, ch)
	require.NoError(t, err)
	require.Contains(t, present, "alive1")
	mu.Lock()
	require.Len(t, pruned, 1, "a repaired member must not synthesize a second leave")
	mu.Unlock()
}

// TestRedisPresenceStore_OwnerAliveVetoKeepsMember pins the review-vetoes-
// the-view invariant: a view miss (membership lag) that the conclusive
// node-lease GET finds alive keeps the member — no prune, no synthetic
// leave, member key intact. A confirm backend error keeps the member too.
func TestRedisPresenceStore_OwnerAliveVetoKeepsMember(t *testing.T) {
	store, admin := requirePresenceOwnerRedis(t)
	ctx := context.Background()
	ch := "owner.veto.ch"

	var mu sync.Mutex
	var pruned []string
	store.SetSyntheticLeaveHook(func(_ context.Context, gotCh, clientID string) {
		mu.Lock()
		defer mu.Unlock()
		pruned = append(pruned, clientID)
	})
	liveness := &scriptedOwnerLiveness{
		viewAlive: map[string]bool{
			ownerKey("node-lag", "inc-lag"): false,
			ownerKey("node-err", "inc-err"): false,
		},
		confirmAlive:  map[string]bool{ownerKey("node-lag", "inc-lag"): true},
		confirmErrKey: ownerKey("node-err", "inc-err"),
	}
	store.SetOwnerLiveness(liveness)

	require.NoError(t, store.Add(ctx, ch, &occupancy.PresenceInfo{
		ClientID: "lagged", UserID: "u1", NodeID: "node-lag", IncarnationID: "inc-lag",
	}))
	require.NoError(t, store.Add(ctx, ch, &occupancy.PresenceInfo{
		ClientID: "errowner", UserID: "u2", NodeID: "node-err", IncarnationID: "inc-err",
	}))

	present, err := store.Get(ctx, ch)
	require.NoError(t, err)
	require.Contains(t, present, "lagged",
		"the confirm found the owner alive: the view lag is vetoed and the member stays")
	require.Contains(t, present, "errowner",
		"a confirm backend error keeps the member for the next read")
	mu.Lock()
	require.Empty(t, pruned, "a vetoed or errored repair must not synthesize a leave")
	mu.Unlock()
	require.ElementsMatch(t, []string{
		ownerKey("node-lag", "inc-lag"), ownerKey("node-err", "inc-err"),
	}, liveness.confirmLog(), "both view-dead owners were confirmed")

	exists, err := admin.Exists(ctx, store.memberKey(ch, "lagged")).Result()
	require.NoError(t, err)
	require.Equal(t, int64(1), exists, "the vetoed member key must be untouched")
}

// TestRedisPresenceStore_EmptyOwnerNeverFiltered pins the standalone/legacy
// degradation: records without owner fields (standalone writes, legacy keys)
// are returned even by a gate that reports every owner dead, and without a
// wired gate no filtering happens at all.
func TestRedisPresenceStore_EmptyOwnerNeverFiltered(t *testing.T) {
	store, _ := requirePresenceOwnerRedis(t)
	ctx := context.Background()
	ch := "owner.empty.ch"

	// Everything-dead gate: proves the filter is keyed on owner fields, not
	// on the gate's mood.
	liveness := &scriptedOwnerLiveness{
		viewAlive: map[string]bool{}, confirmAlive: map[string]bool{},
	}
	store.SetOwnerLiveness(liveness)

	require.NoError(t, store.Add(ctx, ch, &occupancy.PresenceInfo{ClientID: "legacy1", UserID: "u1"}))
	present, err := store.Get(ctx, ch)
	require.NoError(t, err)
	require.Contains(t, present, "legacy1",
		"a record without owner fields is never owner-filtered")
	require.Empty(t, liveness.confirmLog(), "an ownerless record never reaches the gate")

	// No gate wired at all (the standalone shape): same result.
	store.SetOwnerLiveness(nil)
	present, err = store.Get(ctx, ch)
	require.NoError(t, err)
	require.Contains(t, present, "legacy1")
}
