package session

// S1M-04 tests: the sharded session index (lock order, visibility,
// concurrency) and the bounded DrainAll pool.

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestHub_AddThenLookupSession_VisibleImmediately pins the sharded index's
// visibility semantics (spec §7): the index entry is published under the
// session-index shard's write lock together with the connShard registration,
// so a LookupSession immediately after Add observes the fully registered
// session — the same guarantee the former global hub mutex provided.
func TestHub_AddThenLookupSession_VisibleImmediately(t *testing.T) {
	h := newHub(0, 0)
	const n = 500 // well beyond one shard's worth of hits
	for i := 0; i < n; i++ {
		c := newTestClient(t, fmt.Sprintf("session-vis-%d", i), fmt.Sprintf("user-%d", i))
		require.NoError(t, h.Add(c))
		got := h.LookupSession(c.SessionID())
		require.Same(t, c, got, "LookupSession must observe a completed Add immediately")
	}
	assert.Len(t, h.Sessions(), n, "Sessions must aggregate every shard")
}

// TestHub_ConcurrentAddRemoveLookup drives Add / RemoveSessionIfMatches /
// LookupSession / PrepareSessionUser from many goroutines under -race: the
// fixed lock order (session-index shard → connShard; connShards in ascending
// index order for cross-shard migrations) must never deadlock, and the index
// must end up empty again. A watchdog turns a lock-order violation into a
// fast, explicit failure instead of a suite timeout.
func TestHub_ConcurrentAddRemoveLookup(t *testing.T) {
	h := newHub(0, 0)
	const workers = 16
	const perWorker = 50

	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			panic("hub concurrency test deadlocked: lock order violation?")
		}
	}()

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				id := fmt.Sprintf("session-%d-%d", w, i)
				user := fmt.Sprintf("user-%d", i)
				otherUser := fmt.Sprintf("user-b-%d", i)
				c := newTestClient(t, id, user)
				// assert (never require) inside non-test goroutines: require
				// would FailNow off the test goroutine.
				if !assert.NoError(t, h.Add(c), "Add %s", id) {
					return
				}
				assert.Same(t, c, h.LookupSession(id), "lookup after add %s", id)
				// Opposite-direction migrations exercise the ascending
				// connShard locking in PrepareSessionUser.
				assert.NoError(t, h.PrepareSessionUser(id, c, "", otherUser), "migrate %s to %s", id, otherUser)
				assert.NoError(t, h.PrepareSessionUser(id, c, "", user), "migrate %s back to %s", id, user)
				h.RemoveSessionIfMatches(id, c)
				assert.Nil(t, h.LookupSession(id), "lookup after remove %s", id)
			}
		}(w)
	}
	wg.Wait()

	total := 0
	for _, shard := range h.sessionShards {
		shard.mu.RLock()
		total += len(shard.sessions)
		shard.mu.RUnlock()
	}
	require.Zero(t, total, "every session must be gone from the index")
}

// TestHub_PrepareSessionUser_OppositeShardMigrations pins the deadlock-free
// two-shard migration: two goroutines moving sessions between the same pair
// of connShards in opposite directions must both succeed (the shards are
// locked in ascending index order, so one of them serializes).
func TestHub_PrepareSessionUser_OppositeShardMigrations(t *testing.T) {
	h := newHub(0, 0)

	// Pick user names whose shards land on a known (different) pair, then run
	// both migration directions concurrently.
	a, b := "user-shard-a", "user-shard-b"
	idxA, idxB := index(userKey("", a), numHubShards), index(userKey("", b), numHubShards)
	for idxA == idxB {
		a += "x"
		idxA = index(userKey("", a), numHubShards)
	}
	require.NotEqual(t, idxA, idxB)

	clientA := newTestClient(t, "session-shard-a", a)
	clientB := newTestClient(t, "session-shard-b", b)
	require.NoError(t, h.Add(clientA))
	require.NoError(t, h.Add(clientB))

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			assert.NoError(t, h.PrepareSessionUser("session-shard-a", clientA, "", b), "A→B")
			assert.NoError(t, h.PrepareSessionUser("session-shard-a", clientA, "", a), "B→A")
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			assert.NoError(t, h.PrepareSessionUser("session-shard-b", clientB, "", a), "B→A")
			assert.NoError(t, h.PrepareSessionUser("session-shard-b", clientB, "", b), "A→B")
		}
	}()
	wg.Wait()

	// Both sessions are still fully registered on their home users.
	assert.Same(t, clientA, h.LookupSession("session-shard-a"))
	assert.Same(t, clientB, h.LookupSession("session-shard-b"))
	assert.Len(t, h.SessionsByUser("", a), 1)
	assert.Len(t, h.SessionsByUser("", b), 1)
}

// TestHub_DrainAll_ClosesAllSessions pins the pooled DrainAll semantics
// (spec §5): with more sessions than the pool has workers, every session
// receives the disconnect exactly once and DrainAll returns only after all
// closes finished (the select proves the wait). Sessions keep the standard
// per-session test runtime: the concurrent Closes then never share a
// fakeRuntime, whose bookkeeping fields are not concurrency-safe.
func TestHub_DrainAll_ClosesAllSessions(t *testing.T) {
	h := newHub(0, 0)
	const n = drainAllWorkers + 50 // exceeds the worker pool so the semaphore queues
	transports := make([]*mockTransport, n)
	for i := 0; i < n; i++ {
		tr := &mockTransport{}
		transports[i] = tr
		c := newTestClientWithTransport(t, fmt.Sprintf("session-drain-%d", i), fmt.Sprintf("user-%d", i), tr)
		require.NoError(t, h.Add(c))
	}

	done := make(chan struct{})
	go func() {
		h.DrainAll(Disconnect{Code: 3503, Reason: "drain"})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("DrainAll did not return: a session close must have hung")
	}

	for i, tr := range transports {
		tr.mu.Lock()
		closed, count, reason := tr.closed, tr.closeCount, tr.closeReason
		tr.mu.Unlock()
		if !assert.True(t, closed, "transport %d must be closed", i) {
			return
		}
		assert.Equal(t, 1, count, "transport %d must be closed exactly once", i)
		assert.Equal(t, uint32(3503), reason.Code, "transport %d must carry the drain disconnect", i)
	}
}
