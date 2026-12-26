package session

// S1M-04 tests: the synchronous admission context cache. Steady-state
// beginOperation must be allocation-free (the per-message
// WithCancelCause + AfterFunc + WithValue chain is gone), and the fence /
// lease semantics must be unchanged: the shared context still derives its
// cancellation from the session lifetime, and the admission-time lease
// version snapshot stays available to fence checks.

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newOperationTestSession(t *testing.T) *Session {
	t.Helper()
	rt := newFakeRuntime()
	tr := &mockTransport{}
	sess, _, err := NewClient(context.Background(), rt, tr, JSONMarshaler{})
	require.NoError(t, err)
	sess.ForceTestIDs("sess-op-allocs", "user-1", "client-1")
	return sess
}

// TestBeginOperation_SteadyStateAllocatesNothing pins the allocation gate
// (spec §7): after the first admission built the shared context, every
// further synchronous admission under the same parent and lease reuses it
// without allocating. RPC and async paths derive their own children on top,
// so their per-operation allocations are unaffected.
func TestBeginOperation_SteadyStateAllocatesNothing(t *testing.T) {
	sess := newOperationTestSession(t)
	parent := context.Background()

	// Warm the cache: the first admission builds the shared context.
	ctx, finish, err := sess.beginOperation(parent)
	require.NoError(t, err)
	defer finish()
	require.NotNil(t, ctx)

	avg := testing.AllocsPerRun(200, func() {
		opCtx, fin, err := sess.beginOperation(parent)
		if err != nil {
			t.Errorf("beginOperation: %v", err)
			return
		}
		if opCtx != ctx {
			t.Error("steady-state admission must reuse the cached context")
		}
		fin()
	})
	assert.Zero(t, avg, "steady-state synchronous admission must not allocate per message")

	// The cleanup is a no-op and stays idempotent (HandleMessage defers it).
	finish()
	finish()
}

// TestBeginOperation_LeaseBumpRebuildsContext pins the leaseVersion gate
// (spec §4): the scope's leaseVersion is still the admission-time snapshot,
// and a lease bump rebuilds the shared context with the new version.
func TestBeginOperation_LeaseBumpRebuildsContext(t *testing.T) {
	sess := newOperationTestSession(t)
	parent := context.Background()

	ctx, finish, err := sess.beginOperation(parent)
	require.NoError(t, err)
	defer finish()
	lease, ok := operationLeaseVersion(ctx)
	require.True(t, ok, "the shared context must carry the operation scope")
	// ForceTestIDs fills the zero lease version with 1 (connect-time rule).
	assert.Equal(t, uint64(1), lease)

	// AdoptLeaseVersion-style bump under s.mu (no opCtx replacement).
	sess.mu.Lock()
	sess.clusterLeaseVersion = 7
	sess.mu.Unlock()

	rebuilt, finishRebuilt, err := sess.beginOperation(parent)
	require.NoError(t, err)
	defer finishRebuilt()
	require.NotSame(t, ctx, rebuilt, "a lease bump must rebuild the shared context")
	lease, ok = operationLeaseVersion(rebuilt)
	require.True(t, ok)
	assert.Equal(t, uint64(7), lease, "the rebuilt scope must carry the new lease version")

	// Steady state resumes: no further rebuilds.
	again, finishAgain, err := sess.beginOperation(parent)
	require.NoError(t, err)
	defer finishAgain()
	assert.Equal(t, rebuilt, again, "admissions must reuse the rebuilt context")
}

// TestBeginOperation_FenceCancelsSharedContext pins the fence gate (spec §4):
// cancelling the session lifetime reaches the shared context through the
// AfterFunc wiring, context.Cause carries the fence cause, and further
// admissions are rejected with that cause — exactly the pre-S1M-04 behavior.
func TestBeginOperation_FenceCancelsSharedContext(t *testing.T) {
	sess := newOperationTestSession(t)
	parent := context.Background()

	ctx, finish, err := sess.beginOperation(parent)
	require.NoError(t, err)
	defer finish()

	sess.mu.Lock()
	sess.cancelOperationsLocked(ErrSessionOperationFenced)
	sess.mu.Unlock()

	// The AfterFunc propagation runs asynchronously; Done closes exactly when
	// the cause has been applied.
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("the fence never reached the shared operation context")
	}
	assert.ErrorIs(t, context.Cause(ctx), ErrSessionOperationFenced,
		"the fence must cancel the shared operation context")

	// While the state gate is still open (neither Closed nor Detached), an
	// admission is handed a context born cancelled with the fence cause —
	// the pre-S1M-04 semantics the handlers' Cause checks rely on.
	reAdmitted, finishRe, err := sess.beginOperation(parent)
	require.NoError(t, err)
	defer finishRe()
	select {
	case <-reAdmitted.Done():
	default:
		t.Fatal("an admission after a fence must be born cancelled")
	}
	assert.ErrorIs(t, context.Cause(reAdmitted), ErrSessionOperationFenced)

	// Once the session is closed the state gate rejects with the cause.
	require.NoError(t, sess.Close(Disconnect{}))
	_, _, err = sess.beginOperation(parent)
	require.Error(t, err, "admission after close must be rejected")
	assert.True(t, isOperationFenced(err), "the rejection cause must be a fence cause")
}

// TestBeginOperation_ReactivateLeaseRebuildsLiveContext pins the lease
// re-activation path: cancel + opCtx replacement (ReactivateLease) invalidates
// the cache, so the next admission gets a live context with the new lease
// version instead of one born cancelled.
func TestBeginOperation_ReactivateLeaseRebuildsLiveContext(t *testing.T) {
	sess := newOperationTestSession(t)
	parent := context.Background()

	ctx, finish, err := sess.beginOperation(parent)
	require.NoError(t, err)
	defer finish()

	require.NoError(t, sess.ReactivateLease(9))

	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("the re-activation never reached the shared operation context")
	}
	assert.ErrorIs(t, context.Cause(ctx), ErrSessionOperationFenced,
		"the re-activation must cancel the previously shared context")

	rebuilt, finishRebuilt, err := sess.beginOperation(parent)
	require.NoError(t, err)
	defer finishRebuilt()
	require.NotSame(t, ctx, rebuilt, "the re-activation must rebuild the shared context")
	select {
	case <-rebuilt.Done():
		t.Fatal("the rebuilt admission context must be live after ReactivateLease")
	default:
	}
	lease, ok := operationLeaseVersion(rebuilt)
	require.True(t, ok)
	assert.Equal(t, uint64(9), lease, "the rebuilt scope must carry the re-activated lease version")
}
