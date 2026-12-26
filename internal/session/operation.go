package session

import (
	"context"
	"errors"
)

var (
	// ErrSessionOperationFenced marks an operation whose ownership/attachment
	// lifetime was canceled before it could finish. It is distinct from a
	// request timeout and from a normal backend failure.
	ErrSessionOperationFenced = errors.New("session operation fenced")
	// ErrRPCResultUnknown marks an RPC whose external side effect may have
	// happened even though the owning session no longer accepts the result.
	ErrRPCResultUnknown = errors.New("rpc result unknown after session lifetime ended")
	// ErrPublishResultUnknown marks a publication accepted by the broker whose
	// acknowledgement could not be delivered. Retrying may duplicate it; the
	// caller must recover from history/offset instead of assuming no commit.
	ErrPublishResultUnknown = errors.New("publish committed but acknowledgement was not delivered")
	errSessionClosed        = errors.New("session closed")
)

type operationContextKey struct{}

type operationScope struct {
	session      *Session
	leaseVersion uint64
	parent       context.Context
}

// resetOperationContextLocked replaces the session's ownership/attachment
// operation lifetime. Callers hold s.mu (or are still constructing the
// session before it is published to another goroutine). The cached synchronous
// admission context (S1M-04) is invalidated with the lifetime: a stale cached
// context would be born cancelled.
func (s *Session) resetOperationContextLocked(parent context.Context) {
	if parent == nil {
		parent = context.Background()
	}
	s.opCtx, s.opCancel = context.WithCancelCause(parent)
	s.syncOpCtx = nil
}

// cancelOperationsLocked cancels every operation admitted under the current
// ownership/attachment lifetime. Callers hold s.mu. The cached synchronous
// admission context (S1M-04) is invalidated so the next admission rebuilds
// instead of handing out a context born cancelled.
func (s *Session) cancelOperationsLocked(cause error) {
	if cause == nil {
		cause = ErrSessionOperationFenced
	}
	if s.opCancel != nil {
		s.opCancel(cause)
		s.opCancel = nil
	}
	s.syncOpCtx = nil
}

// noopFinish is the cleanup returned for the cached synchronous admission
// context: the shared derivation is released by the session lifetime (or the
// transport context), never per message.
var noopFinish = func() {}

// beginOperation admits one inbound operation and derives its context from
// the request context plus the session lifetime context. The returned cleanup
// is safe to call multiple times.
//
// S1M-04 (design §2.1 #17): synchronous short operations (subscribe, publish,
// ping, ...) are dispatched one at a time by the connection's read loop, so
// they share ONE cached admission context instead of allocating a
// WithCancelCause + AfterFunc + WithValue chain per inbound message. The
// cache is keyed on (parent, opCtx, leaseVersion): a different transport
// context (resume onto a new connection), a fence / lease re-activation
// (which replaces opCtx and invalidates the cache via
// resetOperationContextLocked), or a lease version bump rebuilds it once.
// Fence semantics are unchanged: the cached context still derives its
// cancellation from the session's opCtx (AfterFunc), so context.Cause carries
// the fence cause and operationLeaseVersion still returns the admission-time
// snapshot. RPC and async operations (survey, cluster refresh) keep deriving
// their own child contexts on their own paths.
func (s *Session) beginOperation(parent context.Context) (context.Context, func(), error) {
	if parent == nil {
		parent = context.Background()
	}

	s.mu.Lock()
	if s.state == SessionClosed || s.state == SessionDetached {
		cause := context.Cause(s.opCtx)
		s.mu.Unlock()
		if cause != nil {
			return nil, nil, cause
		}
		return nil, nil, ErrSessionNotAttached
	}
	if s.opCtx == nil {
		s.resetOperationContextLocked(s.ctx)
	}
	root := s.opCtx
	leaseVersion := s.clusterLeaseVersion
	ctx := s.syncOpCtx
	if ctx == nil || s.syncOpParent != parent || s.syncOpLease != leaseVersion {
		opCtx, cancel := context.WithCancelCause(parent)
		if cause := context.Cause(root); cause != nil {
			cancel(cause)
		}
		// Propagate the session lifetime onto the shared context. stop() is
		// deliberately never called early: the AfterFunc deregisters itself
		// when root (or parent) is done, and the shared context is replaced,
		// not cancelled, on rebuild — an in-flight handler on the previous
		// attachment keeps its fence wiring exactly as before.
		stop := context.AfterFunc(root, func() {
			cancel(context.Cause(root))
		})
		_ = stop
		scope := &operationScope{session: s, leaseVersion: leaseVersion, parent: parent}
		ctx = context.WithValue(opCtx, operationContextKey{}, scope)
		s.syncOpCtx, s.syncOpParent, s.syncOpLease = ctx, parent, leaseVersion
	}
	s.mu.Unlock()

	return ctx, noopFinish, nil
}

// ensureOperation reuses an operation context already created by
// HandleMessage, or admits a standalone call (the exported HandleRPC test
// seam) under the session lifetime.
func (s *Session) ensureOperation(ctx context.Context) (context.Context, func(), error) {
	if scope, ok := ctx.Value(operationContextKey{}).(*operationScope); ok && scope.session == s {
		return ctx, func() {}, nil
	}
	return s.beginOperation(ctx)
}

func operationLeaseVersion(ctx context.Context) (uint64, bool) {
	if scope, ok := ctx.Value(operationContextKey{}).(*operationScope); ok && scope != nil {
		return scope.leaseVersion, true
	}
	return 0, false
}

func operationParent(ctx context.Context) context.Context {
	if scope, ok := ctx.Value(operationContextKey{}).(*operationScope); ok && scope != nil && scope.parent != nil {
		return scope.parent
	}
	return ctx
}

func isOperationFenced(cause error) bool {
	return errors.Is(cause, ErrSessionOperationFenced) ||
		errors.Is(cause, ErrSessionFenced) ||
		errors.Is(cause, errSessionClosed)
}
