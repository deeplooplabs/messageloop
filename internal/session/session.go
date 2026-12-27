package session

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/protobuf/proto"

	"github.com/deeplooplabs/messageloop/internal/log"
	"github.com/deeplooplabs/messageloop/internal/proxy"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// SessionState is the lifecycle state of a Session (KD-K2). Detached is only
// the local handover window: the process still holds the Session and the
// Directory still recognizes this fencing, but the attachment is torn off.
// A fenced node never enters Detached.
type SessionState uint8

const (
	SessionAuthenticating SessionState = iota + 1
	SessionAttached
	SessionDetached
	SessionClosed
)

// Attachment is one transport binding: the socket plus how bytes are framed.
// It does not own subscriptions, fencing, or Occupancy.
type Attachment struct {
	Transport Transport
	Marshaler Marshaler
	Protocol  string // "ws" | "grpc" | "quic" | "kcp"
}

// Send queue depths (§7 of the PR-KA-B1 spec).
const (
	sendQueueControlDepth = 32
	sendQueueDataDepth    = 256
)

var (
	// ErrSendQueueFull is returned by Send when a queue lane is full (Data
	// 256 / Control 32). The session is closed with DisconnectSlowConsumer.
	ErrSendQueueFull = errors.New("send queue full")
	// ErrSessionNotAttached is returned by Send on a session that has no
	// live writer (Detached window, or after Close).
	ErrSessionNotAttached = errors.New("session not attached")
	// ErrOutboundTooLarge is returned by Send when the marshaled frame
	// exceeds MaxMessageSize (§7: the outbound path honors the same cap as
	// the inbound path).
	ErrOutboundTooLarge = errors.New("outbound frame exceeds MaxMessageSize")
	// errMarshalerChanged is returned by enqueueBytes when the session's
	// current attachment encoding no longer matches the marshaler the frame
	// bytes were produced with (a resume/reattach swapped the attachment
	// between marshaling and enqueueing). Callers holding the original
	// message re-marshal and retry; it never reaches clients.
	errMarshalerChanged = errors.New("marshaler changed during send")
)

var broadcastEnqueueHookForTest atomic.Pointer[func()]

// SetBroadcastEnqueueHookForTest installs a test-only observer invoked after
// a frame is accepted by the send queue (both the blocking enqueueBytes and
// the S1M-17 non-blocking entries). Since the non-blocking fan-out no longer
// observes the write confirmation, "accepted" is the only observable step.
// A nil hook restores the default no-op behavior.
func SetBroadcastEnqueueHookForTest(fn func()) {
	if fn == nil {
		broadcastEnqueueHookForTest.Store(nil)
		return
	}
	broadcastEnqueueHookForTest.Store(&fn)
}

// Session is the recoverable logical connection (KD-K2). The Hub holds this
// pointer for the lifetime of the session on this node; a local resume only
// replaces the Attachment, never the Session object.
type Session struct {
	mu  sync.RWMutex
	ctx context.Context
	// opCtx/opCancel are the current ownership/attachment operation lifetime.
	// Every admitted inbound operation derives its context from opCtx; Fence,
	// Close, Detach and an explicit lease re-activation cancel it.
	opCtx    context.Context
	opCancel context.CancelCauseFunc
	// syncOpCtx/syncOpParent/syncOpLease are the S1M-04 cached admission
	// context shared by synchronous short operations (one derivation per
	// (parent, opCtx, leaseVersion) instead of one per inbound message —
	// see beginOperation). Guarded by mu alongside opCtx; invalidated by
	// resetOperationContextLocked.
	syncOpCtx    context.Context
	syncOpParent context.Context
	syncOpLease  uint64
	user         string // authenticated user ID, empty before connect
	// namespace is the multi-tenant scope resolved at connect time (auth
	// proxy UserInfo.namespace, falling back to the static server.namespace).
	// Every client-visible channel must live under it ("ns:topic"); the
	// session-boundary guard (checkNamespace) enforces that on every channel
	// entry point. Empty only for sessions that never completed the namespaced
	// connect path (test harnesses).
	namespace string
	// client is the client-reported device/end ID.
	client string
	// clientType is the client-reported Connect.client_type, remembered at
	// connect time so the proxy lifecycle hooks can carry the session's full
	// identity. Empty on sessions that never completed connect (test
	// harnesses) and untouched by a local resume (the resumed session keeps
	// its original identity).
	clientType string
	// session is the server-issued session ID.
	session string
	// authenticated is set once Connect completed successfully.
	authenticated bool
	// state is the session lifecycle state; it is never left at the zero
	// value: NewClient starts every session at SessionAuthenticating.
	state SessionState
	// attachment is the current transport binding. The initial attachment
	// is created by NewClient; Attach replaces it on resume.
	attachment *Attachment
	// out is the single outbound queue. It is dropped on Detach and
	// recreated on Attach.
	out *sendQueue
	// delegate, when set, routes this connection's reads/writes/close to the
	// canonical session object: after a local resume the temporary
	// Authenticating session becomes a read-loop shell over the resumed
	// session (the resumed object keeps serving from the new attachment).
	delegate *Session
	// loopAtt is the attachment this connection object was created with
	// (immutable). A read loop whose loopAtt is no longer the session's
	// current attachment belongs to a detached connection and must not tear
	// the session down.
	loopAtt *Attachment
	rt      Runtime

	// Connection metadata
	protocol    string // ws, grpc, quic, or kcp
	connectedAt time.Time

	// Heartbeat fields
	lastActivity    time.Time
	heartbeatCancel context.CancelFunc
	// pingDeadline is the one-shot timer armed after every outbound server
	// ping; it disconnects with 3511 when it fires unanswered (strategy B).
	// Guarded by mu. See heartbeat.go.
	pingDeadline *time.Timer
	// heartbeatDisconnectOnce makes the 3511 close idempotent: when the ping
	// deadline and the idle ticker race, exactly one caller issues the close
	// and counts heartbeat_idle_disconnects_total.
	heartbeatDisconnectOnce atomic.Bool

	// Tracks channels this session is subscribed to, for presence cleanup.
	subscribedChannels map[string]struct{}
	// occupancyGen records, per channel, the highest occupancy generation
	// already applied for an event ABOUT this session (S1M-03; formerly the
	// node-level lastApplied table, which grew with channels × sessions and
	// was never cleaned). It lives here so exact unsubscribes drop the
	// channel entry and Close drops the whole map; wildcard-covered channels
	// (no per-channel subscription entry) fall back to the session lifetime.
	// Guarded by mu, like subscribedChannels.
	occupancyGen        map[string]uint64
	clusterLeaseVersion uint64

	// Rate limiter for publish operations.
	publishLimiter *rate.Limiter

	// surveyInFlight guards against a second client survey while the first
	// worker is still collecting responses (KD-15: one survey per session).
	surveyInFlight atomic.Bool
	// surveyLimiter rate-limits client survey initiation: 1/s, burst 1.
	surveyLimiter *rate.Limiter

	// metricsCharged is set once AddClient has counted this connection in
	// ConnectionsTotal; Close only decrements the gauge when it is set.
	metricsCharged bool

	// admissionTicket carries the S1M-14 admission slots (pending + total)
	// held by the transport connection this session object was created for.
	// The pending slot is released when the Connected frame goes out; the
	// connection's close func releases the rest. Sessions built outside
	// NewClient carry the zero-value ticket (no slots). Guarded by mu.
	admissionTicket ConnectionTicket
	// resumeSlotHeld records that this session's remote resume acquired a
	// node-level resume concurrency slot (S1M-14, design §3.3 resume): the
	// slot spans from the resume lease read to the completion of
	// subscription recovery, with the connection teardown as backstop.
	// Guarded by mu.
	resumeSlotHeld bool

	// detachTimer is the resume_window expiry armed by Detach (S1M-10, design
	// §3.2 detached 保留期): a session left Detached for the configured
	// window is deregistered (release + hub removal). The callback re-checks
	// the state atomically, so a local resume (reattach) that wins the race
	// between the timer firing and the terminal transition survives. Guarded
	// by mu; nil when the runtime configures no window (0 = disabled).
	detachTimer *time.Timer
}

// Client is the transitional alias for Session (PR-KA-B1 §2): the kernel type
// is Session; the alias keeps external callers and tests compiling while the
// rename settles.
type Client = Session

// canonical lives in the Takeover module (takeover.go) with the rest of the
// local-resume identity algebra.

// State returns the session lifecycle state.
func (s *Session) State() SessionState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.state
}

// String returns the numeric state as a string (metrics/logging).
func (s SessionState) String() string {
	switch s {
	case SessionAuthenticating:
		return "1"
	case SessionAttached:
		return "2"
	case SessionDetached:
		return "3"
	case SessionClosed:
		return "4"
	default:
		return "unknown"
	}
}

// queuedFrame is one marshaled outbound frame in the send queue.
type queuedFrame struct {
	bytes   []byte
	control bool
	// done is signaled with the write result once the frame was handed to
	// the transport (or failed). Send waits on it, so a caller observes the
	// write outcome synchronously while ordering and Control priority stay
	// with the single writer goroutine. Frames enqueued through the
	// non-blocking fan-out entry (S1M-17) leave it nil: nobody observes
	// their write result, and the writer and queue close skip the signal.
	done chan error
	// channel/maxOffset are the writer-backfill fields (S1M-17, B1 §7.2):
	// once the transport write returns nil, the writer merges maxOffset into
	// the hub's per-subscription checkpoint for channel via
	// Hub.MergeMaxWrittenOffset. The zero offset means "no backfill": the
	// blocking path (PublishAck, RPC reply, recover replay) and transient
	// frames never set it, so a replay frame can never advance the
	// checkpoint across an unproven gap (B1 §7.3).
	channel   string
	maxOffset uint64
}

// sendQueue is the session's single outbound queue with two lanes: Control
// (depth 32) and Data (depth 256). The next-frame selection always prefers
// Control (§7).
type sendQueue struct {
	mu      sync.Mutex
	notFull *sync.Cond
	closed  bool
	control []*queuedFrame
	data    []*queuedFrame
}

func newSendQueue() *sendQueue {
	q := &sendQueue{}
	q.notFull = sync.NewCond(&q.mu)
	return q
}

// tryEnqueue is the non-blocking variant used by Send: a full lane fails
// fast with ErrSendQueueFull instead of blocking the caller.
func (q *sendQueue) tryEnqueue(frame *queuedFrame) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return ErrSessionNotAttached
	}
	if frame.control {
		if len(q.control) >= sendQueueControlDepth {
			return ErrSendQueueFull
		}
		q.control = append(q.control, frame)
	} else {
		if len(q.data) >= sendQueueDataDepth {
			return ErrSendQueueFull
		}
		q.data = append(q.data, frame)
	}
	q.notFull.Broadcast()
	return nil
}

// dequeue blocks until a frame is available; ok is false when the queue was
// closed (Detach/Fence/Close), which also fails every pending frame.
func (q *sendQueue) dequeue() (frame *queuedFrame, ok bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for !q.closed && len(q.control) == 0 && len(q.data) == 0 {
		q.notFull.Wait()
	}
	if q.closed {
		return nil, false
	}
	if len(q.control) > 0 {
		frame = q.control[0]
		q.control[0] = nil
		q.control = q.control[1:]
		return frame, true
	}
	frame = q.data[0]
	q.data[0] = nil
	q.data = q.data[1:]
	return frame, true
}

// close wakes the writer and fails every pending frame with
// ErrSessionNotAttached. It is called by Detach/Fence/Close; the queue is
// discarded (replaced by a fresh one on the next Attach).
func (q *sendQueue) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.closed = true
	frames := append(q.control, q.data...)
	q.control = nil
	q.data = nil
	for _, frame := range frames {
		if frame.done != nil {
			frame.done <- ErrSessionNotAttached
		}
	}
	q.notFull.Broadcast()
}

// Attach binds a new attachment to the session and makes it live: the
// attachment is swapped, the state moves to Attached, a fresh queue is
// created and the single writer goroutine starts draining it. Allowed from
// Authenticating (initial connect) and Detached (local resume). The
// attachment is probed first so a transport that is already closed fails the
// attach synchronously (§6: a failed Attach after Detach falls through to
// Close, never to "Directory held with no attachment").
func (s *Session) Attach(att *Attachment) error {
	if att == nil || att.Transport == nil {
		return fmt.Errorf("attach: nil attachment")
	}
	// The probe is Healthy, not a zero-frame WriteMany: every transport's
	// WriteMany iterates its frames, so an empty call could never detect a
	// closed transport.
	if err := att.Transport.Healthy(); err != nil {
		return fmt.Errorf("attach: transport unavailable: %w", err)
	}

	s.mu.Lock()
	if s.state == SessionClosed {
		s.mu.Unlock()
		return fmt.Errorf("attach: session closed")
	}
	if s.state == SessionAttached {
		s.mu.Unlock()
		return fmt.Errorf("attach: session already attached")
	}
	wasDetached := s.state == SessionDetached
	s.state = SessionAttached
	s.attachment = att
	s.protocol = att.Protocol
	// From Authenticating the pending pre-attach queue carries over (frames
	// enqueued before the writer existed — e.g. §9.8 ordering); from Detached
	// the queue was dropped and a fresh one starts.
	queue := s.out
	if wasDetached {
		queue = newSendQueue()
		s.out = queue
		// The resume landed inside the window: the detached-expiry timer has
		// no business left to do.
		s.stopDetachTimerLocked()
	}
	if wasDetached || s.opCtx == nil {
		s.resetOperationContextLocked(s.ctx)
	}
	s.stopHeartbeatLocked()
	s.mu.Unlock()

	s.startHeartbeat(s.contextSnapshot())
	go s.writerLoop(att, queue)
	return nil
}

// contextSnapshot returns the session's current lifetime context. The ctx
// field is replaced during a local takeover, so goroutines that outlive one
// attachment (heartbeat, survey worker, cluster refresh) must snapshot it
// under the lock — reading the field directly races the takeover write.
func (s *Session) contextSnapshot() context.Context {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ctx
}

// Detach tears off the current attachment: the transport is closed, the
// writer is stopped and the queue is dropped. The session stays in the Hub
// (state Detached) for the local takeover window. Detach on a non-Attached
// session is a no-op (§8).
//
// S1M-10: the detached window is no longer unbounded — Detach arms the
// resume_window expiry (cluster.resume_window, design §3.2 detached 保留期).
// When the timer fires on a session still in Detached, it is deregistered
// (release + hub removal); a reattach inside the window cancels the timer.
func (s *Session) Detach(reason Disconnect) {
	s.mu.Lock()
	if s.state != SessionAttached {
		s.mu.Unlock()
		return
	}
	s.state = SessionDetached
	s.stopHeartbeatLocked()
	s.stopWriterLocked()
	s.cancelOperationsLocked(ErrSessionOperationFenced)
	att := s.attachment
	s.attachment = nil
	s.mu.Unlock()

	if att != nil && att.Transport != nil {
		_ = att.Transport.Close(reason)
	}
	// S1M-13 写入面一: persist the session's Max Written offsets once at the
	// detach boundary (design §3.2 快照与偏移 — detach 时写一次), so a later
	// cross-node resume has an H value for the max(S,H,C) checkpoint even
	// when no snapshot rewrite happens. Best-effort: a failure only warns,
	// because H is the safest input to lose — the checkpoint degrades, never
	// breaks. Runs after the state flip and outside the session lock, so a
	// bounded Redis write never blocks a read loop holding mu.
	s.flushOffsetsOnDetach()
	s.armDetachExpiry()
}

// sessionDetachFlushTimeout bounds the detach-time offsets HASH write: the
// same step budget the cluster-side saga steps use. A slow directory must
// not stretch the detach (and with it the read loop's teardown) beyond this.
const sessionDetachFlushTimeout = 2 * time.Second

// flushOffsetsOnDetach drives the one-time offsets HASH write of a detach
// (S1M-13). The runtime is optional (tests build bare sessions); failures
// are warned and swallowed by contract.
func (s *Session) flushOffsetsOnDetach() {
	if s.rt == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), sessionDetachFlushTimeout)
	defer cancel()
	if err := s.rt.FlushSessionOffsets(ctx, s); err != nil {
		log.WarnContext(ctx, "failed to persist session offsets at detach",
			err, "session", s.SessionID())
	}
}

// armDetachExpiry arms the resume_window timer after a successful Detach.
// A window of 0 (or a nil runtime) disables the timer entirely: the detached
// handover keeps today's semantics — the same-goroutine takeoverBy either
// reattaches immediately or falls into an explicit Close, so nothing lingers.
func (s *Session) armDetachExpiry() {
	if s.rt == nil {
		return
	}
	window := s.rt.ResumeWindow()
	if window <= 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != SessionDetached {
		return
	}
	s.stopDetachTimerLocked()
	s.detachTimer = time.AfterFunc(window, s.detachExpired)
}

// stopDetachTimerLocked disarms the resume_window expiry. Callers hold mu.
func (s *Session) stopDetachTimerLocked() {
	if s.detachTimer != nil {
		s.detachTimer.Stop()
		s.detachTimer = nil
	}
}

// detachExpired is the resume_window expiry callback (S1M-10): deregister a
// session still left in Detached — presence leave, subscription removal, hub
// removal and the owner-exact release, i.e. the full close path (design §3.2
// 注销 lists "detached 超过 resume_window" among the Close triggers). The
// closeTerminal claim is atomic under mu: a local resume that reattaches
// between the timer firing and the claim wins and the session survives.
func (s *Session) detachExpired() {
	_ = s.closeTerminal(DisconnectIdleTimeout, true)
}

// Fence closes a session that another owner took over (KD-K5): local
// subscriptions and the hub entry are removed, the attachment is closed —
// but the Directory is not unbound and presence is not left, because the
// session now belongs to the new owner. Idempotent on a Closed session.
//
// Fence retains the legacy cleanup-rollback behavior for callers that need
// to keep an evicted local session alive after a partial failure. Production
// ownership-transfer paths must use FenceForTakeover so a failed cleanup can
// never reopen a session after its lease has moved.
func (s *Session) Fence(reason Disconnect) error {
	return s.fence(reason, true)
}

// FenceForTakeover is the fail-closed ownership-transfer fence. It closes the
// session, cancels all operations, interrupts the transport before local
// subscription cleanup, and never restores the session if cleanup fails.
// Idempotent on a Closed session.
func (s *Session) FenceForTakeover(reason Disconnect) error {
	return s.fence(reason, false)
}

func (s *Session) fence(reason Disconnect, allowRollback bool) error {
	c := s.canonical()
	if c != s {
		return c.fence(reason, allowRollback)
	}
	s.mu.Lock()
	if s.state == SessionClosed {
		s.mu.Unlock()
		return nil
	}
	s.state = SessionClosed
	s.stopHeartbeatLocked()
	s.stopDetachTimerLocked()
	s.stopWriterLocked()
	s.cancelOperationsLocked(fmt.Errorf("%w: %w", ErrSessionFenced, ErrSessionOperationFenced))
	channels := make([]string, 0, len(s.subscribedChannels))
	for ch := range s.subscribedChannels {
		channels = append(channels, ch)
	}
	sessionID := s.session
	att := s.attachment
	s.attachment = nil
	s.mu.Unlock()

	// Remove every channel even when individual removals fail, so no channel
	// is left behind; track which channels were actually removed from the hub
	// for rollback and shared projection adjustment.
	var fenceErrs []error
	if !allowRollback && att != nil && att.Transport != nil {
		if err := att.Transport.Close(reason); err != nil {
			fenceErrs = append(fenceErrs, fmt.Errorf("close transport: %w", err))
		}
	}
	removed := make([]string, 0, len(channels))
	ephemeralByChannel := make(map[string]bool, len(channels))
	for _, ch := range channels {
		if stored, ok := s.rt.Hub().LookupSubscriber(ch, s); ok {
			ephemeralByChannel[ch] = stored.Ephemeral
		}
		wasRemoved, err := s.rt.RemoveLocalSubscriptionOnly(ch, s, true)
		if err != nil {
			fenceErrs = append(fenceErrs, fmt.Errorf("remove channel %s: %w", ch, err))
		}
		if !wasRemoved {
			continue
		}
		removed = append(removed, ch)
		s.rt.AdjustClusterChannelSubscriptionsTimeout(ch, -1)
	}

	if len(fenceErrs) > 0 && allowRollback {
		// Roll back every removed channel (and the projection deltas) so the
		// session is not left half-fenced, then restore the attachment and
		// restart the writer: the fence failed, the session is still alive
		// and must keep serving. Report the aggregated error.
		rollbackCtx, cancel := context.WithTimeout(context.Background(), clusterEvictRollbackTimeout)
		for _, ch := range removed {
			if err := s.rt.RestoreLocalSubscription(rollbackCtx, ch, NewSubscriber(s, ephemeralByChannel[ch])); err != nil {
				fenceErrs = append(fenceErrs, fmt.Errorf("rollback channel %s: %w", ch, err))
			}
			s.rt.AdjustClusterChannelSubscriptionsTimeout(ch, 1)
		}
		cancel()

		var restoredQueue *sendQueue
		s.mu.Lock()
		if s.state == SessionClosed && att != nil {
			s.state = SessionAttached
			s.attachment = att
			restoredQueue = newSendQueue()
			s.out = restoredQueue
			s.resetOperationContextLocked(s.ctx)
			s.stopHeartbeatLocked()
		}
		s.mu.Unlock()
		if restoredQueue != nil {
			s.startHeartbeat(s.contextSnapshot())
			go s.writerLoop(att, restoredQueue)
		}
		return errors.Join(fenceErrs...)
	}

	if sessionID != "" {
		// Only evict the session when the registered session is still this
		// one: a newer connection may have taken over the session ID between
		// LookupSession and this removal, and RemoveSessionIfMatches
		// protects it from being evicted by a stale takeover.
		s.rt.Hub().RemoveSessionIfMatches(sessionID, s)
	}
	if allowRollback && att != nil && att.Transport != nil {
		if err := att.Transport.Close(reason); err != nil {
			fenceErrs = append(fenceErrs, err)
		}
	}
	return errors.Join(fenceErrs...)
}

// Close really terminates the session: presence leave, subscription removal,
// hub entry removal (when this session still owns it), Directory unbind, and
// the attachment close (§8). Idempotent on a Closed session.
func (s *Session) Close(reason Disconnect) error {
	c := s.canonical()
	if c != s {
		return c.Close(reason)
	}
	return c.closeTerminal(reason, false)
}

// closeTerminal claims the terminal Closed transition and runs the full
// close body. requireDetached restricts the claim to a Detached session —
// the resume_window expiry (S1M-10) uses it so a local resume that reattaches
// between the timer firing and the claim wins the race and survives.
func (s *Session) closeTerminal(reason Disconnect, requireDetached bool) error {
	s.mu.Lock()
	if s.state == SessionClosed || (requireDetached && s.state != SessionDetached) {
		s.mu.Unlock()
		return nil
	}
	s.state = SessionClosed
	s.stopHeartbeatLocked()
	s.stopDetachTimerLocked()
	s.stopWriterLocked()
	s.cancelOperationsLocked(errSessionClosed)
	// S1M-03: the closed session can never emit occupancy again, so its
	// per-channel generation table is dropped with the rest of the
	// connection-scoped state (wildcard-covered entries have no other
	// cleanup trigger).
	s.occupancyGen = nil
	channels := make([]string, 0, len(s.subscribedChannels))
	for ch := range s.subscribedChannels {
		channels = append(channels, ch)
	}
	sessionID := s.session
	userID := s.user
	namespace := s.namespace
	clientID := s.client
	clientType := s.clientType
	metricsCharged := s.metricsCharged
	att := s.attachment
	s.attachment = nil
	s.mu.Unlock()

	// Remove presence for all subscribed channels first, while the
	// subscriptions are still registered in the hub: ephemeral subscriptions
	// are identified this way and skipped (they never register presence or
	// publish join/leave events). Cleanup runs with bounded concurrency.
	if len(channels) > 0 {
		const maxConcurrentPresence = 16
		presCtx := context.Background()
		work := make(chan string)
		var wg sync.WaitGroup
		for i := 0; i < maxConcurrentPresence; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for ch := range work {
					ephemeral := false
					if stored, ok := s.rt.Hub().LookupSubscriber(ch, s); ok {
						ephemeral = stored.Ephemeral
					}
					s.rt.PresenceLeave(presCtx, ch, sessionID, userID, ephemeral)
				}
			}()
		}
		for _, ch := range channels {
			work <- ch
		}
		close(work)
		wg.Wait()
	}

	// Remove local subscriptions before clearing hub state.
	if len(channels) > 0 {
		const maxConcurrentRemovals = 16
		work := make(chan string)
		var wg sync.WaitGroup
		for i := 0; i < maxConcurrentRemovals; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for ch := range work {
					if err := s.rt.RemoveSubscription(ch, s); err != nil {
						log.WarnContext(context.Background(), "failed to remove subscription during close", "channel", ch, "session", sessionID, "error", err)
					}
				}
			}()
		}
		for _, ch := range channels {
			work <- ch
		}
		close(work)
		wg.Wait()
	}

	// Only remove the hub entry (and the matching cluster state) when this
	// session still owns it: a failed resume or a takeover must not evict
	// the session currently being served. The release carries this session's
	// identity so the one-round-trip release script (S1M-10 §5) SREMs the
	// right user-index member next to the owner-set member.
	if sessionID != "" {
		if s.rt.Hub().RemoveSessionIfMatches(sessionID, s) {
			if err := s.rt.ReleaseClusterSessionState(context.Background(), sessionID, namespace, userID); err != nil {
				log.WarnContext(context.Background(), "failed to release cluster session state", "session", sessionID, "error", err)
			}
		}
	}

	if s.rt.Metrics() != nil && metricsCharged {
		s.rt.Metrics().ConnectionsTotal.WithLabelValues(s.TransportLabel()).Dec()
	}

	// Notify proxy about disconnection. The hook routes under its own
	// $on_disconnected method (PRR-06) and carries the explicit identity plus
	// the Disconnect that closed the session. This fires unconditionally —
	// also for connections that never completed authentication, whose
	// identity legitimately has empty user and client fields. The triggering
	// asymmetries (OnConnected only with a token, no hook on connect-time
	// initial subscriptions / cross-node restore / SubRefresh revocation) are
	// documented behavior, not an oversight.
	p := s.rt.FindProxy("", SystemMethodOnDisconnected)
	if p != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		disconnectedReq := &proxy.OnDisconnectedProxyRequest{
			Identity: proxy.SessionIdentity{
				SessionID:  sessionID,
				UserID:     userID,
				ClientID:   clientID,
				ClientType: clientType,
				Namespace:  namespace,
			},
			Code:   reason.Code,
			Reason: reason.Reason,
		}
		_, _ = p.OnDisconnected(ctx, disconnectedReq) // Ignore error for notification
	}
	if att != nil && att.Transport != nil {
		return att.Transport.Close(reason)
	}
	return nil
}

// stopWriterLocked closes the send queue, which wakes the writer goroutine
// and fails every pending frame. Callers must hold s.mu.
func (s *Session) stopWriterLocked() {
	if s.out != nil {
		s.out.close()
	}
}

// stopHeartbeatLocked cancels the heartbeat loop and disarms any pending
// ping deadline. Callers must hold s.mu.
//
// Disarming here closes the P1-3 window: Detach/Attach (local resume
// takeover) previously cancelled the loop but left the armed deadline of
// the OLD heartbeat standing — after the takeover re-Attached the session,
// that stale timer fired while the guard (`pingDeadline == deadline`, state
// != Closed) still matched, and the fresh connection was killed with 3511
// before its first inbound frame or new ping could disarm it. Every caller
// of stopHeartbeatLocked (Attach, Detach, Fence, Close, takeover) wants a
// fully quiescent heartbeat state, so the disarm belongs here rather than
// at each call site.
func (s *Session) stopHeartbeatLocked() {
	if s.heartbeatCancel != nil {
		s.heartbeatCancel()
		s.heartbeatCancel = nil
	}
	if s.pingDeadline != nil {
		s.pingDeadline.Stop()
		s.pingDeadline = nil
	}
}

// startHeartbeat starts the heartbeat loop bound to ctx (restarting it after
// a resume: Detach cancelled the previous loop).
func (s *Session) startHeartbeat(ctx context.Context) {
	if s.rt == nil || s.rt.Heartbeat() == nil {
		return
	}
	s.rt.Heartbeat().Start(ctx, s)
}

// writerLoop is the session's single writer goroutine: it drains the send
// queue onto att's transport, Control frames first, until the queue is
// closed (Detach/Fence/Close) or a write fails. Write failures are mapped to
// the §7 table (io.EOF / peer close → 3000, timeouts and slow consumers →
// 3512, fenced → 3502 via Fence) and close the session — unless the
// attachment was already detached/closed in the meantime.
func (s *Session) writerLoop(att *Attachment, queue *sendQueue) {
	for {
		frame, ok := queue.dequeue()
		if !ok {
			return
		}
		err := s.writeFrame(att, frame)
		if err == nil && frame.maxOffset > 0 && s.rt != nil {
			// Writer backfill (S1M-17, B1 §7.2): the transport write returned
			// success, so the frame's channel maximum is now a confirmed
			// transport write — merge it into the hub checkpoint here, on the
			// writer goroutine, instead of a post-broadcast pass on the
			// fan-out caller. A frame whose write failed, or that the queue
			// dropped on Detach/Fence/Close, never reaches this line: those
			// frames do not backfill, matching the pre-S1M-17 contract.
			s.rt.Hub().MergeMaxWrittenOffset(frame.channel, s, frame.maxOffset)
		}
		if frame.done != nil {
			frame.done <- err
		}
		if err != nil {
			s.handleWriteError(att, err)
			return
		}
	}
}

// writeFrame writes one frame to the attachment transport.
func (s *Session) writeFrame(att *Attachment, frame *queuedFrame) error {
	if att == nil || att.Transport == nil {
		return ErrSessionNotAttached
	}
	return att.Transport.Write(frame.bytes)
}

// handleWriteError maps a transport write error to the §7 table and closes
// the session, unless the attachment was superseded (Detach/Close ran while
// the write was in flight — the session must not tear itself down then).
func (s *Session) handleWriteError(att *Attachment, err error) {
	s.mu.RLock()
	current := s.attachment
	s.mu.RUnlock()
	if current != att {
		return
	}
	switch {
	case errors.Is(err, ErrSessionFenced):
		// The Directory no longer recognizes this fencing (A1): the session
		// was taken over. Fence — no Leave, no Unbind.
		_ = s.FenceForTakeover(DisconnectStale)
	case isPeerClosedError(err):
		_ = s.Close(DisconnectConnectionClosed)
	default:
		_ = s.Close(DisconnectSlowConsumer)
	}
}

// isPeerClosedError reports whether a write error means the peer went away
// — mapped to Disconnect 3000, never 3512 (§7). Transport-specific shapes
// (WebSocket close 1000/1001, gRPC Canceled/Unavailable) are wrapped into
// ErrPeerGone by the adapters that produce them, at the seam (transport.go);
// stdlib io.EOF / net.ErrClosed are classified here.
func isPeerClosedError(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || errors.Is(err, ErrPeerGone)
}

// isConnectedEnvelope was the pre-B3 recovery batch carrier exemption
// (the Connected envelope carried up to 1000 recovered publications in one
// frame). B3 streams recovery, so the exemption — and this predicate — are
// gone: every outbound frame honors MaxMessageSize.

// outboundFrameClass reports whether the outbound envelope is a Control
// frame. Classification is by envelope, never by payload shape (§7).
// RecoverComplete is Control: the per-frame replay publications have already
// landed on the wire one by one, so a Control Complete cannot reorder ahead
// of them (§4.3).
func outboundFrameClass(msg proto.Message) bool {
	out, ok := msg.(*clientpb.OutboundMessage)
	if !ok {
		return false
	}
	switch out.Envelope.(type) {
	case *clientpb.OutboundMessage_Ping,
		*clientpb.OutboundMessage_Pong,
		*clientpb.OutboundMessage_PublishAck,
		*clientpb.OutboundMessage_SubscribeAck,
		*clientpb.OutboundMessage_UnsubscribeAck,
		*clientpb.OutboundMessage_Connected,
		*clientpb.OutboundMessage_RecoverComplete,
		*clientpb.OutboundMessage_GapNotice,
		*clientpb.OutboundMessage_Error,
		*clientpb.OutboundMessage_SubRefreshAck:
		return true
	default:
		return false
	}
}

// enqueue marshals msg and appends it to the send queue, then waits for the
// writer to deliver it to the transport. The caller observes write failures
// synchronously (the frame's done channel), while ordering and Control
// priority stay with the single writer goroutine.
//
// While the session is still Authenticating (no writer exists yet — e.g. an
// auth-rejection envelope sent before Connect completes) the frame is written
// directly to the attachment synchronously, exactly like the pre-queue write
// path. On a Detached/Closed session with no attachment the send fails fast.
func (s *Session) enqueue(ctx context.Context, msg proto.Message) error {
	if log.FromContext(ctx).Enabled(ctx, slog.LevelDebug) {
		log.DebugContext(ctx, "sending message", "message", jsonLog(msg))
	}
	buf := getBuffer()
	defer putBuffer(buf)
	for {
		s.mu.RLock()
		marshaler := s.attachmentMarshalerLocked()
		s.mu.RUnlock()
		frameBytes, err := marshaler.MarshalAppend((*buf)[:0], msg)
		if err != nil {
			return err
		}
		*buf = frameBytes
		// The queued frame is written asynchronously by the writer goroutine, so
		// the bytes must outlive the pooled buffer: copy before enqueueing.
		err = s.enqueueBytes(ctx, append([]byte(nil), (*buf)...), outboundFrameClass(msg), marshaler)
		if !errors.Is(err, errMarshalerChanged) {
			return err
		}
		// A resume/reattach swapped the attachment to a different encoding
		// between marshaling and enqueueing: re-marshal with the current
		// marshaler and retry.
	}
}

// enqueueBytes queues an already-marshaled frame and waits for its write
// result, following the same paths as enqueue. It backs the broadcast fan-out,
// which serializes a shared publication once per wire encoding and hands the
// same bytes to every subscriber with that encoding — the caller must not
// mutate frameBytes until all enqueueBytes calls sharing it have returned.
//
// marshaler must be the marshaler frameBytes were produced with; it is checked
// against the session's current attachment under the same lock that reads the
// attachment/queue/state, so a mid-flight encoding change fails with
// errMarshalerChanged instead of delivering bytes in the wrong encoding.
func (s *Session) enqueueBytes(ctx context.Context, frameBytes []byte, control bool, marshaler Marshaler) error {
	// The outbound frame cap applies per queue frame. B3 streams recovery as
	// single-message replay frames, so there is no Connected batch exemption
	// anymore: every frame, Connected included, honors MaxMessageSize (§4.3).
	if max := s.rt.MaxMessageSize(); max > 0 && len(frameBytes) > max {
		return ErrOutboundTooLarge
	}
	s.mu.RLock()
	if s.attachmentMarshalerLocked() != marshaler {
		s.mu.RUnlock()
		return errMarshalerChanged
	}
	att := s.attachment
	out := s.out
	state := s.state
	s.mu.RUnlock()
	frame := &queuedFrame{
		bytes:   frameBytes,
		control: control,
		done:    make(chan error, 1),
	}
	if state == SessionAttached {
		if err := out.tryEnqueue(frame); err != nil {
			if errors.Is(err, ErrSendQueueFull) {
				// Data or Control lane full: the peer is not draining fast
				// enough (§7: Data full → 3512 SlowConsumer; Control full →
				// the peer is considered dead, 3512 as well).
				_ = s.Close(DisconnectSlowConsumer)
			}
			return err
		}
		if hook := broadcastEnqueueHookForTest.Load(); hook != nil {
			(*hook)()
		}
		select {
		case err := <-frame.done:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if att == nil || att.Transport == nil {
		return ErrSessionNotAttached
	}
	return att.Transport.Write(frame.bytes)
}

// tryEnqueueBytes is the non-blocking core of the outbound send path
// (S1M-17): it validates an already-marshaled frame against the session's
// current attachment and appends it to the send queue, returning as soon as
// the queue accepted the frame — the write result is never observed by the
// caller, because there is none to wait on. The writer goroutine backfills
// the frame's checkpoint fields (queuedFrame.channel/maxOffset) after a
// successful transport write instead.
//
// The checks match enqueueBytes: the outbound frame cap (ErrOutboundTooLarge)
// and the marshaler-consistency check under the same lock that reads the
// attachment (errMarshalerChanged — the caller re-marshals with the current
// encoding and retries, never delivering bytes in the wrong wire format). A
// full lane keeps the existing queue-full policy (ErrSendQueueFull → Close
// with DisconnectSlowConsumer); a Detached/Closed session fails fast with
// ErrSessionNotAttached (its queue is closed). An Authenticating session
// accepts the frame into the pending pre-attach queue, which Attach carries
// over — the fan-out never targets such a session (subscriptions require a
// completed Connect, which implies Attached), so unlike enqueueBytes there
// is no pre-attach direct write here: the non-blocking entry never writes.
func (s *Session) tryEnqueueBytes(frameBytes []byte, control bool, marshaler Marshaler, backfillCh string, backfillOffset uint64) error {
	// The outbound frame cap applies per queue frame, exactly like the
	// blocking path: every frame honors MaxMessageSize (§4.3).
	if max := s.rt.MaxMessageSize(); max > 0 && len(frameBytes) > max {
		return ErrOutboundTooLarge
	}
	s.mu.RLock()
	if s.attachmentMarshalerLocked() != marshaler {
		s.mu.RUnlock()
		return errMarshalerChanged
	}
	out := s.out
	s.mu.RUnlock()
	frame := &queuedFrame{
		bytes:     frameBytes,
		control:   control,
		channel:   backfillCh,
		maxOffset: backfillOffset,
	}
	if err := out.tryEnqueue(frame); err != nil {
		if errors.Is(err, ErrSendQueueFull) {
			// Data or Control lane full: the peer is not draining fast
			// enough (§7: Data full → 3512 SlowConsumer; Control full →
			// the peer is considered dead, 3512 as well).
			_ = s.Close(DisconnectSlowConsumer)
		}
		return err
	}
	if hook := broadcastEnqueueHookForTest.Load(); hook != nil {
		(*hook)()
	}
	return nil
}

// SendAsync is the non-blocking counterpart of Send (S1M-17, design §3.4):
// it marshals msg with the session's current attachment encoding and
// enqueues the frame without waiting for the write result. It backs the
// presence and GapNotice fan-outs — transient signal frames that carry no
// checkpoint backfill (a zero queuedFrame.maxOffset). The wire-encoding
// guard matches enqueue: a mid-flight attachment change (resume/reattach)
// retries with the fresh marshaler instead of delivering bytes in the wrong
// encoding. The error surface matches Send's failure modes
// (ErrOutboundTooLarge, ErrSendQueueFull — which closes the session with
// 3512 —, ErrSessionNotAttached); callers log them and count delivery
// failures, exactly like the former blocking Send callers.
func (c *Session) SendAsync(ctx context.Context, msg *clientpb.OutboundMessage) error {
	s := c.canonical()
	if log.FromContext(ctx).Enabled(ctx, slog.LevelDebug) {
		log.DebugContext(ctx, "sending message", "message", jsonLog(msg))
	}
	for {
		s.mu.RLock()
		marshaler := s.attachmentMarshalerLocked()
		s.mu.RUnlock()
		buf := getBuffer()
		b, err := marshaler.MarshalAppend((*buf)[:0], msg)
		if err != nil {
			putBuffer(buf)
			return err
		}
		// The queued frame is written asynchronously by the writer goroutine,
		// so the bytes must outlive the pooled buffer: copy before enqueueing.
		frameBytes := append([]byte(nil), b...)
		putBuffer(buf)
		err = s.tryEnqueueBytes(frameBytes, outboundFrameClass(msg), marshaler, "", 0)
		if !errors.Is(err, errMarshalerChanged) {
			return err
		}
		// A resume/reattach swapped the attachment to a different encoding
		// between marshaling and enqueueing: re-marshal with the current
		// marshaler and retry.
	}
}

// attachmentMarshalerLocked returns the marshaler of the current attachment
// (the initial one is created by NewClient, so it is never nil while the
// session can send). Callers must hold s.mu (read is enough).
func (s *Session) attachmentMarshalerLocked() Marshaler {
	if s.attachment != nil && s.attachment.Marshaler != nil {
		return s.attachment.Marshaler
	}
	return ProtoJSONMarshaler
}

// TransportLabel returns the transport label value ("ws", "grpc", "quic", or
// "kcp") for the connections metric. Anything unknown defaults to "ws".
func (s *Session) TransportLabel() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return MetricsTransportLabel(s.protocol)
}

// AdvanceOccupancyGen applies the occupancy generation gen of an event about
// this session on ch (S1M-03). The stale check (gen <= last applied) and the
// advance are one atomic step under the session lock, so concurrent
// deliveries can neither double-apply a generation nor lose an update. It
// returns false when the caller must drop the event as late or duplicated.
// Cleanup rides the lifecycle: UntrackChannel deletes the channel entry,
// Close drops the table.
func (s *Session) AdvanceOccupancyGen(ch string, gen uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.occupancyGen == nil {
		s.occupancyGen = make(map[string]uint64)
	}
	if last, ok := s.occupancyGen[ch]; ok && gen <= last {
		return false
	}
	s.occupancyGen[ch] = gen
	return true
}
