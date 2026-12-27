// Package session is the Session Plane (KD-K26 phase three (b), PR-KA-D14):
// Session/Hub/Transport/Heartbeat plus the Runtime seam that inverts
// Session's former *Node field. Callers import this package directly
// (D15 deleted the root aliases).
package session

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/deeplooplabs/messageloop/internal/authz"
	"github.com/deeplooplabs/messageloop/internal/channel"
	"github.com/deeplooplabs/messageloop/internal/cluster"
	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/metrics"
	"github.com/deeplooplabs/messageloop/internal/occupancy"
	"github.com/deeplooplabs/messageloop/internal/proxy"
	"github.com/deeplooplabs/messageloop/internal/stream"
	"github.com/deeplooplabs/messageloop/internal/survey"
	"github.com/deeplooplabs/messageloop/internal/wire"
	"github.com/deeplooplabs/messageloop/protocol"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// Local type aliases so the git-mv'd files keep using short names (body
// stays byte-identical except package/import, s.node→s.rt, and §3.5).
// These alias internal/* and shared — they are not root-package aliases.
type (
	Disconnect                  = protocol.Disconnect
	ChannelPolicy               = channel.ChannelPolicy
	Action                      = authz.Action
	Principal                   = authz.Principal
	Authorizer                  = authz.Authorizer
	Decision                    = authz.Decision
	PresenceInfo                = occupancy.PresenceInfo
	PresenceStore               = occupancy.PresenceStore
	Publication                 = stream.Publication
	ClusterSessionSnapshot      = cluster.ClusterSessionSnapshot
	ClusterSubscriptionSnapshot = cluster.ClusterSubscriptionSnapshot
	Metrics                     = metrics.Metrics
	Marshaler                   = shared.Marshaler
	JSONMarshaler               = shared.JSONMarshaler
	ProtobufMarshaler           = shared.ProtobufMarshaler
	SurveyResult                = survey.SurveyResult
)

var (
	DisconnectConnectionClosed      = protocol.DisconnectConnectionClosed
	DisconnectInvalidToken          = protocol.DisconnectInvalidToken
	DisconnectBadRequest            = protocol.DisconnectBadRequest
	DisconnectStale                 = protocol.DisconnectStale
	DisconnectForceNoReconnect      = protocol.DisconnectForceNoReconnect
	DisconnectConnectionLimit       = protocol.DisconnectConnectionLimit
	DisconnectChannelLimit          = protocol.DisconnectChannelLimit
	DisconnectInappropriateProtocol = protocol.DisconnectInappropriateProtocol
	DisconnectPermissionDenied      = protocol.DisconnectPermissionDenied
	DisconnectNotAvailable          = protocol.DisconnectNotAvailable
	DisconnectTooManyErrors         = protocol.DisconnectTooManyErrors
	DisconnectIdleTimeout           = protocol.DisconnectIdleTimeout
	DisconnectSlowConsumer          = protocol.DisconnectSlowConsumer
	DisconnectInternal              = protocol.DisconnectInternal
	DisconnectUnsupportedVersion    = protocol.DisconnectUnsupportedVersion
	DisconnectServerBusy            = protocol.DisconnectServerBusy

	DefaultChannelPolicy     = channel.DefaultChannelPolicy
	ErrPatternNotRoutable    = channel.ErrPatternNotRoutable
	ErrHistoryDisabled       = channel.ErrHistoryDisabled
	PublicationFromPayloadV2 = stream.PublicationFromPayloadV2
	CompileInterest          = channel.CompileInterest
	ErrSessionFenced         = cluster.ErrSessionFenced
	MetricsTransportLabel    = metrics.MetricsTransportLabel
	ProtoJSONMarshaler       = shared.ProtoJSONMarshaler
	NewMemoryPresenceStore   = occupancy.NewMemoryPresenceStore
)

const (
	ActionSubscribePattern = authz.ActionSubscribePattern
	ActionPublish          = authz.ActionPublish
	ActionRecover          = authz.ActionRecover
	ActionPresence         = authz.ActionPresence
	ActionSurvey           = authz.ActionSurvey

	PayloadKindBinary = stream.PayloadKindBinary
	PayloadKindText   = stream.PayloadKindText
	PayloadKindJSON   = stream.PayloadKindJSON
)

// clusterEvictRollbackTimeout bounds the re-subscription rollback after a
// partially failed session takeover eviction. Moved from cluster_resume.go
// with the Fence path (PR-KA-D14 §3.5); the root definition is deleted.
const clusterEvictRollbackTimeout = 5 * time.Second

// Runtime 是 Session 对节点编排层的依赖缝(KD-K26 阶段三(b),PR-KA-D14)。
// 访问器每次调用时读取,容忍 SetMetrics 等晚期注入;编排方法由根包
// nodeRuntime 适配器委托到 *Node(含未导出方法)。
type Runtime interface {
	// 装配访问器
	Hub() *Hub
	Metrics() *metrics.Metrics
	Presence() occupancy.PresenceStore
	Authorizer() *authz.Authorizer
	Limits() config.Limits
	RequireAuth() bool
	Heartbeat() *HeartbeatManager

	// connection and subscription orchestration
	AddClient(c *Session) error
	AddSubscription(ctx context.Context, ch string, sub Subscriber) error
	RemoveSubscription(ch string, c *Session) error

	// AdmitConnection runs the per-node admission gate (S1M-14, design
	// §3.3 准入控制): the connect token bucket, the pending-connection
	// ceiling and the total-connection ceiling — all evaluated before any
	// authentication or takeover traffic. admitted=false carries the
	// retry_after guidance for the Redirect{SERVER_BUSY} envelope the
	// caller must send before closing the transport with 3515. An admitted
	// connection receives a ticket whose pending slot is released when the
	// Connected frame is sent and whose total slot lives until the
	// connection's close func runs (the backstop release); the zero-value
	// ticket holds no slots.
	AdmitConnection() (ticket ConnectionTicket, retryAfter time.Duration, admitted bool)
	// ReleaseResumeSlot returns the node-level resume concurrency slot the
	// remote resume of this connection acquired (S1M-14, design §3.3
	// resume). Idempotent per grant: implementors tolerate extra releases.
	ReleaseResumeSlot()

	// 发布与频道策略
	Publish(ch string, pub *stream.Publication) (uint64, error)
	PublishTransient(ch string, pub *stream.Publication) error
	PublishForSession(ctx context.Context, sessionID string, leaseVersion uint64, ch string, pub *stream.Publication) (uint64, error)
	PublishTransientForSession(ctx context.Context, sessionID string, leaseVersion uint64, ch string, pub *stream.Publication) error
	ChannelPolicy(ch string) channel.ChannelPolicy
	MaxMessageSize() int

	// 身份
	UserPrincipal(userID string) authz.Principal
	// ServerNamespace is the static server.namespace fallback used when the
	// auth proxy response carries no namespace (see config.Server.Namespace).
	ServerNamespace() string

	// presence 编排
	ShouldTrackPresence(ch string, ephemeral bool) bool
	PresenceJoin(ctx context.Context, ch string, c *Session)
	PresenceLeave(ctx context.Context, ch, sessionID, userID string, ephemeral bool)
	PresenceSnapshot(ctx context.Context, ch string) *clientpb.PresenceSnapshot
	// PresenceUpdate replaces the session's own presence data on ch (PRR-09):
	// the store record is overwritten whole and the UPDATE occupancy event is
	// emitted with a fresh gen. An error means the data did not change.
	PresenceUpdate(ctx context.Context, ch string, c *Session, data map[string]string) error

	// survey 编排
	Survey(ctx context.Context, channel string, payload []byte, timeout time.Duration) ([]*survey.SurveyResult, error)
	AddSurveyResponse(ctx context.Context, sessionID, requestID string, payload []byte, err error)
	CountMatchingSubscribers(ctx context.Context, ch string) (int, error)
	BuildClientSurveyResult(requestID, channel string, results []*survey.SurveyResult) *clientpb.SurveyResult

	// proxy
	FindProxy(channel, method string) proxy.Proxy
	ProxyRPC(ctx context.Context, channel, method string, req *proxy.RPCProxyRequest) (*proxy.RPCProxyResponse, error)
	GetRPCTimeout() time.Duration

	// cluster 编排
	SyncClusterSessionState(ctx context.Context, c *Session) error
	// DeleteClusterSessionState keeps its pre-S1M-10 signature for callers
	// without the closing session's identity: the release then falls back to
	// the owner-set-as-user-set SREM (the design's anonymous-session rule).
	DeleteClusterSessionState(ctx context.Context, sessionID string) error
	// ReleaseClusterSessionState is the owner-bearing release (S1M-10 §5):
	// the closing session supplies (namespace, userID) so the one-round-trip
	// release script SREMs the right user-index member alongside the
	// owner-set member.
	ReleaseClusterSessionState(ctx context.Context, sessionID, namespace, userID string) error
	// ResumeWindow is the detached retention window (cluster.resume_window,
	// S1M-10): Detach arms an expiry timer from it and deregisters a session
	// left Detached for this long. 0 disables the timer.
	ResumeWindow() time.Duration
	// FlushSessionOffsets writes the session's Max Written offsets to the
	// cluster offsets HASH (S1M-13 写入面一, design §3.2 快照与偏移): Detach
	// calls it once when the session enters Detached, before the resume
	// window starts. Best-effort by contract — implementors log failures and
	// return them; Detach never propagates them (a missing offsets HASH is
	// safe for the max(S,H,C) resume checkpoint).
	FlushSessionOffsets(ctx context.Context, c *Session) error
	AdjustClusterChannelSubscriptionsTimeout(channel string, delta int64)
	ResumeRemoteSession(ctx context.Context, c *Session, sessionID, authUser string) (*cluster.ClusterSessionSnapshot, bool, error)
	RestoreSessionSubscriptions(ctx context.Context, c *Session, subs []cluster.ClusterSubscriptionSnapshot) []RestoreFailure
	RestoreLocalSubscription(ctx context.Context, ch string, sub Subscriber) error
	RemoveLocalSubscriptionOnly(ch string, s *Session, updateMetrics bool) (bool, error)

	// recovery 编排
	StreamEpoch() string
	SnapshotRecoverySubs(snapshot *cluster.ClusterSessionSnapshot, requestChannels, failedChannels []string) []*clientpb.Subscription
	RecoverState(c *Session, subs []*clientpb.Subscription, snapshot *cluster.ClusterSessionSnapshot) clientpb.RecoverState
	StreamRecoveries(ctx context.Context, c *Session, in *clientpb.InboundMessage, subs []*clientpb.Subscription, snapshot *cluster.ClusterSessionSnapshot, path string)
}

// RestoreFailure 是一频道订阅恢复失败的结果(映射根包未导出的
// clusterRestoreFailure,跨包接口不能暴露未导出类型)。
type RestoreFailure struct {
	Channel string
	Err     error
}

// ServerBusyError is the S1M-14 fast-fail reject (design §3.3 准入控制 /
// resume): a connect or resume the node refuses before doing (further)
// work. The runtime layer returns it from the admission gate, the resume
// concurrency slot and the takeover failure branches; the session layer
// renders it as the fixed Redirect{SERVER_BUSY, RetryAfter} → 3515 →
// transport-close sequence. Err carries the underlying cause (takeover
// unknown, directory error, ...) for logs and errors.Is chains — the
// takeover UNKNOWN semantics are unchanged except for the return shape.
type ServerBusyError struct {
	// RetryAfter is the reconnect guidance carried by the Redirect
	// envelope's retry_after_ms.
	RetryAfter time.Duration
	// Err is the underlying cause; nil for pure admission rejects.
	Err error
}

func (e *ServerBusyError) Error() string {
	if e == nil || (e.RetryAfter == 0 && e.Err == nil) {
		return "server busy"
	}
	if e.Err == nil {
		return fmt.Sprintf("server busy (retry after %s)", e.RetryAfter)
	}
	return fmt.Sprintf("server busy (retry after %s): %v", e.RetryAfter, e.Err)
}

// Unwrap exposes the underlying cause so errors.Is/As keep working across
// the fast-fail conversion (e.g. ErrSessionTakeoverUnknown chains survive).
func (e *ServerBusyError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// ConnectionTicket holds one admitted connection's admission slots
// (S1M-14): the pending slot (released once the Connected frame is sent)
// and the total slot (released when the connection's close func runs — the
// backstop that also covers a connect abandoned mid-handshake). The zero
// value holds no slots and both methods are no-ops, so runtimes without an
// admission gate and test-constructed sessions need no special casing.
type ConnectionTicket struct {
	// ReleasePending releases the pending slot; idempotent.
	ReleasePending func()
	// Release releases every slot the connection still holds; idempotent,
	// and implies ReleasePending.
	Release func()
}

// ReleaseAdmissionPending drops the connection's pending admission slot
// (S1M-14). Called once the Connected frame is on the wire.
func (t ConnectionTicket) ReleaseAdmissionPending() {
	if t.ReleasePending != nil {
		t.ReleasePending()
	}
}

// ReleaseAdmission drops every admission slot the connection still holds
// (S1M-14). Called from the connection's close func backstop.
func (t ConnectionTicket) ReleaseAdmission() {
	if t.Release != nil {
		t.Release()
	}
}

// IdentitySnapshot is a consistent read of the session identity fields
// (PR-KA-D14 §3.3). Taken under RLock.
type IdentitySnapshot struct {
	SessionID     string
	UserID        string
	Namespace     string
	ClientID      string
	Protocol      string
	Authenticated bool
	ConnectedAt   time.Time
	LastActivity  time.Time
	LeaseVersion  uint64
}

// ConnectedAt returns the session's connect timestamp.
func (s *Session) ConnectedAt() time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.connectedAt
}

// SnapshotIdentity returns a consistent copy of the identity fields.
func (s *Session) SnapshotIdentity() IdentitySnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return IdentitySnapshot{
		SessionID:     s.session,
		UserID:        s.user,
		Namespace:     s.namespace,
		ClientID:      s.client,
		Protocol:      s.protocol,
		Authenticated: s.authenticated,
		ConnectedAt:   s.connectedAt,
		LastActivity:  s.lastActivity,
		LeaseVersion:  s.clusterLeaseVersion,
	}
}

// SubscribedChannels returns a copy of the session's subscribed channel set.
func (s *Session) SubscribedChannels() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	channels := make([]string, 0, len(s.subscribedChannels))
	for ch := range s.subscribedChannels {
		channels = append(channels, ch)
	}
	return channels
}

// TrackChannel records ch on the session. Returns true (and does not write)
// when the session is already closed — the subscribe saga must abort so
// Close's snapshot cannot miss the channel.
func (s *Session) TrackChannel(ch string) (closed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == SessionClosed {
		return true
	}
	s.subscribedChannels[ch] = struct{}{}
	return false
}

// ForceTrackChannel records ch unconditionally (rollback / restore hydrate).
func (s *Session) ForceTrackChannel(ch string) {
	s.mu.Lock()
	s.subscribedChannels[ch] = struct{}{}
	s.mu.Unlock()
}

// UntrackChannel drops ch from the session's subscribed set and removes the
// channel's occupancy-generation entry (S1M-03): after an exact unsubscribe a
// stale entry would never be cleaned otherwise. Deleting from a nil map is a
// no-op.
func (s *Session) UntrackChannel(ch string) {
	s.mu.Lock()
	delete(s.subscribedChannels, ch)
	delete(s.occupancyGen, ch)
	s.mu.Unlock()
}

// AdoptIdentity replaces the session ID quadruple, rebuilds subscribedChannels
// from subscriptions, and writes clusterLeaseVersion. Empty userID/clientID/
// namespace are left unchanged; a zero leaseVersion only fills 1 when the
// current value is still 0 (resume takeover, cluster_resume.go original).
func (s *Session) AdoptIdentity(sessionID, namespace, userID, clientID string, subscriptions []string, leaseVersion uint64) {
	s.mu.Lock()
	s.session = sessionID
	if userID != "" {
		s.user = userID
	}
	if namespace != "" {
		s.namespace = namespace
	}
	if clientID != "" {
		s.client = clientID
	}
	s.subscribedChannels = make(map[string]struct{}, len(subscriptions))
	for _, ch := range subscriptions {
		s.subscribedChannels[ch] = struct{}{}
	}
	if leaseVersion > 0 {
		s.clusterLeaseVersion = leaseVersion
	} else if s.clusterLeaseVersion == 0 {
		s.clusterLeaseVersion = 1
	}
	s.mu.Unlock()
}

// AdoptLeaseVersion records the epoch actually allocated by the directory's
// atomic CAS. It is used only for the result of this session's own claim, not
// to adopt a version observed from another owner.
func (s *Session) AdoptLeaseVersion(leaseVersion uint64) {
	if leaseVersion == 0 {
		return
	}
	s.mu.Lock()
	if leaseVersion > s.clusterLeaseVersion {
		s.clusterLeaseVersion = leaseVersion
	}
	s.mu.Unlock()
}

// ReactivateLease applies an explicit rollback reactivation issued by the
// cluster control plane. It never reads/adopts a version on its own: the
// caller must have verified the directory fencing first. Existing operations
// are cancelled because they are bound to the previous epoch.
func (s *Session) ReactivateLease(leaseVersion uint64) error {
	if leaseVersion == 0 {
		return errors.New("reactivate lease: version is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == SessionClosed || s.state == SessionDetached {
		return ErrSessionNotAttached
	}
	current := s.clusterLeaseVersion
	if current == 0 {
		current = 1
	}
	if leaseVersion < current {
		return ErrSessionFenced
	}
	if leaseVersion == current {
		return nil
	}
	s.cancelOperationsLocked(ErrSessionOperationFenced)
	s.clusterLeaseVersion = leaseVersion
	s.resetOperationContextLocked(s.ctx)
	return nil
}

// HasSubscription reports whether the session tracks ch. Exported so
// leave-root tests that called the unexported hasSubscription keep working
// after the package move (spec §3.6 "零命中" missed method call sites).
func (s *Session) HasSubscription(channel string) bool {
	return s.hasSubscription(channel)
}

// SubscriptionList is the exported form of subscriptionList for leave-root tests.
func (s *Session) SubscriptionList() []*clientpb.Subscription {
	return s.subscriptionList()
}

// Attachment returns the current transport binding (leave-root tests / Attach).
func (s *Session) Attachment() *Attachment {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.attachment
}

// MarkAuthenticated sets the authenticated flag (leave-root tests used to
// write the unexported field under mu).
func (s *Session) MarkAuthenticated() {
	s.mu.Lock()
	s.authenticated = true
	s.mu.Unlock()
}

// SetUserIDForTest overwrites the user id (leave-root tests wrote s.user).
func (s *Session) SetUserIDForTest(userID string) {
	s.mu.Lock()
	s.user = userID
	s.mu.Unlock()
}

// SetNamespaceForTest overwrites the namespace (tests build namespaced
// sessions without driving a full connect).
func (s *Session) SetNamespaceForTest(namespace string) {
	s.mu.Lock()
	s.namespace = namespace
	s.mu.Unlock()
}

// SetClientIDForTest overwrites the client id (leave-root tests wrote s.client).
func (s *Session) SetClientIDForTest(clientID string) {
	s.mu.Lock()
	s.client = clientID
	s.mu.Unlock()
}

// ThrottledClusterRefresh and SetLastClusterSyncNanoForTest were deleted with
// the per-ping cluster refresh (S1M-10 §4): ping/pong no longer touch the
// cluster state at all.

// Marshal is the exported form of marshal for leave-root tests.
func (s *Session) Marshal(msg any) ([]byte, error) { return s.marshal(msg) }

// HandleRPC is the exported form of handleRPC for leave-root tests.
func (s *Session) HandleRPC(ctx context.Context, in *clientpb.InboundMessage, rpcReq *clientpb.RpcRequest) error {
	c := s.canonical()
	opCtx, finish, err := c.ensureOperation(ctx)
	if err != nil {
		return err
	}
	defer finish()
	return c.handleRPC(opCtx, in, rpcReq)
}

// HandleUnsubscribe is the exported form of handleUnsubscribe for leave-root tests.
func (s *Session) HandleUnsubscribe(ctx context.Context, in *clientpb.InboundMessage, unsubscribe *clientpb.Unsubscribe) error {
	return s.handleUnsubscribe(ctx, in, unsubscribe)
}

// SetJitterForTest pins heartbeat jitter (heartbeat_test.go).
func (hm *HeartbeatManager) SetJitterForTest(fn func(time.Duration) time.Duration) {
	hm.jitter = fn
}

// newHub keeps the pre-export name for in-package tests (hub_test.go).
var newHub = NewHub
