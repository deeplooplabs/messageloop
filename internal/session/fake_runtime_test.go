package session

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/deeplooplabs/messageloop/internal/authz"
	"github.com/deeplooplabs/messageloop/internal/channel"
	"github.com/deeplooplabs/messageloop/internal/cluster"
	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/metrics"
	"github.com/deeplooplabs/messageloop/internal/occupancy"
	"github.com/deeplooplabs/messageloop/internal/proxy"
	"github.com/deeplooplabs/messageloop/internal/stream"
	"github.com/deeplooplabs/messageloop/internal/survey"
	"github.com/deeplooplabs/messageloop/pkg/topics"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// fakeRuntime is the in-package Runtime stub (PR-KA-D14 §3.6). Default
// methods are safe no-ops; Hub/Presence/Metrics are real so session_test
// and hub_test can exercise Close/Fence/Add without importing the root.
type fakeRuntime struct {
	hub         *Hub
	metrics     *metrics.Metrics
	presence    occupancy.PresenceStore
	authorizer  *authz.Authorizer
	limits      config.Limits
	requireAuth bool
	// serverNamespace is the static namespace fallback served by
	// ServerNamespace; empty keeps test sessions namespace-less so existing
	// fixtures stay valid (the guard skips namespace-less sessions).
	serverNamespace string
	heartbeat       *HeartbeatManager
	maxSize         int

	// deletedLease/deletedSnapshot are atomic (S1M-10): the detach-expiry
	// timer runs the release path on its own goroutine while tests assert
	// these records from the test goroutine.
	deletedLease    atomic.Bool
	deletedSnapshot atomic.Bool

	// subscribeProxy, when set, is returned by FindProxy for
	// ("", "subscribe")-style lookups so handler tests can drive the proxy
	// ACL path. subscribeACLCalls records every SubscribeAcl request.
	// presenceMu guards presenceLeaveCalls: Session.closeTerminal drains
	// presence leave through a bounded worker pool (up to 16 concurrent
	// PresenceLeave calls), so the recorder must be synchronized.
	subscribeProxy     proxy.Proxy
	subscribeACLCalls  []*proxy.SubscribeAclProxyRequest
	presenceMu         sync.Mutex
	presenceLeaveCalls []string
	// presenceUpdateCalls records the (channel, data) of every PresenceUpdate
	// call (PRR-09), synchronized for the same reason.
	presenceUpdateCalls []presenceUpdateCall

	// authProxy and disconnectProxy, when set, are returned by FindProxy
	// for ("", "$authenticate") / ("", "$on_disconnected") so connect-flow
	// tests can drive the authentication and disconnect-notification paths
	// (P1-2 regression fixtures).
	authProxy       proxy.Proxy
	disconnectProxy proxy.Proxy

	// hookProxy, when set, is returned by FindProxy for the $on_* lifecycle
	// hook methods (PRR-06) so tests can drive the subscribe/unsubscribe
	// notification paths.
	hookProxy proxy.Proxy

	// proxyMu guards proxyRouteCalls, recorded by FindProxy so tests can
	// assert the exact routing method a hook or ACL check used.
	proxyMu         sync.Mutex
	proxyRouteCalls []proxyRouteCall

	// resumeWindow is the detached retention window served by ResumeWindow
	// (S1M-10). 0 (the default) keeps every existing fixture timer-free.
	resumeWindow time.Duration

	// --- PRR-02 survey worker knobs ---
	// countSubscribersErr/surveyErr make CountMatchingSubscribers / Survey
	// fail so tests can drive the worker's async failure envelopes;
	// surveySubscriberCount feeds the worker's over-limit re-check;
	// surveyPolicyOverride replaces ChannelPolicy so a test can set
	// MaxSurveySubscribers. All are set before runSurveyWorker starts the
	// goroutine, so plain fields are race-free for that use.
	countSubscribersErr   error
	surveyErr             error
	surveySubscriberCount int
	surveyPolicyOverride  *channel.ChannelPolicy

	// publishForSessionErr makes handlePublish fail with a non-disconnect
	// error so tests can drive the HandleMessage INTERNAL_ERROR fallback.
	publishForSessionErr error

	// publishMu guards publishedPubs (PRR-10): the fake records every
	// publication reaching the broker so publish-path tests can assert the
	// server-stamped identity.
	publishMu     sync.Mutex
	publishedPubs []*stream.Publication

	// releasedSession records the ReleaseClusterSessionState calls (S1M-10):
	// the owner-bearing release the close path now drives. Atomic for the
	// same detach-expiry-timer reason as the flags above.
	releasedSession atomic.Pointer[releasedClusterState]

	// flushOffsetCalls counts the FlushSessionOffsets calls (S1M-13): the
	// detach-time offsets HASH write. Atomic for the detach-expiry-timer
	// reason above.
	flushOffsetCalls atomic.Int32

	// --- S1M-14 admission knobs ---

	// admitDenied, when true, makes AdmitConnection reject with the
	// configured admitRetryAfter so connect tests can drive the
	// Redirect{SERVER_BUSY} + 3515 path.
	admitDenied     atomic.Bool
	admitRetryAfter time.Duration
	// resumeBusyAfter, when positive, makes ResumeRemoteSession return the
	// S1M-14 ServerBusyError carrying it, so connect tests can drive the
	// resume fast-fail rendering.
	resumeBusyAfter time.Duration
	// admitCalls counts every AdmitConnection call.
	admitCalls atomic.Int32
	// pendingSlots/totalSlots emulate the node-level slot accounting: the
	// ticket increments both, ReleasePending drops the pending count,
	// Release drops both. Read with the admission mutex; tests assert the
	// pending window (handshake → Connected) and the close backstop.
	admissionMu   sync.Mutex
	pendingSlots  int
	totalSlots    int
	releaseResume atomic.Int32
}

type releasedClusterState struct {
	sessionID string
	namespace string
	userID    string
}

func newFakeRuntime() *fakeRuntime {
	auth, err := authz.NewAuthorizer(config.AuthorizerConfig{})
	if err != nil {
		panic(err)
	}
	return &fakeRuntime{
		hub:        NewHub(0, 0),
		metrics:    metrics.NewMetrics(prometheus.NewRegistry()),
		presence:   occupancy.NewMemoryPresenceStore(),
		authorizer: auth,
	}
}

func (f *fakeRuntime) Hub() *Hub                         { return f.hub }
func (f *fakeRuntime) Metrics() *metrics.Metrics         { return f.metrics }
func (f *fakeRuntime) Presence() occupancy.PresenceStore { return f.presence }
func (f *fakeRuntime) Authorizer() *authz.Authorizer     { return f.authorizer }
func (f *fakeRuntime) Limits() config.Limits             { return f.limits }
func (f *fakeRuntime) RequireAuth() bool                 { return f.requireAuth }
func (f *fakeRuntime) ServerNamespace() string           { return f.serverNamespace }
func (f *fakeRuntime) Heartbeat() *HeartbeatManager      { return f.heartbeat }

func (f *fakeRuntime) AddClient(c *Session) error { return f.hub.Add(c) }

// AdmitConnection is the S1M-14 admission gate stub: rejected while
// admitDenied is set (carrying admitRetryAfter), otherwise it hands out a
// ticket that tracks the fake's slot counters so tests can observe the
// pending window and the teardown backstop.
func (f *fakeRuntime) AdmitConnection() (ConnectionTicket, time.Duration, bool) {
	f.admitCalls.Add(1)
	if f.admitDenied.Load() {
		retry := f.admitRetryAfter
		if retry == 0 {
			retry = 2 * time.Second
		}
		return ConnectionTicket{}, retry, false
	}
	f.admissionMu.Lock()
	f.pendingSlots++
	f.totalSlots++
	f.admissionMu.Unlock()
	releasePending := false
	releaseTotal := false
	return ConnectionTicket{
		ReleasePending: func() {
			f.admissionMu.Lock()
			defer f.admissionMu.Unlock()
			if releasePending {
				return
			}
			releasePending = true
			f.pendingSlots--
		},
		Release: func() {
			f.admissionMu.Lock()
			defer f.admissionMu.Unlock()
			if releaseTotal {
				return
			}
			releaseTotal = true
			f.totalSlots--
			if !releasePending {
				releasePending = true
				f.pendingSlots--
			}
		},
	}, 0, true
}

// admissionSlotCounts snapshots the fake's pending/total slot counters.
func (f *fakeRuntime) admissionSlotCounts() (pending, total int) {
	f.admissionMu.Lock()
	defer f.admissionMu.Unlock()
	return f.pendingSlots, f.totalSlots
}

// ReleaseResumeSlot counts the resume-slot releases (S1M-14).
func (f *fakeRuntime) ReleaseResumeSlot() { f.releaseResume.Add(1) }

func (f *fakeRuntime) AddSubscription(_ context.Context, ch string, sub Subscriber) error {
	if _, err := f.hub.AddSub(ch, sub); err != nil {
		return err
	}
	if sub.Session != nil && sub.Session.TrackChannel(ch) {
		_, _ = f.hub.RemoveSub(ch, sub.Session)
		return errSessionClosedForTrack
	}
	return nil
}

var errSessionClosedForTrack = errClosedClient

type errClosedClientT struct{}

func (errClosedClientT) Error() string { return "client is closed" }

var errClosedClient error = errClosedClientT{}

func (f *fakeRuntime) RemoveSubscription(ch string, c *Session) error {
	_, _ = f.hub.RemoveSub(ch, c)
	if c != nil {
		c.UntrackChannel(ch)
	}
	return nil
}

// recordPublication snapshots one publication into publishedPubs (PRR-10).
func (f *fakeRuntime) recordPublication(pub *stream.Publication) {
	f.publishMu.Lock()
	defer f.publishMu.Unlock()
	f.publishedPubs = append(f.publishedPubs, pub)
}

// publishedPublications returns the recorded publications in call order.
func (f *fakeRuntime) publishedPublications() []*stream.Publication {
	f.publishMu.Lock()
	defer f.publishMu.Unlock()
	return append([]*stream.Publication(nil), f.publishedPubs...)
}

func (f *fakeRuntime) Publish(_ string, pub *stream.Publication) (uint64, error) {
	f.recordPublication(pub)
	return 0, nil
}
func (f *fakeRuntime) PublishTransient(_ string, pub *stream.Publication) error {
	f.recordPublication(pub)
	return nil
}
func (f *fakeRuntime) PublishForSession(_ context.Context, _ string, _ uint64, _ string, pub *stream.Publication) (uint64, error) {
	f.recordPublication(pub)
	return 0, f.publishForSessionErr
}
func (f *fakeRuntime) PublishTransientForSession(_ context.Context, _ string, _ uint64, _ string, pub *stream.Publication) error {
	f.recordPublication(pub)
	return nil
}
func (f *fakeRuntime) ChannelPolicy(string) channel.ChannelPolicy {
	if f.surveyPolicyOverride != nil {
		return *f.surveyPolicyOverride
	}
	return channel.DefaultChannelPolicy()
}
func (f *fakeRuntime) MaxMessageSize() int { return f.maxSize }

func (f *fakeRuntime) UserPrincipal(userID string) authz.Principal {
	return authz.Principal{Kind: authz.PrincipalUser, UserID: userID}
}

func (f *fakeRuntime) ShouldTrackPresence(ch string, ephemeral bool) bool {
	return !ephemeral && !topics.IsWildcard(ch) && f.ChannelPolicy(ch).Presence
}

func (f *fakeRuntime) PresenceJoin(ctx context.Context, ch string, c *Session) {
	if c == nil || !f.ShouldTrackPresence(ch, false) {
		return
	}
	_ = f.presence.Add(ctx, ch, &occupancy.PresenceInfo{
		ClientID:        c.SessionID(),
		SessionID:       c.SessionID(),
		ConnectClientID: c.ClientID(),
		UserID:          c.UserID(),
		ConnectedAt:     c.ConnectedAt().UnixMilli(),
	})
}

func (f *fakeRuntime) PresenceLeave(ctx context.Context, ch, sessionID, _ string, ephemeral bool) {
	f.presenceMu.Lock()
	f.presenceLeaveCalls = append(f.presenceLeaveCalls, ch)
	f.presenceMu.Unlock()
	if !f.ShouldTrackPresence(ch, ephemeral) {
		return
	}
	_ = f.presence.Remove(ctx, ch, sessionID)
}

// leaveCalls returns a copy of the recorded presence-leave channels.
func (f *fakeRuntime) leaveCalls() []string {
	f.presenceMu.Lock()
	defer f.presenceMu.Unlock()
	return append([]string(nil), f.presenceLeaveCalls...)
}

func (f *fakeRuntime) PresenceSnapshot(ctx context.Context, ch string) *clientpb.PresenceSnapshot {
	clients, err := f.presence.Get(ctx, ch)
	if err != nil {
		return &clientpb.PresenceSnapshot{Channel: ch}
	}
	out := &clientpb.PresenceSnapshot{Channel: ch, Occupancy: int32(len(clients))}
	for _, info := range clients {
		out.Clients = append(out.Clients, &sharedv2.PresenceInfo{
			SessionId:   info.SessionID,
			UserId:      info.UserID,
			ClientId:    info.ConnectClientID,
			ConnectedAt: info.ConnectedAt,
			Data:        info.Data,
		})
	}
	return out
}

// presenceUpdateCall is one recorded PresenceUpdate (PRR-09).
type presenceUpdateCall struct {
	channel string
	data    map[string]string
}

// PresenceUpdate replaces the member's data in the fake store and records
// the call. Like the real node, the tracking gate applies: a channel the
// fake would not track is reported as an error so handler tests see the
// write refused.
func (f *fakeRuntime) PresenceUpdate(ctx context.Context, ch string, c *Session, data map[string]string) error {
	f.presenceMu.Lock()
	f.presenceUpdateCalls = append(f.presenceUpdateCalls, presenceUpdateCall{channel: ch, data: data})
	f.presenceMu.Unlock()
	if c == nil || !f.ShouldTrackPresence(ch, false) {
		return occupancy.ErrNotPresent
	}
	return f.presence.UpdateData(ctx, ch, c.SessionID(), data)
}

// presenceUpdates returns a copy of the recorded presence updates (PRR-09).
func (f *fakeRuntime) presenceUpdates() []presenceUpdateCall {
	f.presenceMu.Lock()
	defer f.presenceMu.Unlock()
	return append([]presenceUpdateCall(nil), f.presenceUpdateCalls...)
}

func (f *fakeRuntime) Survey(context.Context, string, []byte, time.Duration) ([]*survey.SurveyResult, error) {
	return nil, f.surveyErr
}
func (f *fakeRuntime) AddSurveyResponse(context.Context, string, string, []byte, error) {}
func (f *fakeRuntime) CountMatchingSubscribers(context.Context, string) (int, error) {
	return f.surveySubscriberCount, f.countSubscribersErr
}
func (f *fakeRuntime) BuildClientSurveyResult(string, string, []*survey.SurveyResult) *clientpb.SurveyResult {
	return &clientpb.SurveyResult{}
}

// proxyRouteCall is one FindProxy lookup recorded for assertions.
type proxyRouteCall struct {
	channel string
	method  string
}

func (f *fakeRuntime) FindProxy(channel, method string) proxy.Proxy {
	f.proxyMu.Lock()
	f.proxyRouteCalls = append(f.proxyRouteCalls, proxyRouteCall{channel: channel, method: method})
	f.proxyMu.Unlock()
	switch method {
	case "subscribe":
		return f.subscribeProxy
	case "$authenticate":
		return f.authProxy
	case "$on_disconnected":
		return f.disconnectProxy
	case SystemMethodOnSubscribed, SystemMethodOnUnsubscribed:
		return f.hookProxy
	}
	return nil
}

// proxyCalls returns a snapshot of the recorded FindProxy lookups.
func (f *fakeRuntime) proxyCalls() []proxyRouteCall {
	f.proxyMu.Lock()
	defer f.proxyMu.Unlock()
	return append([]proxyRouteCall(nil), f.proxyRouteCalls...)
}
func (f *fakeRuntime) ProxyRPC(context.Context, string, string, *proxy.RPCProxyRequest) (*proxy.RPCProxyResponse, error) {
	return nil, nil
}
func (f *fakeRuntime) GetRPCTimeout() time.Duration { return 0 }

func (f *fakeRuntime) SyncClusterSessionState(context.Context, *Session) error { return nil }

func (f *fakeRuntime) DeleteClusterSessionState(_ context.Context, _ string) error {
	f.deletedLease.Store(true)
	f.deletedSnapshot.Store(true)
	return nil
}

func (f *fakeRuntime) ReleaseClusterSessionState(_ context.Context, sessionID, namespace, userID string) error {
	f.deletedLease.Store(true)
	f.deletedSnapshot.Store(true)
	f.releasedSession.Store(&releasedClusterState{sessionID: sessionID, namespace: namespace, userID: userID})
	return nil
}

func (f *fakeRuntime) ResumeWindow() time.Duration { return f.resumeWindow }

// FlushSessionOffsets counts the detach-time offsets write (S1M-13) and
// always succeeds: session-plane fixtures only need the call accounting.
func (f *fakeRuntime) FlushSessionOffsets(context.Context, *Session) error {
	f.flushOffsetCalls.Add(1)
	return nil
}

func (f *fakeRuntime) AdjustClusterChannelSubscriptionsTimeout(string, int64) {}

func (f *fakeRuntime) ResumeRemoteSession(context.Context, *Session, string, string) (*cluster.ClusterSessionSnapshot, bool, error) {
	if f.resumeBusyAfter > 0 {
		return nil, false, &ServerBusyError{RetryAfter: f.resumeBusyAfter}
	}
	return nil, false, nil
}

func (f *fakeRuntime) RestoreSessionSubscriptions(context.Context, *Session, []cluster.ClusterSubscriptionSnapshot) []RestoreFailure {
	return nil
}

func (f *fakeRuntime) RestoreLocalSubscription(_ context.Context, ch string, sub Subscriber) error {
	if _, err := f.hub.AddSub(ch, sub); err != nil {
		return err
	}
	if sub.Session != nil {
		sub.Session.ForceTrackChannel(ch)
	}
	return nil
}

func (f *fakeRuntime) RemoveLocalSubscriptionOnly(ch string, s *Session, _ bool) (bool, error) {
	_, removed := f.hub.RemoveSub(ch, s)
	if removed && s != nil {
		s.UntrackChannel(ch)
	}
	return removed, nil
}

func (f *fakeRuntime) StreamEpoch() string { return "" }
func (f *fakeRuntime) SnapshotRecoverySubs(*cluster.ClusterSessionSnapshot, []string, []string) []*clientpb.Subscription {
	return nil
}
func (f *fakeRuntime) RecoverState(*Session, []*clientpb.Subscription, *cluster.ClusterSessionSnapshot) clientpb.RecoverState {
	return clientpb.RecoverState_RECOVER_STATE_UNSPECIFIED
}
func (f *fakeRuntime) StreamRecoveries(context.Context, *Session, *clientpb.InboundMessage, []*clientpb.Subscription, *cluster.ClusterSessionSnapshot, string) {
}

// presenceJoin keeps the pre-D14 unexported name so session_test.go call
// sites stay byte-identical after the NewClient construction swap.
func (f *fakeRuntime) presenceJoin(ctx context.Context, ch string, c *Session) {
	f.PresenceJoin(ctx, ch, c)
}

var _ Runtime = (*fakeRuntime)(nil)
