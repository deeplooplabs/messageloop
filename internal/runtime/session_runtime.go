package runtime

import (
	"context"
	"fmt"
	"hash/fnv"
	"time"

	"github.com/deeplooplabs/messageloop/internal/authz"
	"github.com/deeplooplabs/messageloop/internal/channel"
	"github.com/deeplooplabs/messageloop/internal/cluster"
	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/metrics"
	"github.com/deeplooplabs/messageloop/internal/occupancy"
	"github.com/deeplooplabs/messageloop/internal/proxy"
	"github.com/deeplooplabs/messageloop/internal/session"
	"github.com/deeplooplabs/messageloop/internal/stream"
	"github.com/deeplooplabs/messageloop/internal/survey"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// nodeRuntime adapts *Node onto session.Runtime without exporting Node methods
// (PR-KA-D14 §3.4). Each accessor reads the live field so late injection
// (SetMetrics) is visible.
type nodeRuntime struct{ n *Node }

var _ session.Runtime = nodeRuntime{}

func (r nodeRuntime) Hub() *session.Hub { return r.n.hub }

func (r nodeRuntime) Metrics() *metrics.Metrics { return r.n.metrics }

func (r nodeRuntime) Presence() occupancy.PresenceStore { return r.n.presence }

func (r nodeRuntime) Authorizer() *authz.Authorizer { return r.n.authorizer }

func (r nodeRuntime) Limits() config.Limits { return r.n.limits }

func (r nodeRuntime) RequireAuth() bool { return r.n.requireAuth }

func (r nodeRuntime) ServerNamespace() string { return r.n.serverNamespace }

func (r nodeRuntime) Heartbeat() *session.HeartbeatManager { return r.n.heartbeatManager }

func (r nodeRuntime) AddClient(c *session.Session) error { return r.n.AddClient(c) }

// AdmitConnection bridges the node's S1M-14 admission gate (design §3.3
// 准入控制) into the session plane: session.NewClient consults it before
// building any session, so a rejected connection never authenticates.
func (r nodeRuntime) AdmitConnection() (session.ConnectionTicket, time.Duration, bool) {
	return r.n.admitConnection()
}

// ReleaseResumeSlot returns the node-level resume concurrency slot the
// caller's remote resume held (S1M-14, design §3.3 resume). Idempotent at
// the session layer; the node-side release tolerates unbalanced calls.
func (r nodeRuntime) ReleaseResumeSlot() { r.n.releaseResumeSlot() }

func (r nodeRuntime) AddSubscription(ctx context.Context, ch string, sub session.Subscriber) error {
	return r.n.AddSubscription(ctx, ch, sub)
}

func (r nodeRuntime) RemoveSubscription(ch string, c *session.Session) error {
	return r.n.RemoveSubscription(ch, c)
}

func (r nodeRuntime) Publish(ch string, pub *stream.Publication) (uint64, error) {
	return r.n.Publish(ch, pub)
}

func (r nodeRuntime) PublishTransient(ch string, pub *stream.Publication) error {
	return r.n.PublishTransient(ch, pub)
}

func (r nodeRuntime) PublishForSession(ctx context.Context, sessionID string, leaseVersion uint64, ch string, pub *stream.Publication) (uint64, error) {
	return r.n.publishForSession(ctx, sessionID, leaseVersion, ch, pub)
}

func (r nodeRuntime) PublishTransientForSession(ctx context.Context, sessionID string, leaseVersion uint64, ch string, pub *stream.Publication) error {
	return r.n.publishTransientForSession(ctx, sessionID, leaseVersion, ch, pub)
}

func (r nodeRuntime) ChannelPolicy(ch string) channel.ChannelPolicy {
	return r.n.ChannelPolicy(ch)
}

func (r nodeRuntime) MaxMessageSize() int { return r.n.MaxMessageSize() }

func (r nodeRuntime) UserPrincipal(userID string) authz.Principal {
	return r.n.userPrincipal(userID)
}

func (r nodeRuntime) ShouldTrackPresence(ch string, ephemeral bool) bool {
	return r.n.shouldTrackPresence(ch, ephemeral)
}

func (r nodeRuntime) PresenceJoin(ctx context.Context, ch string, c *session.Session) {
	r.n.presenceJoin(ctx, ch, c)
}

func (r nodeRuntime) PresenceLeave(ctx context.Context, ch, sessionID, userID string, ephemeral bool) {
	r.n.presenceLeave(ctx, ch, sessionID, userID, ephemeral)
}

func (r nodeRuntime) PresenceSnapshot(ctx context.Context, ch string) *clientpb.PresenceSnapshot {
	return r.n.presenceSnapshot(ctx, ch)
}

// PresenceUpdate bridges the PRR-09 member data update into the node: the
// store record is replaced whole and the UPDATE occupancy event takes the
// same gen progression as join/leave.
func (r nodeRuntime) PresenceUpdate(ctx context.Context, ch string, c *session.Session, data map[string]string) error {
	return r.n.presenceUpdateData(ctx, ch, c, data)
}

func (r nodeRuntime) Survey(ctx context.Context, channel string, payload []byte, timeout time.Duration) ([]*survey.SurveyResult, error) {
	// The client survey surface has no asked field (PRR-07 scopes asked to
	// the Server API SurveyResponse), so only the results cross the seam.
	outcome, err := r.n.Survey(ctx, channel, payload, timeout)
	if outcome == nil {
		return nil, err
	}
	return outcome.Results, err
}

func (r nodeRuntime) AddSurveyResponse(ctx context.Context, sessionID, requestID string, payload []byte, err error) {
	r.n.AddSurveyResponse(ctx, sessionID, requestID, payload, err)
}

func (r nodeRuntime) CountMatchingSubscribers(ctx context.Context, ch string) (int, error) {
	return r.n.countMatchingSubscribers(ctx, ch)
}

func (r nodeRuntime) BuildClientSurveyResult(requestID, channel string, results []*survey.SurveyResult) *clientpb.SurveyResult {
	return r.n.buildClientSurveyResult(requestID, channel, results)
}

func (r nodeRuntime) FindProxy(channel, method string) proxy.Proxy {
	return r.n.FindProxy(channel, method)
}

func (r nodeRuntime) ProxyRPC(ctx context.Context, channel, method string, req *proxy.RPCProxyRequest) (*proxy.RPCProxyResponse, error) {
	return r.n.ProxyRPC(ctx, channel, method, req)
}

func (r nodeRuntime) GetRPCTimeout() time.Duration { return r.n.GetRPCTimeout() }

func (r nodeRuntime) SyncClusterSessionState(ctx context.Context, c *session.Session) error {
	return r.n.syncClusterSessionState(ctx, c)
}

// DeleteClusterSessionState keeps its S1M-10 signature for directories and
// tests that close a session without its identity: the release then keys the
// owner set as the user-set fallback (the design's anonymous-session rule).
func (r nodeRuntime) DeleteClusterSessionState(ctx context.Context, sessionID string) error {
	return r.n.deleteClusterSessionState(ctx, sessionID, "", "")
}

// ReleaseClusterSessionState is the S1M-10 owner-bearing release: the closing
// session supplies (namespace, userID) so the release script's KEYS[5] SREMs
// the right user-index member in the same round trip.
func (r nodeRuntime) ReleaseClusterSessionState(ctx context.Context, sessionID, namespace, userID string) error {
	return r.n.deleteClusterSessionState(ctx, sessionID, namespace, userID)
}

// ResumeWindow exposes the detached retention window (cluster.resume_window,
// S1M-10) to the session plane: Detach arms its expiry timer from here.
func (r nodeRuntime) ResumeWindow() time.Duration { return r.n.resumeWindow }

// FlushSessionOffsets is the detach-time offsets HASH write (S1M-13 写入面一,
// design §3.2 快照与偏移): the Node reads the session's Max Written offsets
// from the hub and persists the non-zero ones through the directory's
// SessionOffsetWriter. Best-effort by contract: the session plane only warns.
func (r nodeRuntime) FlushSessionOffsets(ctx context.Context, c *session.Session) error {
	return r.n.writeSessionOffsets(ctx, c)
}

func (r nodeRuntime) AdjustClusterChannelSubscriptionsTimeout(channel string, delta int64) {
	r.n.adjustClusterChannelSubscriptionsTimeout(channel, delta)
}

func (r nodeRuntime) ResumeRemoteSession(ctx context.Context, c *session.Session, sessionID, authUser string) (*cluster.ClusterSessionSnapshot, bool, error) {
	return r.n.resumeRemoteSession(ctx, c, sessionID, authUser)
}

func (r nodeRuntime) RestoreSessionSubscriptions(ctx context.Context, c *session.Session, subs []cluster.ClusterSubscriptionSnapshot) []session.RestoreFailure {
	raw := r.n.restoreSessionSubscriptions(ctx, c, subs)
	out := make([]session.RestoreFailure, len(raw))
	for i, f := range raw {
		out[i] = session.RestoreFailure{Channel: f.channel, Err: f.err}
	}
	return out
}

func (r nodeRuntime) RestoreLocalSubscription(ctx context.Context, ch string, sub session.Subscriber) error {
	return r.n.restoreLocalSubscription(ctx, ch, sub)
}

func (r nodeRuntime) RemoveLocalSubscriptionOnly(ch string, s *session.Session, updateMetrics bool) (bool, error) {
	return r.n.removeLocalSubscriptionOnly(ch, s, updateMetrics)
}

func (r nodeRuntime) StreamEpoch() string { return r.n.streamEpoch() }

func (r nodeRuntime) SnapshotRecoverySubs(snapshot *cluster.ClusterSessionSnapshot, requestChannels, failedChannels []string) []*clientpb.Subscription {
	return r.n.SnapshotRecoverySubs(snapshot, requestChannels, failedChannels)
}

func (r nodeRuntime) RecoverState(c *session.Session, subs []*clientpb.Subscription, snapshot *cluster.ClusterSessionSnapshot) clientpb.RecoverState {
	return r.n.recoverState(c, subs, snapshot)
}

func (r nodeRuntime) StreamRecoveries(ctx context.Context, c *session.Session, in *clientpb.InboundMessage, subs []*clientpb.Subscription, snapshot *cluster.ClusterSessionSnapshot, path string) {
	r.n.streamRecoveries(ctx, c, in, subs, snapshot, path)
}

// NewClient is the root-package thin wrapper (PR-KA-D14 §3.4). Signature is
// unchanged so transports keep calling messageloop.NewClient.
func NewClient(ctx context.Context, node *Node, t Transport, marshaler Marshaler, opts ...ClientOption) (*Session, ClientCloseFunc, error) {
	return session.NewClient(ctx, nodeRuntime{node}, t, marshaler, opts...)
}

// Copies of tiny helpers that lived in hub.go so root files (node.go,
// recover.go) keep compiling without touching their bodies. Same bytes as
// the session-package originals (D11 local-copy precedent).

func index(s string, numBuckets int) int {
	if numBuckets == 1 {
		return 0
	}
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(s))
	return int(hash.Sum64() % uint64(numBuckets))
}

func publicationID(channel string, offset uint64) string {
	return fmt.Sprintf("%s-%d", channel, offset)
}
