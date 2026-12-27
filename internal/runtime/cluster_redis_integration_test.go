package runtime_test

import (
	"context"
	"errors"
	"fmt"
	"os"

	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/authz"
	clusterpkg "github.com/deeplooplabs/messageloop/internal/cluster"
	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/proxy"
	"github.com/deeplooplabs/messageloop/internal/redistest"
	"github.com/deeplooplabs/messageloop/internal/runtime"
	"github.com/deeplooplabs/messageloop/internal/serverapi"
	"github.com/deeplooplabs/messageloop/internal/session"
	"github.com/deeplooplabs/messageloop/internal/stream"
	"github.com/deeplooplabs/messageloop/internal/survey"
	"github.com/deeplooplabs/messageloop/internal/wire"
	"github.com/deeplooplabs/messageloop/pkg/redisbroker"
	"github.com/deeplooplabs/messageloop/protocol"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	serverv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/server/v2"
	sharedpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

const clusterRedisIntegrationDB = 15

// clusterAtomicWriteTestDB isolates the PR-KA-D10 atomic-write tests from the
// other cluster integration scenarios (DB 15) and from redisbroker command
// bus tests (DB 16).
const clusterAtomicWriteTestDB = 14

// clusterIntegrationNamespace is the namespace the authenticated test
// fixtures resolve to: connect is fail-closed on namespace resolution, so
// the integration auth proxy and directly-wired test sessions must both
// carry one for user-index lookups and admin Disconnect to address them.
const clusterIntegrationNamespace = "dev"

// testClusterHMACKey is the 32-byte HMAC key shared by the buses of the
// cluster integration tests.
var testClusterHMACKey = []byte("integration-test-hmac-key-0123456789")

// integrationAuthProxy authenticates any token as a fixed user.
type integrationAuthProxy struct {
	userID string
}

func (m *integrationAuthProxy) RPC(context.Context, *proxy.RPCProxyRequest) (*proxy.RPCProxyResponse, error) {
	return nil, nil
}

func (m *integrationAuthProxy) Authenticate(context.Context, *proxy.AuthenticateProxyRequest) (*proxy.AuthenticateProxyResponse, error) {
	return &proxy.AuthenticateProxyResponse{UserInfo: &proxy.UserInfo{ID: m.userID, Namespace: clusterIntegrationNamespace}}, nil
}

func (m *integrationAuthProxy) SubscribeAcl(context.Context, *proxy.SubscribeAclProxyRequest) (*proxy.SubscribeAclProxyResponse, error) {
	return &proxy.SubscribeAclProxyResponse{}, nil
}

func (m *integrationAuthProxy) PublishAcl(context.Context, *proxy.PublishAclProxyRequest) (*proxy.PublishAclProxyResponse, error) {
	return &proxy.PublishAclProxyResponse{}, nil
}

func (m *integrationAuthProxy) OnConnected(context.Context, *proxy.OnConnectedProxyRequest) (*proxy.OnConnectedProxyResponse, error) {
	return &proxy.OnConnectedProxyResponse{}, nil
}

func (m *integrationAuthProxy) OnSubscribed(context.Context, *proxy.OnSubscribedProxyRequest) (*proxy.OnSubscribedProxyResponse, error) {
	return &proxy.OnSubscribedProxyResponse{}, nil
}

func (m *integrationAuthProxy) OnUnsubscribed(context.Context, *proxy.OnUnsubscribedProxyRequest) (*proxy.OnUnsubscribedProxyResponse, error) {
	return &proxy.OnUnsubscribedProxyResponse{}, nil
}

func (m *integrationAuthProxy) OnDisconnected(context.Context, *proxy.OnDisconnectedProxyRequest) (*proxy.OnDisconnectedProxyResponse, error) {
	return &proxy.OnDisconnectedProxyResponse{}, nil
}

func (m *integrationAuthProxy) AuthenticateAPIKey(context.Context, *proxy.AuthenticateAPIKeyProxyRequest) (*proxy.AuthenticateAPIKeyProxyResponse, error) {
	return &proxy.AuthenticateAPIKeyProxyResponse{}, nil
}

func (m *integrationAuthProxy) Name() string { return "integration-auth-stub" }
func (m *integrationAuthProxy) Close() error { return nil }

type integrationCapturingTransport struct {
	mu          sync.Mutex
	messages    [][]byte
	closeCount  atomic.Int32
	closed      atomic.Bool
	closeReason protocol.Disconnect
}

func (c *integrationCapturingTransport) Write(data []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed.Load() {
		return errors.New("transport closed")
	}
	c.messages = append(c.messages, append([]byte(nil), data...))
	return nil
}

func (c *integrationCapturingTransport) WriteMany(data ...[]byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed.Load() {
		return errors.New("transport closed")
	}
	for _, item := range data {
		c.messages = append(c.messages, append([]byte(nil), item...))
	}
	return nil
}

func (c *integrationCapturingTransport) Healthy() error {
	if c.closed.Load() {
		return errors.New("transport closed")
	}
	return nil
}

func (c *integrationCapturingTransport) Close(disconnect protocol.Disconnect) error {
	c.closed.Store(true)
	c.closeCount.Add(1)
	c.closeReason = disconnect
	return nil
}

func (c *integrationCapturingTransport) RemoteAddr() string {
	return "127.0.0.1:12345"
}

func (c *integrationCapturingTransport) isClosed() bool {
	return c.closed.Load()
}

func (c *integrationCapturingTransport) getCloseReason() protocol.Disconnect {
	return c.closeReason
}

func (c *integrationCapturingTransport) getLastMessage() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.messages) == 0 {
		return nil
	}
	return c.messages[len(c.messages)-1]
}

func (c *integrationCapturingTransport) clearMessages() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.messages = nil
}

// messagesSnapshot returns a deep copy of every captured frame.
func (c *integrationCapturingTransport) messagesSnapshot() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([][]byte, 0, len(c.messages))
	for _, data := range c.messages {
		out = append(out, append([]byte(nil), data...))
	}
	return out
}

func TestClusterRedis_RemoteSessionAPIAndQueries(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterRedisIntegrationDB)
	ctx := context.Background()

	nodeA := newClusterRedisTestNode(t, ctx, redisCfg, "node-a")
	nodeB := newClusterRedisTestNode(t, ctx, redisCfg, "node-b")

	transport := &integrationCapturingTransport{}
	client, _, err := runtime.NewClient(ctx, nodeA, transport, shared.JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs("sess-admin", "user-admin", "client-admin")
	require.NoError(t, nodeA.AddClient(client))

	channel := "cluster-admin-" + uuid.NewString()
	ok, err := nodeB.SubscribeSession(ctx, nodeB.APIPrincipal(), client.SessionID(), channel)
	require.NoError(t, err)
	require.True(t, ok)

	require.Eventually(t, func() bool {
		presence, err := nodeB.Presence(ctx, channel)
		if err != nil {
			return false
		}
		_, ok := presence[client.SessionID()]
		return ok
	}, 5*time.Second, 50*time.Millisecond)

	require.Eventually(t, func() bool {
		channels, err := nodeB.Channels(ctx)
		if err != nil {
			return false
		}
		for _, ch := range channels {
			if ch.Name == channel && ch.Subscribers == 1 {
				return true
			}
		}
		return false
	}, 5*time.Second, 50*time.Millisecond)

	ok, err = nodeB.UnsubscribeSession(ctx, nodeB.APIPrincipal(), client.SessionID(), channel)
	require.NoError(t, err)
	require.True(t, ok)

	require.Eventually(t, func() bool {
		presence, err := nodeB.Presence(ctx, channel)
		if err != nil {
			return false
		}
		_, ok := presence[client.SessionID()]
		return !ok
	}, 5*time.Second, 50*time.Millisecond)

	require.Eventually(t, func() bool {
		channels, err := nodeB.Channels(ctx)
		if err != nil {
			return false
		}
		for _, ch := range channels {
			if ch.Name == channel {
				return false
			}
		}
		return true
	}, 5*time.Second, 50*time.Millisecond)

	ok, err = nodeB.DisconnectSession(ctx, client.SessionID(), protocol.Disconnect{Code: 3009, Reason: "cluster-admin-test"})
	require.NoError(t, err)
	require.True(t, ok)

	require.Eventually(t, func() bool {
		return nodeA.Hub().LookupSession(client.SessionID()) == nil && transport.isClosed()
	}, 5*time.Second, 50*time.Millisecond)
	require.Equal(t, uint32(3009), transport.getCloseReason().Code)
}

func TestClusterRedis_RemoteResumeTakeover(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterRedisIntegrationDB)
	ctx := context.Background()

	nodeA := newClusterRedisTestNode(t, ctx, redisCfg, "node-a")
	nodeB := newClusterRedisTestNode(t, ctx, redisCfg, "node-b")
	authA := &integrationAuthProxy{userID: "user-old"}
	authB := &integrationAuthProxy{userID: "user-old"}
	require.NoError(t, nodeA.AddProxy(authA, "", session.SystemMethodAuthenticate))
	require.NoError(t, nodeB.AddProxy(authB, "", session.SystemMethodAuthenticate))

	oldTransport := &integrationCapturingTransport{}
	oldClient, _, err := runtime.NewClient(ctx, nodeA, oldTransport, shared.JSONMarshaler{})
	require.NoError(t, err)

	connectMsg := &clientpb.InboundMessage{
		Id: "connect-old",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{Version: "2.0.0", ClientId: "client-old", Token: "token"},
		},
	}
	require.NoError(t, oldClient.HandleMessage(ctx, connectMsg))
	oldSessionID := oldClient.SessionID()

	// The subscribe rides the client dispatch path, so the channel must live
	// under the session's namespace (ns:topic) to pass the central precheck.
	channel := clusterIntegrationNamespace + ":cluster-resume-" + uuid.NewString()
	subscribeMsg := &clientpb.InboundMessage{
		Id: "subscribe-old",
		Envelope: &clientpb.InboundMessage_Subscribe{
			Subscribe: &clientpb.Subscribe{Subscriptions: []*clientpb.Subscription{{Channel: channel}}},
		},
	}
	require.NoError(t, oldClient.HandleMessage(ctx, subscribeMsg))

	newTransport := &integrationCapturingTransport{}
	newClient, _, err := runtime.NewClient(ctx, nodeB, newTransport, shared.JSONMarshaler{})
	require.NoError(t, err)

	resumeMsg := &clientpb.InboundMessage{
		Id: "connect-new",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{Version: "2.0.0", ClientId: "client-new", Token: "token", SessionId: oldSessionID},
		},
	}
	require.NoError(t, newClient.HandleMessage(ctx, resumeMsg))

	require.Eventually(t, func() bool {
		return nodeA.Hub().LookupSession(oldSessionID) == nil
	}, 5*time.Second, 50*time.Millisecond)
	require.True(t, oldTransport.isClosed())
	require.Equal(t, oldSessionID, newClient.SessionID())

	require.Eventually(t, func() bool {
		presence, err := nodeB.Presence(ctx, channel)
		if err != nil {
			return false
		}
		_, ok := presence[oldSessionID]
		return ok
	}, 5*time.Second, 50*time.Millisecond)

	require.Eventually(t, func() bool {
		channels, err := nodeB.Channels(ctx)
		if err != nil {
			return false
		}
		for _, ch := range channels {
			if ch.Name == channel && ch.Subscribers == 1 {
				return true
			}
		}
		return false
	}, 5*time.Second, 50*time.Millisecond)

	// The resumed session sends a bare Connected first; presence snapshots and
	// the per-channel recovery stream (RecoverComplete) land in later frames,
	// so the Connected envelope is located by scanning rather than assuming it
	// is the last frame.
	var connected *clientpb.Connected
	for _, data := range newTransport.messagesSnapshot() {
		var msg clientpb.OutboundMessage
		require.NoError(t, shared.JSONMarshaler{}.Unmarshal(data, &msg))
		if got := msg.GetConnected(); got != nil {
			connected = got
			break
		}
	}
	require.NotNil(t, connected, "the resume must send a Connected envelope")
	require.True(t, connected.Resumed)
	require.Equal(t, oldSessionID, connected.SessionId)
	channels := connected.Subscriptions
	require.Len(t, channels, 1)
	require.Equal(t, channel, channels[0].Channel)

	// PR-KA-D10 §1.2: lease CAS and snapshot write commit in one atomic step,
	// so right after the takeover the stored snapshot is already the new
	// owner's view — never the previous generation's.
	directory := redisbroker.NewSessionDirectory(redisCfg)
	defer func() { _ = directory.Shutdown(ctx) }()
	storedLease, err := directory.GetSessionLease(ctx, oldSessionID)
	require.NoError(t, err)
	require.Equal(t, "node-b", storedLease.NodeID)
	storedSnapshot, err := directory.GetSessionSnapshot(ctx, oldSessionID)
	require.NoError(t, err)
	require.NotNil(t, storedSnapshot, "the snapshot lands together with the winning lease CAS")
	require.Equal(t, oldSessionID, storedSnapshot.SessionID)
	require.Len(t, storedSnapshot.Subscriptions, 1)
	require.Equal(t, channel, storedSnapshot.Subscriptions[0].Channel)
}

// TestClusterRedis_CompareAndSwapSessionState_Atomic drives the
// SessionStateCompareAndSwapper Lua path directly against real Redis
// (PR-KA-D10 §1.2): the first registration and the same-fence refresh write
// lease and snapshot in one step, and a lost compare writes neither key.
func TestClusterRedis_CompareAndSwapSessionState_Atomic(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterAtomicWriteTestDB)
	ctx := context.Background()

	directory := redisbroker.NewSessionDirectory(redisCfg)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })

	cas, ok := directory.(clusterpkg.SessionStateCompareAndSwapper)
	require.True(t, ok, "the redis session directory must implement SessionStateCompareAndSwapper")

	redisClient := redis.NewClient(&redis.Options{Addr: redisCfg.Addr, Password: redisCfg.Password, DB: redisCfg.DB})
	t.Cleanup(func() { _ = redisClient.Close() })
	opts := redisbroker.NewOptions(redisCfg)
	leaseKey := opts.ClusterSessionLeasePrefix + "sess-atomic"
	snapshotKey := opts.ClusterSessionSnapshotPrefix + "sess-atomic"

	leaseV1 := &clusterpkg.ClusterSessionLease{
		SessionID:     "sess-atomic",
		NodeID:        "node-a",
		IncarnationID: "1",
		UserID:        "user-1",
		LeaseVersion:  1,
	}
	snapshotV1 := &clusterpkg.ClusterSessionSnapshot{
		SessionID:     "sess-atomic",
		UserID:        "user-1",
		Subscriptions: []clusterpkg.ClusterSubscriptionSnapshot{{Channel: "news"}},
	}

	// First registration: CAS(nil) + snapshot SET commit together.
	ok, err := cas.CompareAndSwapSessionState(ctx, nil, leaseV1, snapshotV1, 10*time.Minute, 24*time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
	stored, err := directory.GetSessionLease(ctx, "sess-atomic")
	require.NoError(t, err)
	require.Equal(t, uint64(1), stored.LeaseVersion)
	storedSnapshot, err := directory.GetSessionSnapshot(ctx, "sess-atomic")
	require.NoError(t, err)
	require.NotNil(t, storedSnapshot, "the snapshot lands with the winning CAS")

	// S1M-09: the lease is written WITHOUT a PX (liveness derives from the
	// owning node incarnation; the leaseTTL argument is ignored), while the
	// snapshot keeps its 24h TTL.
	leaseTTL, err := redisClient.PTTL(ctx, leaseKey).Result()
	require.NoError(t, err)
	require.Equal(t, time.Duration(-1), leaseTTL, "session leases are TTL-less since S1M-09")
	snapshotTTL, err := redisClient.PTTL(ctx, snapshotKey).Result()
	require.NoError(t, err)
	require.Greater(t, snapshotTTL, 23*time.Hour)
	require.LessOrEqual(t, snapshotTTL, 24*time.Hour)

	// Same-fence refresh: lease and snapshot move together.
	current, err := directory.GetSessionLease(ctx, "sess-atomic")
	require.NoError(t, err)
	refresh := *current
	refresh.LastActivityAt = time.Now().UnixMilli()
	snapshotV2 := &clusterpkg.ClusterSessionSnapshot{
		SessionID: "sess-atomic",
		UserID:    "user-1",
		Subscriptions: []clusterpkg.ClusterSubscriptionSnapshot{
			{Channel: "news"},
			{Channel: "sports"},
		},
	}
	ok, err = cas.CompareAndSwapSessionState(ctx, current, &refresh, snapshotV2, 10*time.Minute, 24*time.Hour)
	require.NoError(t, err)
	require.True(t, ok)
	storedSnapshot, err = directory.GetSessionSnapshot(ctx, "sess-atomic")
	require.NoError(t, err)
	require.Len(t, storedSnapshot.Subscriptions, 2)

	// A lost compare writes neither key: the lease keeps the winner's record
	// and the snapshot keeps the last won view.
	stale := *current
	stale.LeaseVersion = 99
	desired := *current
	desired.LeaseVersion = 100
	snapshotStale := &clusterpkg.ClusterSessionSnapshot{SessionID: "sess-atomic", UserID: "user-stale"}
	ok, err = cas.CompareAndSwapSessionState(ctx, &stale, &desired, snapshotStale, 10*time.Minute, 24*time.Hour)
	require.NoError(t, err)
	require.False(t, ok)
	stored, err = directory.GetSessionLease(ctx, "sess-atomic")
	require.NoError(t, err)
	require.Equal(t, uint64(1), stored.LeaseVersion, "a lost compare must not touch the lease")
	storedSnapshot, err = directory.GetSessionSnapshot(ctx, "sess-atomic")
	require.NoError(t, err)
	require.Len(t, storedSnapshot.Subscriptions, 2, "a lost compare must not touch the snapshot")

	// A non-nil expected against an absent key loses and writes nothing.
	absentLease := *leaseV1
	absentLease.SessionID = "sess-atomic-missing"
	ok, err = cas.CompareAndSwapSessionState(ctx, &absentLease, &absentLease,
		&clusterpkg.ClusterSessionSnapshot{SessionID: "sess-atomic-missing"}, 10*time.Minute, 24*time.Hour)
	require.NoError(t, err)
	require.False(t, ok, "expected non-nil requires the key to exist")
	missing, err := directory.GetSessionSnapshot(ctx, "sess-atomic-missing")
	require.NoError(t, err)
	require.Nil(t, missing, "a lost compare on an absent key must not write the snapshot")
}

// TestClusterRedis_DeleteSessionLeaseIfOwner drives the SessionLeaseOwnerDeleter
// Lua path directly against real Redis (review 2026-09-14 #14): a matching
// owner deletes the lease (and syncs the user index), a foreign owner and an
// absent lease delete nothing.
func TestClusterRedis_DeleteSessionLeaseIfOwner(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterAtomicWriteTestDB)
	ctx := context.Background()

	directory := redisbroker.NewSessionDirectory(redisCfg)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })

	deleter, ok := directory.(clusterpkg.SessionLeaseOwnerDeleter)
	require.True(t, ok, "the redis session directory must implement SessionLeaseOwnerDeleter")

	// Seed the lease through the production CAS (same JSON blob shape the Lua
	// script reads) and index a user membership that the delete must sync.
	lease := &clusterpkg.ClusterSessionLease{
		SessionID:     "sess-casdel",
		NodeID:        "node-a",
		IncarnationID: "1",
		UserID:        "user-1",
		LeaseVersion:  2,
	}
	ok, err := directory.CompareAndSwapSessionLease(ctx, nil, lease, 10*time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, directory.AddUserSession(ctx, lease.Namespace, lease.UserID, lease.SessionID, 10*time.Minute))

	// A foreign owner deletes nothing: node-b's resume CAS re-owned the lease
	// and the stale reader must not remove it.
	deleted, err := deleter.DeleteSessionLeaseIfOwner(ctx, "sess-casdel", "node-b", "1")
	require.NoError(t, err)
	require.False(t, deleted)
	stored, err := directory.GetSessionLease(ctx, "sess-casdel")
	require.NoError(t, err)
	require.NotNil(t, stored, "a foreign owner must not delete the lease")
	require.Equal(t, uint64(2), stored.LeaseVersion)

	// The exact owner deletes the lease and drops the user index membership.
	deleted, err = deleter.DeleteSessionLeaseIfOwner(ctx, "sess-casdel", "node-a", "1")
	require.NoError(t, err)
	require.True(t, deleted)
	stored, err = directory.GetSessionLease(ctx, "sess-casdel")
	require.NoError(t, err)
	require.Nil(t, stored, "the matching owner must delete the lease")
	sessions, err := directory.ListUserSessions(ctx, lease.Namespace, lease.UserID)
	require.NoError(t, err)
	require.Empty(t, sessions, "deleting the lease must sync the user index")

	// An absent lease deletes nothing.
	deleted, err = deleter.DeleteSessionLeaseIfOwner(ctx, "sess-casdel", "node-a", "1")
	require.NoError(t, err)
	require.False(t, deleted)
}

func TestClusterRedis_ProjectionRepairRestoresChannels(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterRedisIntegrationDB)
	ctx := context.Background()

	node := newClusterRedisTestNode(t, ctx, redisCfg, "node-a")
	transport := &integrationCapturingTransport{}
	client, _, err := runtime.NewClient(ctx, node, transport, shared.JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs("sess-repair", "user-repair", "client-repair")
	require.NoError(t, node.AddClient(client))

	channel := "cluster-repair-" + uuid.NewString()
	require.NoError(t, node.AddSubscription(ctx, channel, session.NewSubscriber(client, false)))

	require.Eventually(t, func() bool {
		channels, err := node.Channels(ctx)
		if err != nil {
			return false
		}
		for _, ch := range channels {
			if ch.Name == channel && ch.Subscribers == 1 {
				return true
			}
		}
		return false
	}, 5*time.Second, 50*time.Millisecond)

	redisClient := redis.NewClient(&redis.Options{Addr: redisCfg.Addr, Password: redisCfg.Password, DB: redisCfg.DB})
	t.Cleanup(func() { _ = redisClient.Close() })
	projectionKey := redisbroker.NewOptions(redisCfg).ClusterChannelPrefix + "owner:" + node.ClusterNodeID() + ":" + node.ClusterIncarnationID()
	require.NoError(t, redisClient.Del(ctx, projectionKey).Err())

	require.Eventually(t, func() bool {
		exists, err := redisClient.Exists(ctx, projectionKey).Result()
		if err != nil || exists == 0 {
			return false
		}
		channels, err := node.Channels(ctx)
		if err != nil {
			return false
		}
		for _, ch := range channels {
			if ch.Name == channel && ch.Subscribers == 1 {
				return true
			}
		}
		return false
	}, 5*time.Second, 50*time.Millisecond)
}

func TestClusterRedis_SurveyAggregatesAcrossNodes(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterRedisIntegrationDB)
	ctx := context.Background()

	nodeA := newClusterRedisTestNode(t, ctx, redisCfg, "node-a")
	nodeB := newClusterRedisTestNode(t, ctx, redisCfg, "node-b")

	transportA := &integrationCapturingTransport{}
	clientA, _, err := runtime.NewClient(ctx, nodeA, transportA, shared.JSONMarshaler{})
	require.NoError(t, err)
	clientA.ForceTestIDs("sess-survey-a", "user-survey-a", "client-survey-a")
	require.NoError(t, nodeA.AddClient(clientA))

	transportB := &integrationCapturingTransport{}
	clientB, _, err := runtime.NewClient(ctx, nodeB, transportB, shared.JSONMarshaler{})
	require.NoError(t, err)
	clientB.ForceTestIDs("sess-survey-b", "user-survey-b", "client-survey-b")
	require.NoError(t, nodeB.AddClient(clientB))

	channel := "cluster-survey-" + uuid.NewString()
	require.NoError(t, nodeA.AddSubscription(ctx, channel, session.NewSubscriber(clientA, false)))
	require.NoError(t, nodeB.AddSubscription(ctx, channel, session.NewSubscriber(clientB, false)))
	transportA.clearMessages()
	transportB.clearMessages()

	var (
		surveyResults []*survey.SurveyResult
		surveyAsked   int
		surveyErr     error
	)
	done := make(chan struct{})
	go func() {
		defer close(done)
		outcome, err := nodeA.Survey(ctx, channel, []byte("cluster survey"), 2*time.Second)
		if outcome != nil {
			surveyResults, surveyAsked = outcome.Results, outcome.Asked
		}
		surveyErr = err
	}()

	respondToSurvey(t, ctx, clientA, transportA, []byte("reply-a"))
	respondToSurvey(t, ctx, clientB, transportB, []byte("reply-b"))

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for cluster survey results")
	}

	require.NoError(t, surveyErr)
	require.Len(t, surveyResults, 2)
	// PRR-07: asked aggregates both nodes' sends across the cluster pipe.
	require.Equal(t, 2, surveyAsked, "asked must sum the per-node send counts")
	resultsBySession := make(map[string]*survey.SurveyResult, len(surveyResults))
	for _, result := range surveyResults {
		resultsBySession[result.SessionID] = result
	}
	require.Contains(t, resultsBySession, "sess-survey-a")
	require.Equal(t, "node-a", resultsBySession["sess-survey-a"].NodeID)
	require.Equal(t, []byte("reply-a"), resultsBySession["sess-survey-a"].Payload)
	require.Contains(t, resultsBySession, "sess-survey-b")
	require.Equal(t, "node-b", resultsBySession["sess-survey-b"].NodeID)
	require.Equal(t, []byte("reply-b"), resultsBySession["sess-survey-b"].Payload)
}

func respondToSurvey(t *testing.T, ctx context.Context, client *session.Client, transport *integrationCapturingTransport, payload []byte) {
	t.Helper()

	var surveyRequest *clientpb.SurveyRequest
	require.Eventually(t, func() bool {
		message := transport.getLastMessage()
		if len(message) == 0 {
			return false
		}
		outbound := &clientpb.OutboundMessage{}
		if err := (shared.JSONMarshaler{}).Unmarshal(message, outbound); err != nil {
			return false
		}
		surveyRequest = outbound.GetSurveyRequest()
		return surveyRequest != nil
	}, 5*time.Second, 25*time.Millisecond)

	// Reply to the survey using the outbound SurveyRequest.request_id; the
	// inbound SurveyRequest echo is gone since PR-07.
	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "reply-" + client.SessionID(),
		Envelope: &clientpb.InboundMessage_SurveyReply{
			SurveyReply: &clientpb.SurveyReply{
				RequestId: surveyRequest.RequestId,
				Payload: &sharedpb.Payload{
					Data: &sharedpb.Payload_Binary{Binary: payload},
				},
			},
		},
	}))
}

func requireClusterRedis(t *testing.T, db int) config.RedisConfig {
	t.Helper()

	redisAddr := os.Getenv("MESSAGELOOP_TEST_REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "127.0.0.1:6379"
	}
	redisPassword := os.Getenv("MESSAGELOOP_TEST_REDIS_PASSWORD")
	if redisPassword == "" {
		redisPassword = os.Getenv("REDIS_PASSWORD")
	}

	redisCfg := config.RedisConfig{
		Addr:         redisAddr,
		Password:     redisPassword,
		DB:           db,
		DialTimeout:  "2s",
		ReadTimeout:  "2s",
		WriteTimeout: "2s",
	}
	client := redis.NewClient(&redis.Options{
		Addr:     redisCfg.Addr,
		Password: redisCfg.Password,
		DB:       redisCfg.DB,
		// Fast absence detection: with the default retry policy a local
		// connection-refused burns ~1.7s of backoff before the suite can skip.
		DialTimeout: 200 * time.Millisecond,
		MaxRetries:  -1,
	})
	t.Cleanup(func() { _ = client.Close() })

	pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		redistest.SkipOrFatal(t, "cluster integration tests", err)
	}
	require.NoError(t, client.FlushDB(pingCtx).Err())
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_ = client.FlushDB(cleanupCtx).Err()
	})
	return redisCfg
}

// newClusterRedisTestNodeWithConfig builds a Redis-backed cluster node with
// a caller-supplied server config (policy/ACL overrides for client survey).
// The variadic mutators adjust the repairer config (S1M-11 death-cleanup
// windows and lease TTL) without touching the standard call sites.
func newClusterRedisTestNodeWithConfig(t *testing.T, parent context.Context, redisCfg config.RedisConfig, nodeID string, cfg *config.Server, repairerMutators ...func(*runtime.ClusterRepairerConfig)) *runtime.Node {
	t.Helper()

	node := runtime.NewNode(cfg)
	node.SetBroker(redisbroker.New(redisCfg))
	node.SetPresenceStore(redisbroker.NewPresenceStore(redisCfg))

	// The redis session directory allocates the node epoch (KD-K27); the
	// first NewCluster only exists to resolve the incarnation used to wire
	// the bus / lease manager below.
	clusterDeps := runtime.ClusterDependencies{}
	clusterDeps.SessionDirectory = redisbroker.NewSessionDirectory(redisCfg)

	cluster, err := runtime.NewCluster(clusterpkg.ClusterOptions{Enabled: true, NodeID: nodeID, Backend: "redis"}, runtime.ClusterDependencies{
		SessionDirectory: clusterDeps.SessionDirectory,
	})
	require.NoError(t, err)

	clusterDeps.CommandBus = redisbroker.NewClusterCommandBus(redisCfg, cluster.NodeID(), cluster.IncarnationID(), testClusterHMACKey)
	clusterDeps.QueryStore = redisbroker.NewClusterQueryStore(redisCfg, cluster.NodeID(), cluster.IncarnationID())
	clusterDeps.NodeLeaseManager = runtime.NewClusterNodeLeaseManager(clusterDeps.SessionDirectory, runtime.ClusterNodeLeaseManagerConfig{
		NodeID:        cluster.NodeID(),
		IncarnationID: cluster.IncarnationID(),
	})
	repairerConfig := runtime.ClusterRepairerConfig{Interval: 200 * time.Millisecond, MembershipInterval: 200 * time.Millisecond}
	for _, mutate := range repairerMutators {
		mutate(&repairerConfig)
	}
	clusterDeps.Repairer = runtime.NewClusterRepairer(node, clusterDeps.SessionDirectory, clusterDeps.QueryStore, repairerConfig)
	clusterDeps.CommandBus.SetHandler(node.ClusterCommandHandler())

	cluster, err = runtime.NewCluster(clusterpkg.ClusterOptions{
		Enabled:       true,
		NodeID:        cluster.NodeID(),
		Backend:       cluster.Backend(),
		IncarnationID: cluster.IncarnationID(),
	}, clusterDeps)
	require.NoError(t, err)
	node.SetCluster(cluster)

	ctx, cancel := context.WithCancel(parent)
	t.Cleanup(func() {
		cancel()
		node.Shutdown()
	})
	require.NoError(t, node.Run(ctx))
	return node
}

func newClusterRedisTestNode(t *testing.T, parent context.Context, redisCfg config.RedisConfig, nodeID string) *runtime.Node {
	t.Helper()

	// Cluster test nodes require authentication: session takeover/resume is
	// only allowed for authenticated connects (see Task 9).
	return newClusterRedisTestNodeWithConfig(t, parent, redisCfg, nodeID, &config.Server{RequireAuth: true})
}

// Task 11b: Node.Run must not return before the Redis broker signals ready.
func TestClusterRedis_NodeRun_WaitsForBrokerReady(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterRedisIntegrationDB)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	node := runtime.NewNode(nil)
	node.SetBroker(redisbroker.New(redisCfg))

	done := make(chan error, 1)
	go func() { done <- node.Run(ctx) }()

	ready, ok := node.Broker().(interface{ Ready() <-chan struct{} })
	require.True(t, ok, "redis broker must implement Ready")

	// Invariant: Run must never return before Ready closes.
	select {
	case <-ready.Ready():
	case err := <-done:
		select {
		case <-ready.Ready():
		default:
			t.Fatalf("Node.Run returned before broker ready: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("broker never became ready")
	}

	// Once ready, Run returns promptly.
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Node.Run did not return after broker ready")
	}
}

// integrationPresenceEventsOf decodes every presence_event envelope captured
// by the transport (publications and acks are ignored).
func integrationPresenceEventsOf(transport *integrationCapturingTransport) []*clientpb.PresenceEvent {
	transport.mu.Lock()
	messages := append([][]byte(nil), transport.messages...)
	transport.mu.Unlock()

	var events []*clientpb.PresenceEvent
	for _, data := range messages {
		var out clientpb.OutboundMessage
		if err := (runtime.JSONMarshaler{}).Unmarshal(data, &out); err != nil {
			continue
		}
		if evt := out.GetPresenceEvent(); evt != nil {
			events = append(events, evt)
		}
	}
	return events
}

// integrationPublicationCount counts publication envelopes on the transport.
func integrationPublicationCount(transport *integrationCapturingTransport) int {
	transport.mu.Lock()
	messages := append([][]byte(nil), transport.messages...)
	transport.mu.Unlock()

	count := 0
	for _, data := range messages {
		var out clientpb.OutboundMessage
		if err := (runtime.JSONMarshaler{}).Unmarshal(data, &out); err != nil {
			continue
		}
		if out.GetPublication() != nil {
			count++
		}
	}
	return count
}

// TestPresence_OccupancyAcrossRedisExactlyOne proves cross-node occupancy
// (B2) over the shared Redis broker with no double delivery: A (node 1) and
// C (node 2) are subscribed to the same exact channel, B joins on node 1. A
// and C each receive exactly one join for B; B receives no self-join. The
// cluster control plane is deliberately OFF — occupancy emit only needs the
// Redis pub/sub pipe.
func TestPresence_OccupancyAcrossRedisExactlyOne(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterRedisIntegrationDB)
	ctx := context.Background()

	newNode := func() *runtime.Node {
		node := runtime.NewNode(nil)
		node.SetBroker(redisbroker.New(redisCfg))
		node.SetPresenceStore(redisbroker.NewPresenceStore(redisCfg))
		nodeCtx, cancel := context.WithCancel(ctx)
		t.Cleanup(func() { cancel(); node.Shutdown() })
		require.NoError(t, node.Run(nodeCtx))
		return node
	}
	node1 := newNode()
	node2 := newNode()

	const ch = "emit.redis.ch"
	connectAndSubscribeIntegration := func(t *testing.T, node *runtime.Node, clientID string) (*session.Client, *integrationCapturingTransport) {
		t.Helper()
		transport := &integrationCapturingTransport{}
		client, _, err := runtime.NewClient(ctx, node, transport, shared.JSONMarshaler{})
		require.NoError(t, err)
		require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
			Id:       "connect-" + clientID,
			Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{Version: "2.0.0", ClientId: clientID}},
		}))
		require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
			Id: "subscribe-" + clientID,
			Envelope: &clientpb.InboundMessage_Subscribe{
				Subscribe: &clientpb.Subscribe{Subscriptions: []*clientpb.Subscription{{Channel: ch}}},
			},
		}))
		return client, transport
	}

	_, transportA := connectAndSubscribeIntegration(t, node1, "client-a")
	_, transportC := connectAndSubscribeIntegration(t, node2, "client-c")

	// C's join is delivered to A asynchronously over Redis: wait for it, then
	// reset both transports so only B's join counts from here on.
	require.Eventually(t, func() bool {
		return len(integrationPresenceEventsOf(transportA)) == 1
	}, 5*time.Second, 25*time.Millisecond, "A must receive C's join")
	transportA.clearMessages()
	transportC.clearMessages()

	clientB, transportB := connectAndSubscribeIntegration(t, node1, "client-b")

	require.Eventually(t, func() bool {
		events := integrationPresenceEventsOf(transportA)
		return len(events) == 1 && events[0].GetInfo().GetSessionId() == clientB.SessionID()
	}, 5*time.Second, 25*time.Millisecond, "A must receive exactly one join for B")
	require.Eventually(t, func() bool {
		events := integrationPresenceEventsOf(transportC)
		return len(events) == 1 && events[0].GetInfo().GetSessionId() == clientB.SessionID()
	}, 5*time.Second, 25*time.Millisecond, "C must receive exactly one join for B")

	// No second delivery may land afterwards (a stacked/duplicated path
	// would append a second join to either transport).
	require.Never(t, func() bool {
		return len(integrationPresenceEventsOf(transportA)) != 1 || len(integrationPresenceEventsOf(transportC)) != 1
	}, 300*time.Millisecond, 50*time.Millisecond,
		"a stacked local+bus path would deliver a second join to A or C")
	require.Empty(t, integrationPresenceEventsOf(transportB),
		"the joiner must not receive its own join")
	require.Zero(t, integrationPublicationCount(transportA),
		"occupancy frames must never become publications")
}

// TestAPI_DisconnectUsersAcrossNodes verifies PR-06 cross-node: user U has
// one session on nodeA and one on nodeB; an admin Disconnect with
// users=[U] resolves both through the Redis user index and disconnects both.
func TestAPI_DisconnectUsersAcrossNodes(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterRedisIntegrationDB)
	ctx := context.Background()

	nodeA := newClusterRedisTestNode(t, ctx, redisCfg, "node-a")
	nodeB := newClusterRedisTestNode(t, ctx, redisCfg, "node-b")

	const userID = "cross-node-user"

	transportA := &integrationCapturingTransport{}
	clientA, _, err := runtime.NewClient(ctx, nodeA, transportA, shared.JSONMarshaler{})
	require.NoError(t, err)
	clientA.ForceTestIDs("sess-user-a", userID, "client-a")
	clientA.SetNamespaceForTest(clusterIntegrationNamespace)
	require.NoError(t, nodeA.AddClient(clientA))

	transportB := &integrationCapturingTransport{}
	clientB, _, err := runtime.NewClient(ctx, nodeB, transportB, shared.JSONMarshaler{})
	require.NoError(t, err)
	clientB.ForceTestIDs("sess-user-b", userID, "client-b")
	clientB.SetNamespaceForTest(clusterIntegrationNamespace)
	require.NoError(t, nodeB.AddClient(clientB))

	// Both sessions must be visible in the Redis user index (written by the
	// AddClient lease sync).
	directory := redisbroker.NewSessionDirectory(redisCfg)
	defer func() { _ = directory.Shutdown(ctx) }()
	require.Eventually(t, func() bool {
		ids, err := directory.ListUserSessions(ctx, clusterIntegrationNamespace, userID)
		if err != nil {
			return false
		}
		return len(ids) == 2
	}, 5*time.Second, 50*time.Millisecond)

	// Admin Disconnect with users=[U] from nodeA: the remote session is
	// resolved via the index + lease, then routed through the command bus.
	// The handler requires a verified identity in the request context (the
	// admin interceptor normally provides one); this test drives the handler
	// directly, so it injects the static superadmin identity itself.
	handler := serverapi.NewAPIServiceHandler(nodeA)
	ctx = serverapi.WithAPIIdentity(ctx, authz.APIIdentity{
		KeyID:      "static-token",
		Namespaces: []string{"*"},
		Caps:       nodeA.APICapabilities(),
	})
	resp, err := handler.Disconnect(ctx, &serverv2.DisconnectRequest{
		Namespace: clusterIntegrationNamespace,
		Users:     []string{userID},
		// 3503 is the built-in code reserved for Server-API-requested force
		// disconnects (PRR-07 validates code to 0/3000/3500-3516).
		Code:   3503,
		Reason: "cross-node user disconnect",
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Len(t, resp.GetResults(), 2, "results must be keyed per session")
	require.True(t, resp.GetResults()[clientA.SessionID()], "nodeA session must be disconnected")
	require.True(t, resp.GetResults()[clientB.SessionID()], "nodeB session must be disconnected")
	require.Eventually(t, func() bool {
		return transportA.isClosed() && transportB.isClosed()
	}, 5*time.Second, 50*time.Millisecond)

	// The user index is cleaned up by the lease delete on close.
	require.Eventually(t, func() bool {
		ids, err := directory.ListUserSessions(ctx, clusterIntegrationNamespace, userID)
		if err != nil {
			return false
		}
		return len(ids) == 0
	}, 5*time.Second, 50*time.Millisecond)
}

// TestClusterRedis_CrossUserResumeDeniedKeepsIndex pins the ownership rule
// on the real Redis directory: a resume whose authenticated user differs from
// the lease owner is refused (DisconnectInvalidToken) before any lease claim,
// so the user index keeps the original membership and the old session stays
// attached. (This replaces the pre-S1 behavior where the resume migrated the
// index to the new user — the session id is not a cross-user capability.)
func TestClusterRedis_CrossUserResumeDeniedKeepsIndex(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterRedisIntegrationDB)
	ctx := context.Background()

	nodeA := newClusterRedisTestNode(t, ctx, redisCfg, "node-a")
	nodeB := newClusterRedisTestNode(t, ctx, redisCfg, "node-b")
	authOld := &integrationAuthProxy{userID: "user-old"}
	authNew := &integrationAuthProxy{userID: "user-new"}
	require.NoError(t, nodeA.AddProxy(authOld, "", session.SystemMethodAuthenticate))
	require.NoError(t, nodeB.AddProxy(authNew, "", session.SystemMethodAuthenticate))

	oldTransport := &integrationCapturingTransport{}
	oldClient, _, err := runtime.NewClient(ctx, nodeA, oldTransport, shared.JSONMarshaler{})
	require.NoError(t, err)
	connectMsg := &clientpb.InboundMessage{
		Id: "connect-old",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{Version: "2.0.0", ClientId: "client-old", Token: "token"},
		},
	}
	require.NoError(t, oldClient.HandleMessage(ctx, connectMsg))
	oldSessionID := oldClient.SessionID()
	require.NotEmpty(t, oldSessionID)
	require.Equal(t, "user-old", oldClient.UserID())

	directory := redisbroker.NewSessionDirectory(redisCfg)
	defer func() { _ = directory.Shutdown(ctx) }()
	require.Eventually(t, func() bool {
		ids, err := directory.ListUserSessions(ctx, clusterIntegrationNamespace, "user-old")
		return err == nil && len(ids) == 1
	}, 5*time.Second, 50*time.Millisecond)

	// Resume on nodeB with a different authenticated user: the takeover is
	// denied before the lease claim — the connection is closed with the
	// invalid-token code and neither the lease nor the index moves.
	newTransport := &integrationCapturingTransport{}
	newClient, _, err := runtime.NewClient(ctx, nodeB, newTransport, shared.JSONMarshaler{})
	require.NoError(t, err)
	resumeMsg := &clientpb.InboundMessage{
		Id: "connect-new",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{Version: "2.0.0", ClientId: "client-new", Token: "token", SessionId: oldSessionID},
		},
	}
	require.NoError(t, newClient.HandleMessage(ctx, resumeMsg))
	require.True(t, newTransport.isClosed(), "the cross-user resume connection must be closed")
	require.Equal(t, protocol.DisconnectInvalidToken.Code, newTransport.getCloseReason().Code)

	// The lease and the user index still belong to user-old, and the old
	// session keeps serving on nodeA.
	lease, err := directory.GetSessionLease(ctx, oldSessionID)
	require.NoError(t, err)
	require.NotNil(t, lease)
	require.Equal(t, "user-old", lease.UserID)
	require.False(t, oldTransport.isClosed(), "the owner's session must stay attached")

	ids, err := directory.ListUserSessions(ctx, clusterIntegrationNamespace, "user-old")
	require.NoError(t, err)
	require.Len(t, ids, 1)
	ids, err = directory.ListUserSessions(ctx, clusterIntegrationNamespace, "user-new")
	require.NoError(t, err)
	require.Empty(t, ids)
}

// TestClusterRedis_ExpandUserSessionsUsesBatchLeases pins the S1M-03 batch
// expansion end to end on the Redis directory: the user index resolves to
// leases with ONE MGET (the directory implements the optional
// SessionLeaseBatchGetter), and the expansion keeps the per-lease filter
// semantics — only sessions whose stored lease still carries the requested
// (namespace, user) identity survive.
func TestClusterRedis_ExpandUserSessionsUsesBatchLeases(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterRedisIntegrationDB)
	ctx := context.Background()

	directory := redisbroker.NewSessionDirectory(redisCfg)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })
	batch, ok := directory.(clusterpkg.SessionLeaseBatchGetter)
	require.True(t, ok, "the redis directory must implement SessionLeaseBatchGetter")

	lease := func(sid, userID, namespace string) *clusterpkg.ClusterSessionLease {
		return &clusterpkg.ClusterSessionLease{
			SessionID:     sid,
			NodeID:        "node-expand",
			IncarnationID: "inc-expand",
			UserID:        userID,
			Namespace:     namespace,
			LeaseVersion:  1,
		}
	}
	for _, l := range []*clusterpkg.ClusterSessionLease{
		lease("sess-expand-1", "user-u", clusterIntegrationNamespace),
		lease("sess-expand-2", "user-u", clusterIntegrationNamespace),
		lease("sess-expand-foreign-user", "user-x", clusterIntegrationNamespace),
		lease("sess-expand-foreign-ns", "user-u", "other"),
	} {
		won, err := directory.CompareAndSwapSessionLease(ctx, nil, l, time.Minute)
		require.NoError(t, err)
		require.True(t, won)
	}
	// A stale index member whose lease is gone must not leak into the batch
	// read (the MGET answers nil for it).
	require.NoError(t, directory.AddUserSession(ctx, clusterIntegrationNamespace, "user-u", "sess-expand-stale", time.Minute))
	for _, sid := range []string{"sess-expand-1", "sess-expand-2", "sess-expand-foreign-user", "sess-expand-foreign-ns"} {
		require.NoError(t, directory.AddUserSession(ctx, clusterIntegrationNamespace, "user-u", sid, time.Minute))
	}

	// The batch read itself: positionally aligned, missing lease nil.
	ids, err := directory.ListUserSessions(ctx, clusterIntegrationNamespace, "user-u")
	require.NoError(t, err)
	require.Len(t, ids, 5)
	leases, err := batch.GetSessionLeases(ctx, ids)
	require.NoError(t, err)
	require.Len(t, leases, len(ids))
	for i, sid := range ids {
		if sid == "sess-expand-stale" {
			require.Nil(t, leases[i], "the expired member's lease must read as absent")
			continue
		}
		require.NotNil(t, leases[i])
		require.Equal(t, sid, leases[i].SessionID)
	}

	// The expansion through the node wires the same directory and applies the
	// identity filter: the foreign-user and foreign-namespace leases are
	// rejected, the two owned sessions survive.
	node := runtime.NewNode(nil)
	clusterRuntime, err := runtime.NewCluster(clusterpkg.ClusterOptions{
		Enabled: true,
		NodeID:  "node-expand",
		Backend: "redis",
	}, runtime.ClusterDependencies{SessionDirectory: directory})
	require.NoError(t, err)
	node.SetCluster(clusterRuntime)

	expanded := node.ExpandUserSessions(ctx, clusterIntegrationNamespace, "user-u")
	require.Equal(t, []string{"sess-expand-1", "sess-expand-2"}, expanded)
}

// clusterClaimReleaseCutoverDB isolates the S1M-10 caller-cutover test on a
// DB of its own: other suites (e.g. the redisbroker batch tests) flush their
// DBs at setup/cleanup, and cross-package test binaries run in parallel, so
// sharing a DB would race a mid-test flush. The owner/user keys are
// additionally namespaced by a dedicated node identity.
const clusterClaimReleaseCutoverDB = 9

// TestClusterRedis_ClaimReleaseCallerCutover drives the S1M-10 caller
// semantics against the real scripts (design §3.2 注册/注销): AddClient
// registers through the one-round-trip claim (lease without a PX, snapshot,
// owner-set join and user-index entry in one pipeline), and the close path
// releases everything (lease, snapshot, owner-set member, user-set member)
// in one owner-exact round trip.
func TestClusterRedis_ClaimReleaseCallerCutover(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterClaimReleaseCutoverDB)
	ctx := context.Background()

	directory := redisbroker.NewSessionDirectory(redisCfg)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })

	nodeID, incarnationID := "node-s1m10", "inc-s1m10"
	node := newPhaseAClusterNode(t, nodeID, incarnationID, directory, nil)

	client, _, err := runtime.NewClient(ctx, node, simNoopTransport{}, runtime.JSONMarshaler{})
	require.NoError(t, err)
	const sessionID = "sess-s1m10-cutover"
	client.ForceTestIDs(sessionID, "user-s1m10", "client-s1m10")

	require.NoError(t, node.AddClient(client))

	opts := redisbroker.NewOptions(redisCfg)
	redisClient := redis.NewClient(&redis.Options{Addr: redisCfg.Addr, Password: redisCfg.Password, DB: redisCfg.DB})
	t.Cleanup(func() { _ = redisClient.Close() })

	ownerKey := opts.ClusterPrefix + "owner:" + nodeID + ":" + incarnationID + ":sessions"
	userKey := opts.ClusterPrefix + "user:sessions::user-s1m10"
	leaseKey := opts.ClusterSessionLeasePrefix + sessionID
	snapshotKey := opts.ClusterSessionSnapshotPrefix + sessionID

	// Claim: one round trip wrote lease + snapshot and joined both sets.
	ownerMembers, err := redisClient.SMembers(ctx, ownerKey).Result()
	require.NoError(t, err)
	require.Contains(t, ownerMembers, sessionID, "the claim must join the owner set")
	userMembers, err := redisClient.SMembers(ctx, userKey).Result()
	require.NoError(t, err)
	require.Contains(t, userMembers, sessionID, "the claim must join the user index (same pipeline)")
	leaseTTL, err := redisClient.PTTL(ctx, leaseKey).Result()
	require.NoError(t, err)
	require.Equal(t, time.Duration(-1), leaseTTL, "session leases are TTL-less (S1M-10)")

	stored, err := directory.GetSessionLease(ctx, sessionID)
	require.NoError(t, err)
	require.NotNil(t, stored)
	require.Equal(t, nodeID, stored.NodeID)
	require.Equal(t, client.SnapshotIdentity().LeaseVersion, stored.LeaseVersion,
		"the session must adopt the epoch the claim granted")

	// Close: the owner-exact release deletes lease, snapshot, offsets and
	// both set members in one round trip.
	require.NoError(t, client.Close(protocol.Disconnect{}))

	require.Zero(t, mustRedisExists(t, redisClient, ctx, leaseKey), "the release deletes the lease")
	require.Zero(t, mustRedisExists(t, redisClient, ctx, snapshotKey), "the release deletes the snapshot")
	ownerMembers, err = redisClient.SMembers(ctx, ownerKey).Result()
	require.NoError(t, err)
	require.Empty(t, ownerMembers, "the release SREMs the owner-set member")
	userMembers, err = redisClient.SMembers(ctx, userKey).Result()
	require.NoError(t, err)
	require.Empty(t, userMembers, "the release SREMs the user-index member")
}

func mustRedisExists(t *testing.T, client *redis.Client, ctx context.Context, key string) int64 {
	t.Helper()
	n, err := client.Exists(ctx, key).Result()
	require.NoError(t, err)
	return n
}

// clusterDeathCleanupTestDB isolates the S1M-11 three-phase death-cleanup
// integration scenario from the other Redis-backed suites (10 scripts, 11
// publish bench, 12 command bus, 13 takeover race, 14 phase-A/atomic, 15
// cluster integration); the stock server exposes 16 databases, so the free
// range below 9 is used.
const clusterDeathCleanupTestDB = 8

// TestClusterRedis_DeadNodeThreePhaseCleanup drives the full three-phase
// death cleanup over real Redis (S1M-11 §6 integration): a real node's
// renewals stop (process death) and its node lease vanishes; the surviving
// node's executor records T0 (no deletion — the resumed client inside the
// presence grace produces no synthetic leave), releases the unresumed
// session at T0+resume_window (presence removed + synthetic leave observed,
// user index synced) and finalizes the record and the owner set. Phase
// idempotency: beats after the finalize change nothing.
func TestClusterRedis_DeadNodeThreePhaseCleanup(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterDeathCleanupTestDB)
	parent := context.Background()
	const (
		grace   = 2 * time.Second
		window  = 3 * time.Second
		nodeAID = "death-a"
		nodeBID = "death-b"
	)

	deathCtx, cancelDeath := context.WithCancel(parent)
	defer cancelDeath()
	// node-a runs with the standard beat period; node-b drives the cleanup
	// with sim-scale grace/window so the three phases land inside the test.
	nodeA := newClusterRedisTestNodeWithConfig(t, deathCtx, redisCfg, nodeAID, &config.Server{RequireAuth: true})
	nodeB := newClusterRedisTestNodeWithConfig(t, parent, redisCfg, nodeBID, &config.Server{RequireAuth: true},
		func(cfg *runtime.ClusterRepairerConfig) {
			cfg.PresenceGrace = grace
			cfg.CleanupResumeWindow = window
		})
	require.NoError(t, nodeA.AddProxy(&takeoverAuthProxy{userID: "race-user"}, "", session.SystemMethodAuthenticate))
	require.NoError(t, nodeB.AddProxy(&takeoverAuthProxy{userID: "race-user"}, "", session.SystemMethodAuthenticate))

	admin := redis.NewClient(&redis.Options{Addr: redisCfg.Addr, Password: redisCfg.Password, DB: redisCfg.DB})
	t.Cleanup(func() { _ = admin.Close() })
	nodePrefix := redisbroker.NewOptions(redisCfg).ClusterNodePrefix
	leaseKeyA := nodePrefix + nodeAID + ":" + nodeA.ClusterIncarnationID()
	cleanupKey := redisbroker.NewOptions(redisCfg).ClusterPrefix + "cleanup:" + nodeAID + ":" + nodeA.ClusterIncarnationID()
	ownerSetA := redisbroker.NewOptions(redisCfg).ClusterPrefix + "owner:" + nodeAID + ":" + nodeA.ClusterIncarnationID() + ":sessions"

	channel := takeoverRaceNamespace + ":death-room"
	goneChannel := takeoverRaceNamespace + ":death-gone"

	// The doomed session (never resumes) and the resuming session, both on
	// node-a; an observer on node-b watches both channels' presence.
	goneTransport := newTakeoverTransport(false)
	goneClient, closeGone := connectRaceClient(t, parent, nodeA, goneTransport, runtime.JSONMarshaler{}, "", "death-gone")
	defer func() { _ = closeGone() }()
	subscribeRaceClient(t, parent, goneClient, goneChannel)

	resumeTransport := newTakeoverTransport(false)
	resumeClient, closeResume := connectRaceClient(t, parent, nodeA, resumeTransport, runtime.JSONMarshaler{}, "", "death-resume")
	defer func() { _ = closeResume() }()
	resumeSessionID := resumeClient.SessionID()
	subscribeRaceClient(t, parent, resumeClient, channel)

	obsTransport := newTakeoverTransport(false)
	obsClient, closeObs := connectRaceClient(t, parent, nodeB, obsTransport, runtime.JSONMarshaler{}, "", "death-obs")
	defer func() { _ = closeObs() }()
	subscribeRaceClient(t, parent, obsClient, channel)
	subscribeRaceClient(t, parent, obsClient, goneChannel)

	// Both sessions are registered with node-a's fencing.
	require.Eventually(t, func() bool {
		lease, err := nodeB.SessionDirectory().GetSessionLease(parent, resumeSessionID)
		return err == nil && lease != nil && lease.NodeID == nodeAID
	}, 5*time.Second, 20*time.Millisecond, "the doomed sessions must be registered on node-a")
	ownerMembers, err := admin.SMembers(parent, ownerSetA).Result()
	require.NoError(t, err)
	require.Contains(t, ownerMembers, resumeSessionID)
	require.Contains(t, ownerMembers, goneClient.SessionID())

	// --- node-a dies: renewals stop, the lease key is gone ---
	cancelDeath()
	require.NoError(t, admin.Del(parent, leaseKeyA).Err())

	// --- T0 + resume inside the presence grace: no synthetic leave ---
	_, closeResumed := connectRaceClientWithRecovery(t, parent, nodeB, newTakeoverTransport(false),
		runtime.JSONMarshaler{}, resumeSessionID, "death-resume2", "")
	defer func() { _ = closeResumed() }()
	requireLeaseOnNode(t, parent, nodeB, resumeSessionID, nodeBID, "the session must resume on node-b inside the grace")

	// --- T0 + presence_grace: the unresumed session's presence is removed
	// with a synthetic leave; the resumed session is skipped owner-exactly ---
	require.Eventually(t, func() bool {
		for _, data := range obsTransport.messagesSnapshot() {
			outbound := &clientpb.OutboundMessage{}
			if (runtime.JSONMarshaler{}).Unmarshal(data, outbound) != nil {
				continue
			}
			event := outbound.GetPresenceEvent()
			if event != nil && event.GetInfo().GetSessionId() == goneClient.SessionID() &&
				event.GetAction() == runtime.PresenceActionLeave {
				return true
			}
		}
		return false
	}, 10*time.Second, 50*time.Millisecond, "the unresumed session must produce a synthetic leave after the grace")

	// The resumed session never produces a leave (owner-exact skip) and its
	// presence stays.
	for _, data := range obsTransport.messagesSnapshot() {
		outbound := &clientpb.OutboundMessage{}
		if (runtime.JSONMarshaler{}).Unmarshal(data, outbound) != nil {
			continue
		}
		event := outbound.GetPresenceEvent()
		if event != nil && event.GetInfo().GetSessionId() == resumeSessionID {
			require.NotEqual(t, runtime.PresenceActionLeave, event.GetAction(),
				"the resumed session must not observe a synthetic leave")
		}
	}
	present, err := nodeB.Presence(parent, channel)
	require.NoError(t, err)
	require.Contains(t, present, resumeSessionID, "the resumed session's presence must survive the grace")
	require.NotContains(t, present, goneClient.SessionID(), "the unresumed session's presence must be removed")

	// --- T0 + resume_window: the unresumed session is released whole; the
	// owner set and the cleanup record are finalized away; the resumed
	// session's fencing stays intact ---
	require.Eventually(t, func() bool {
		lease, err := nodeB.SessionDirectory().GetSessionLease(parent, goneClient.SessionID())
		return err == nil && lease == nil
	}, 10*time.Second, 50*time.Millisecond,
		"the unresumed session must be released at T0+resume_window")
	require.Eventually(t, func() bool {
		members, err := admin.SMembers(parent, ownerSetA).Result()
		if err != nil {
			return false
		}
		return len(members) == 0
	}, 10*time.Second, 50*time.Millisecond, "node-a's owner set must be drained")
	require.Eventually(t, func() bool {
		return mustRedisExists(t, admin, parent, cleanupKey) == 0
	}, 10*time.Second, 50*time.Millisecond, "the cleanup record must be finalized away")

	resumedLease, err := nodeB.SessionDirectory().GetSessionLease(parent, resumeSessionID)
	require.NoError(t, err)
	require.NotNil(t, resumedLease, "the resumed session's fencing must survive the cleanup")
	require.Equal(t, nodeBID, resumedLease.NodeID)
	_, err = admin.SMembers(parent, ownerSetA).Result()
	require.NoError(t, err)

	// The user index entries of the released session are gone.
	userEntries, err := nodeB.SessionDirectory().ListUserSessions(parent, takeoverRaceNamespace, "race-user")
	require.NoError(t, err)
	require.NotContains(t, userEntries, goneClient.SessionID(),
		"the release must sync the user index")
	require.Contains(t, userEntries, resumeSessionID, "the resumed session's index entry must stay")

	// --- Phase idempotency: further membership beats change nothing ---
	require.Eventually(t, func() bool {
		return mustRedisExists(t, admin, parent, cleanupKey) == 0
	}, 5*time.Second, 50*time.Millisecond)
	requireLeaseOnNode(t, parent, nodeB, resumeSessionID, nodeBID, "the resumed fencing is untouched after finalize")
	presentAfter, err := nodeB.Presence(parent, channel)
	require.NoError(t, err)
	require.Contains(t, presentAfter, resumeSessionID)
	require.NotContains(t, presentAfter, goneClient.SessionID())
}

// requireLeaseOnNode polls the directory until sessionID's lease names
// (nodeID, incarnationID of node).
func requireLeaseOnNode(t *testing.T, ctx context.Context, node *runtime.Node, sessionID, nodeID, message string) {
	t.Helper()
	require.Eventually(t, func() bool {
		lease, err := node.SessionDirectory().GetSessionLease(ctx, sessionID)
		return err == nil && lease != nil && lease.NodeID == nodeID
	}, 10*time.Second, 20*time.Millisecond, message)
}

// integrationPresenceBatchesOf decodes every presence_batch envelope captured
// by the transport (S1M-22).
func integrationPresenceBatchesOf(transport *integrationCapturingTransport) []*clientpb.PresenceBatch {
	transport.mu.Lock()
	messages := append([][]byte(nil), transport.messages...)
	transport.mu.Unlock()

	var frames []*clientpb.PresenceBatch
	for _, data := range messages {
		var out clientpb.OutboundMessage
		if err := (runtime.JSONMarshaler{}).Unmarshal(data, &out); err != nil {
			continue
		}
		if batch := out.GetPresenceBatch(); batch != nil {
			frames = append(frames, batch)
		}
	}
	return frames
}

// TestPresenceBatching_RedisJoinStorm (S1M-22, design §3.4:354): presence
// batching over the Redis-backed LiveBus. A controlled join storm on one
// channel — the observer receives one presence_batch frame per flush window
// instead of one presence_event frame per join, so its frame count stays at
// or below the joiner count (the window's reciprocal arithmetic), every join
// arrives exactly once, and the frames carry strictly increasing occupancy
// generations. Per-event presence frames must disappear entirely on the
// batched channel.
func TestPresenceBatching_RedisJoinStorm(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterRedisIntegrationDB)
	ctx := context.Background()

	node := runtime.NewNode(&config.Server{
		PresenceBatching: &config.PresenceBatchingConfig{MaxDelay: "150ms"},
	})
	node.SetBroker(redisbroker.New(redisCfg))
	node.SetPresenceStore(redisbroker.NewPresenceStore(redisCfg))
	nodeCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(func() { cancel(); node.Shutdown() })
	require.NoError(t, node.Run(nodeCtx))

	const ch = "storm.batched.ch"
	connect := func(t *testing.T, clientID string) (*session.Client, *integrationCapturingTransport) {
		t.Helper()
		transport := &integrationCapturingTransport{}
		client, _, err := runtime.NewClient(ctx, node, transport, shared.JSONMarshaler{})
		require.NoError(t, err)
		require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
			Id:       "connect-" + clientID,
			Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{Version: "2.0.0", ClientId: clientID}},
		}))
		require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
			Id: "subscribe-" + clientID,
			Envelope: &clientpb.InboundMessage_Subscribe{
				Subscribe: &clientpb.Subscribe{Subscriptions: []*clientpb.Subscription{{Channel: ch}}},
			},
		}))
		return client, transport
	}

	// The observer's own join flushes to a batch whose only recipient is the
	// subject itself — the rebuilt subset is empty, so nothing arrives; no
	// wait-and-reset is needed before the storm.
	_, observerTransport := connect(t, "observer")

	const joiners = 5
	var joinerSessions []string
	for i := 0; i < joiners; i++ {
		client, _ := connect(t, fmt.Sprintf("joiner-%d", i))
		joinerSessions = append(joinerSessions, client.SessionID())
	}

	// Every join must arrive exactly once, inside batch frames only.
	require.Eventually(t, func() bool {
		frames := integrationPresenceBatchesOf(observerTransport)
		total := 0
		for _, frame := range frames {
			total += len(frame.GetEvents())
		}
		return total == joiners
	}, 5*time.Second, 25*time.Millisecond, "the observer must receive every joiner's join inside batch frames")

	frames := integrationPresenceBatchesOf(observerTransport)
	total := 0
	seen := make(map[string]int)
	lastGenInFrame := func(frame *clientpb.PresenceBatch) {
		for i, evt := range frame.GetEvents() {
			if i > 0 {
				require.Greater(t, evt.GetGen(), frame.GetEvents()[i-1].GetGen(),
					"batch events must be gen-ordered")
			}
			seen[evt.GetInfo().GetSessionId()]++
			total++
		}
	}
	for _, frame := range frames {
		lastGenInFrame(frame)
	}
	require.LessOrEqual(t, len(frames), joiners,
		"the join storm must not produce more frames than events (window compression)")
	for _, sid := range joinerSessions {
		require.Equal(t, 1, seen[sid], "join of %s must arrive exactly once", sid)
	}
	require.Zero(t, len(integrationPresenceEventsOf(observerTransport)),
		"batched channels must not emit per-event presence frames")
}

// offsetAt returns the optional offset of a wire Position (external-package
// copy of the internal posOffset helper).
func offsetAt(p *sharedpb.Position) (uint64, bool) {
	if p == nil || p.Offset == nil {
		return 0, false
	}
	return p.GetOffset(), true
}

// TestClusterRedis_ServerAPISubscribeNotifiesSession (PRR-11 / P1-5): a
// cross-node Server API subscribe and unsubscribe reach the target session's
// connection as Subscribed / Unsubscribed envelopes with reason SERVER_API —
// the command handlers run on the owning node, so the notification rides the
// same path for local and remote commands.
func TestClusterRedis_ServerAPISubscribeNotifiesSession(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterRedisIntegrationDB)
	ctx := context.Background()

	nodeA := newClusterRedisTestNode(t, ctx, redisCfg, "notify-a")
	nodeB := newClusterRedisTestNode(t, ctx, redisCfg, "notify-b")

	auth := &integrationAuthProxy{userID: "notify-user"}
	require.NoError(t, nodeA.AddProxy(auth, "", session.SystemMethodAuthenticate))

	transport := &integrationCapturingTransport{}
	client, _, err := runtime.NewClient(ctx, nodeA, transport, shared.JSONMarshaler{})
	require.NoError(t, err)
	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{Version: "2.0.0", ClientId: "client-notify", Token: "token"},
		},
	}))

	channel := clusterIntegrationNamespace + ":notify-" + uuid.NewString()

	// Cross-node: nodeB issues the subscribe for the session owned by nodeA.
	ok, err := nodeB.SubscribeSession(ctx, nodeB.APIPrincipal(), client.SessionID(), channel)
	require.NoError(t, err)
	require.True(t, ok)

	require.Eventually(t, func() bool {
		for _, data := range transport.messagesSnapshot() {
			s := decodeOutbound(t, data).GetSubscribed()
			if s == nil || s.GetReason() != clientpb.SubscriptionReason_SUBSCRIPTION_REASON_SERVER_API {
				continue
			}
			for _, sub := range s.GetSubscriptions() {
				if sub.GetChannel() == channel {
					return true
				}
			}
		}
		return false
	}, 10*time.Second, 25*time.Millisecond,
		"the cross-node Server API subscribe must notify the session with a Subscribed envelope")

	// The unsubscribe direction rides the same command path.
	ok, err = nodeB.UnsubscribeSession(ctx, nodeB.APIPrincipal(), client.SessionID(), channel)
	require.NoError(t, err)
	require.True(t, ok)
	require.Eventually(t, func() bool {
		for _, data := range transport.messagesSnapshot() {
			u := decodeOutbound(t, data).GetUnsubscribed()
			if u == nil || u.GetReason() != clientpb.SubscriptionReason_SUBSCRIPTION_REASON_SERVER_API {
				continue
			}
			for _, ch := range u.GetChannels() {
				if ch == channel {
					return true
				}
			}
		}
		return false
	}, 10*time.Second, 25*time.Millisecond,
		"the cross-node Server API unsubscribe must notify the session with an Unsubscribed envelope")
}

// TestClusterRedis_RewindLatestN (PRR-11): rewind over the real Redis broker
// replays the newest N retained publications (latest read mode) and the
// RecoverComplete lands at the last written offset, truncated=false — then a
// live publication continues the stream.
func TestClusterRedis_RewindLatestN(t *testing.T) {
	redisCfg := requireClusterRedis(t, clusterRedisIntegrationDB)
	ctx := context.Background()

	node := newClusterRedisTestNode(t, ctx, redisCfg, "rewind-a")
	auth := &integrationAuthProxy{userID: "rewind-user"}
	require.NoError(t, node.AddProxy(auth, "", session.SystemMethodAuthenticate))

	channel := clusterIntegrationNamespace + ":rewind-" + uuid.NewString()
	var lastOffset uint64
	for i := 0; i < 12; i++ {
		off, err := node.Publish(channel, &stream.Publication{
			Payload: []byte{byte('a' + i)},
			Kind:    stream.PayloadKindBinary,
		})
		require.NoError(t, err)
		lastOffset = off
	}

	transport := &integrationCapturingTransport{}
	client, _, err := runtime.NewClient(ctx, node, transport, shared.JSONMarshaler{})
	require.NoError(t, err)
	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{
				Version:  "2.0.0",
				ClientId: "client-rewind",
				Token:    "token",
				Subscriptions: []*clientpb.Subscription{
					{Channel: channel, Rewind: 5},
				},
			},
		},
	}))

	// The newest 5 of the 12 retained publications replay, ascending.
	require.Eventually(t, func() bool {
		var replays []uint64
		var complete *clientpb.RecoverComplete
		for _, data := range transport.messagesSnapshot() {
			msg := decodeOutbound(t, data)
			for _, m := range msg.GetPublication().GetMessages() {
				if m.GetChannel() == channel && m.GetReplay() {
					if off, ok := offsetAt(m.GetPosition()); ok {
						replays = append(replays, off)
					}
				}
			}
			if rc := msg.GetRecoverComplete(); rc != nil && rc.GetChannel() == channel {
				complete = rc
			}
		}
		if complete == nil || len(replays) != 5 {
			return false
		}
		require.False(t, complete.GetTruncated(),
			"rewind=5 within every cap delivered exactly what was asked: not truncated")
		require.False(t, complete.GetGap())
		off, ok := offsetAt(complete.GetPosition())
		require.True(t, ok, "the completion echoes the last written offset")
		require.Equal(t, lastOffset, off)
		// Ascending newest window: replays[0] is the 8th-newest; all inside
		// the retained range below lastOffset.
		for _, r := range replays {
			require.LessOrEqual(t, r, lastOffset)
		}
		require.Less(t, replays[0], replays[4], "replays must arrive in ascending offset order")
		return true
	}, 15*time.Second, 50*time.Millisecond,
		"rewind=5 must replay the newest 5 retained publications and complete at the last offset")

	// Live continuation after the rewind window.
	_, err = node.Publish(channel, &stream.Publication{Payload: []byte("live"), Kind: stream.PayloadKindBinary})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		for _, data := range transport.messagesSnapshot() {
			for _, m := range decodeOutbound(t, data).GetPublication().GetMessages() {
				if m.GetChannel() == channel && !m.GetReplay() && string(m.GetPayload().GetBinary()) == "live" {
					return true
				}
			}
		}
		return false
	}, 10*time.Second, 25*time.Millisecond,
		"after the rewind replay the subscription continues live")
}
