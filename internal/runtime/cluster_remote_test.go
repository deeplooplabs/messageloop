package runtime

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

type fakeSessionDirectory struct {
	mu        sync.Mutex
	lease     *ClusterSessionLease
	snapshot  *ClusterSessionSnapshot
	nodeLease *ClusterNodeLease
	// nodeLeases overrides nodeLease lookups keyed by "nodeID:incarnationID".
	nodeLeases map[string]*ClusterNodeLease
	// leases overrides GetSessionLease lookups keyed by session ID.
	leases map[string]*ClusterSessionLease
	// nodeLeaseErr makes GetNodeLease fail (simulating an unreachable store).
	nodeLeaseErr error

	// CAS bookkeeping (see CompareAndSwapSessionLease).
	casCalls     int
	casExpected  *ClusterSessionLease
	casDesired   *ClusterSessionLease
	forceCasFail bool
	// casErr makes CompareAndSwapSessionLease fail with a store error.
	casErr error

	// getCalls counts GetSessionLease reads so tests can pin the S1M-10
	// no-leading-GET refresh path (design §3.2 订阅变化).
	getCalls int

	// user index state: userSessions backs ListUserSessions and is mutated
	// by Add/RemoveUserSession; the call slices record every call for
	// assertions.
	userSessions map[string][]string
	addedUsers   []userSessionEntry
	removedUsers []userSessionEntry

	// offsets mirror + write log (S1M-13): sessionOffsets backs
	// GetSessionResumeState's H values, offsetWrites records every
	// WriteSessionOffsets call in order so the detach-write and flush-loop
	// tests can assert what was persisted and how often.
	sessionOffsets map[string]map[string]uint64
	offsetWrites   []fakeOffsetWrite
}

// fakeOffsetWrite is one recorded WriteSessionOffsets call.
type fakeOffsetWrite struct {
	sessionID string
	offsets   map[string]uint64
	ttl       time.Duration
}

type userSessionEntry struct {
	namespace string
	userID    string
	sessionID string
}

func (f *fakeSessionDirectory) Start(context.Context) error    { return nil }
func (f *fakeSessionDirectory) Shutdown(context.Context) error { return nil }
func (f *fakeSessionDirectory) PutNodeLease(context.Context, *ClusterNodeLease, time.Duration) error {
	return nil
}
func (f *fakeSessionDirectory) GetNodeLease(_ context.Context, nodeID, incarnationID string) (*ClusterNodeLease, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.nodeLeaseErr != nil {
		return nil, f.nodeLeaseErr
	}
	if f.nodeLeases != nil {
		return f.nodeLeases[nodeID+":"+incarnationID], nil
	}
	return f.nodeLease, nil
}

// CompareAndSwapSessionLease simulates version-based CAS semantics: the swap
// only succeeds when the current lease matches the expected one. The check
// and the swap are atomic under the fake's mutex so concurrent CAS(nil)
// claims race like the real directory (exactly one wins). A nil current
// lease matches a nil expected lease (first registration).
func (f *fakeSessionDirectory) CompareAndSwapSessionLease(_ context.Context, expected, desired *ClusterSessionLease, _ time.Duration) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.casCalls++
	f.casExpected = expected
	f.casDesired = desired
	if f.forceCasFail {
		return false, nil
	}
	if f.casErr != nil {
		return false, f.casErr
	}
	if f.lease == nil && expected == nil {
		f.lease = desired
		return true, nil
	}
	if !fakeLeaseEqual(f.lease, expected) {
		return false, nil
	}
	f.lease = desired
	return true, nil
}

// fakeLeaseEqual mirrors the redis session directory's lease comparison
// (SessionID/NodeID/IncarnationID/LeaseVersion).
func fakeLeaseEqual(left, right *ClusterSessionLease) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return left.SessionID == right.SessionID &&
		left.NodeID == right.NodeID &&
		left.IncarnationID == right.IncarnationID &&
		left.LeaseVersion == right.LeaseVersion
}

func (f *fakeSessionDirectory) GetSessionLease(_ context.Context, sessionID string) (*ClusterSessionLease, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getCalls++
	if f.leases != nil {
		return f.leases[sessionID], nil
	}
	return f.lease, nil
}
func (f *fakeSessionDirectory) DeleteSessionLease(context.Context, string) error { return nil }
func (f *fakeSessionDirectory) PutSessionSnapshot(context.Context, *ClusterSessionSnapshot, time.Duration) error {
	return nil
}
func (f *fakeSessionDirectory) GetSessionSnapshot(context.Context, string) (*ClusterSessionSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.snapshot, nil
}
func (f *fakeSessionDirectory) DeleteSessionSnapshot(context.Context, string) error { return nil }

// AddUserSession records the membership and backs ListUserSessions.
func (f *fakeSessionDirectory) AddUserSession(_ context.Context, namespace, userID, sessionID string, _ time.Duration) error {
	f.addedUsers = append(f.addedUsers, userSessionEntry{namespace: namespace, userID: userID, sessionID: sessionID})
	if userID == "" || sessionID == "" {
		return nil
	}
	key := namespace + "\x00" + userID
	if f.userSessions == nil {
		f.userSessions = make(map[string][]string)
	}
	f.userSessions[key] = append(f.userSessions[key], sessionID)
	return nil
}

// RemoveUserSession drops the membership and backs ListUserSessions.
func (f *fakeSessionDirectory) RemoveUserSession(_ context.Context, namespace, userID, sessionID string) error {
	f.removedUsers = append(f.removedUsers, userSessionEntry{namespace: namespace, userID: userID, sessionID: sessionID})
	key := namespace + "\x00" + userID
	if f.userSessions == nil {
		return nil
	}
	sessions := f.userSessions[key]
	for i, sid := range sessions {
		if sid == sessionID {
			f.userSessions[key] = append(sessions[:i], sessions[i+1:]...)
			break
		}
	}
	if len(f.userSessions[key]) == 0 {
		delete(f.userSessions, key)
	}
	return nil
}

func (f *fakeSessionDirectory) ListUserSessions(_ context.Context, namespace, userID string) ([]string, error) {
	if f.userSessions == nil {
		return nil, nil
	}
	return append([]string(nil), f.userSessions[namespace+"\x00"+userID]...), nil
}

// WriteSessionOffsets records the call and mirrors it into sessionOffsets
// (SessionOffsetWriter, S1M-13): zero-valued and empty-channel entries are
// skipped like the production implementations. A nil receiver (embedded-nil
// wrappers like failingGetLeaseDirectory) writes nothing — the promoted
// method must not turn a fixture into a panic.
func (f *fakeSessionDirectory) WriteSessionOffsets(_ context.Context, sessionID string, offsets map[string]uint64, ttl time.Duration) error {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	copied := make(map[string]uint64, len(offsets))
	for channel, offset := range offsets {
		if channel == "" || offset == 0 {
			continue
		}
		copied[channel] = offset
	}
	if len(copied) == 0 {
		return nil
	}
	f.offsetWrites = append(f.offsetWrites, fakeOffsetWrite{sessionID: sessionID, offsets: copied, ttl: ttl})
	if f.sessionOffsets == nil {
		f.sessionOffsets = make(map[string]map[string]uint64)
	}
	stored := f.sessionOffsets[sessionID]
	if stored == nil {
		stored = make(map[string]uint64)
		f.sessionOffsets[sessionID] = stored
	}
	for channel, offset := range copied {
		stored[channel] = offset
	}
	return nil
}

// GetSessionResumeState returns the triple in one call (SessionResumeStateGetter,
// S1M-13): lease, snapshot and the offsets mirror, with the same per-value
// nil semantics as the standalone getters. A nil receiver (embedded-nil
// wrappers like failingGetLeaseDirectory) reads as all-absent, so the fused
// read keeps reporting the overridden GetSessionLease's error instead of
// panicking on the promoted method.
func (f *fakeSessionDirectory) GetSessionResumeState(_ context.Context, sessionID string) (*ClusterSessionLease, *ClusterSessionSnapshot, map[string]uint64, error) {
	if f == nil {
		return nil, nil, nil, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	lease := f.lease
	if f.leases != nil {
		lease = f.leases[sessionID]
	}
	var offsets map[string]uint64
	if stored := f.sessionOffsets[sessionID]; len(stored) > 0 {
		offsets = make(map[string]uint64, len(stored))
		for channel, offset := range stored {
			offsets[channel] = offset
		}
	}
	return lease, f.snapshot, offsets, nil
}

// offsetWritesSnapshot returns a copy of the recorded WriteSessionOffsets
// calls under the fake's mutex: the periodic offset flush loop appends from
// its own goroutine (S1M-13), so test assertions must never read the slice
// directly — the writer's lock does not protect a lock-free reader.
func (f *fakeSessionDirectory) offsetWritesSnapshot() []fakeOffsetWrite {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeOffsetWrite(nil), f.offsetWrites...)
}

type fakeClusterCommandBus struct {
	result           *ClusterCommandResult
	broadcastResults []*ClusterCommandResult
	broadcastErr     error
	commands         []*ClusterCommand
	handler          ClusterCommandHandler
}

func (f *fakeClusterCommandBus) Start(context.Context) error              { return nil }
func (f *fakeClusterCommandBus) Shutdown(context.Context) error           { return nil }
func (f *fakeClusterCommandBus) SetHandler(handler ClusterCommandHandler) { f.handler = handler }
func (f *fakeClusterCommandBus) SendCommand(_ context.Context, cmd *ClusterCommand) (*ClusterCommandResult, error) {
	f.commands = append(f.commands, cmd)
	if f.result != nil {
		return f.result, nil
	}
	return &ClusterCommandResult{CommandID: cmd.CommandID, SessionID: cmd.SessionID, Status: ClusterCommandStatusSucceeded}, nil
}
func (f *fakeClusterCommandBus) BroadcastCommand(context.Context, *ClusterCommand) ([]*ClusterCommandResult, error) {
	return f.broadcastResults, f.broadcastErr
}

type fakeQueryStore struct{}

func (fakeQueryStore) Start(context.Context) error    { return nil }
func (fakeQueryStore) Shutdown(context.Context) error { return nil }
func (fakeQueryStore) AdjustChannelSubscriptions(context.Context, string, int64, time.Duration) error {
	return nil
}
func (fakeQueryStore) AdjustChannelSubscriptionsBatch(context.Context, map[string]int64, time.Duration) error {
	return nil
}
func (fakeQueryStore) ReplaceNodeChannels(context.Context, map[string]int64, time.Duration) error {
	return nil
}
func (fakeQueryStore) ListChannels(context.Context) ([]ClusterChannelInfo, error) { return nil, nil }
func (fakeQueryStore) ListNodeProjections(context.Context) ([]ClusterNodeProjection, error) {
	return nil, nil
}
func (fakeQueryStore) DeleteNodeProjection(context.Context, string, string) error { return nil }

type noopTransport struct{}

func (noopTransport) Write([]byte) error        { return nil }
func (noopTransport) WriteMany(...[]byte) error { return nil }
func (noopTransport) Healthy() error            { return nil }
func (noopTransport) Close(Disconnect) error    { return nil }
func (noopTransport) RemoteAddr() string        { return "127.0.0.1:0" }

func TestNode_DisconnectSession_RemoteRoutesThroughCommandBus(t *testing.T) {
	t.Parallel()

	directory := &fakeSessionDirectory{lease: &ClusterSessionLease{
		SessionID:     "sess-remote",
		NodeID:        "node-b",
		IncarnationID: "inc-b",
		LeaseVersion:  3,
	}}
	bus := &fakeClusterCommandBus{}
	runtime, err := NewCluster(ClusterOptions{Enabled: true, NodeID: "node-a", IncarnationID: "inc-a", Backend: "memory"}, ClusterDependencies{
		SessionDirectory: directory,
		CommandBus:       bus,
		QueryStore:       fakeQueryStore{},
	})
	require.NoError(t, err)

	node := NewNode(nil)
	node.SetCluster(runtime)

	ok, err := node.DisconnectSession(context.Background(), "sess-remote", Disconnect{Code: 3001, Reason: "remote"})
	require.NoError(t, err)
	assert.True(t, ok)
	require.Len(t, bus.commands, 1)
	assert.Equal(t, ClusterCommandDisconnect, bus.commands[0].Type)
	assert.Equal(t, "node-b", bus.commands[0].TargetNodeID)
	assert.Equal(t, "inc-b", bus.commands[0].TargetIncarnationID)
	assert.Equal(t, "3001", bus.commands[0].Metadata[clusterCommandMetaDisconnectCode])
	assert.Equal(t, "remote", bus.commands[0].Metadata[clusterCommandMetaDisconnectReason])
}

func TestNode_ResumeRemoteSession_UsesSnapshotAndTakeover(t *testing.T) {
	t.Parallel()

	directory := &fakeSessionDirectory{
		lease: &ClusterSessionLease{
			SessionID:     "sess-remote",
			NodeID:        "node-b",
			IncarnationID: "inc-b",
			LeaseVersion:  7,
		},
		snapshot: &ClusterSessionSnapshot{
			SessionID:     "sess-remote",
			UserID:        "user-1",
			ClientID:      "client-1",
			Subscriptions: []ClusterSubscriptionSnapshot{{Channel: "news"}, {Channel: "alerts"}},
		},
	}
	bus := &fakeClusterCommandBus{result: &ClusterCommandResult{Status: ClusterCommandStatusSucceeded}}
	runtime, err := NewCluster(ClusterOptions{Enabled: true, NodeID: "node-a", IncarnationID: "inc-a", Backend: "memory"}, ClusterDependencies{
		SessionDirectory: directory,
		CommandBus:       bus,
		QueryStore:       fakeQueryStore{},
	})
	require.NoError(t, err)

	node := NewNode(nil)
	node.SetCluster(runtime)
	client, _, err := NewClient(context.Background(), node, noopTransport{}, JSONMarshaler{})
	require.NoError(t, err)

	snapshot, resumed, err := node.resumeRemoteSession(context.Background(), client, "sess-remote", "user-1")
	require.NoError(t, err)
	assert.True(t, resumed)
	require.NotNil(t, snapshot)
	assert.Equal(t, "sess-remote", client.SessionID())
	assert.Equal(t, "user-1", client.UserID())
	assert.Equal(t, "client-1", client.ClientID())
	assert.True(t, client.HasSubscription("news"))
	assert.True(t, client.HasSubscription("alerts"))
	assert.Equal(t, uint64(8), client.SnapshotIdentity().LeaseVersion)
	require.Len(t, bus.commands, 1)
	assert.Equal(t, ClusterCommandTakeover, bus.commands[0].Type)
	assert.Equal(t, uint64(7), bus.commands[0].LeaseVersion)
	assert.Equal(t, "node-a", bus.commands[0].Metadata[clusterCommandMetaNewNodeID])
	assert.Equal(t, "inc-a", bus.commands[0].Metadata[clusterCommandMetaNewIncarnationID])
}

func TestNode_Survey_ClusterReturnsPartialFailures(t *testing.T) {
	t.Parallel()

	bus := &fakeClusterCommandBus{broadcastResults: []*ClusterCommandResult{{
		CommandID:     "survey-cmd-1",
		NodeID:        "node-b",
		IncarnationID: "inc-b",
		Status:        ClusterCommandStatusFailed,
		ErrorCode:     "CLUSTER_COMMAND_SEND_FAILED",
		ErrorMessage:  "remote node timed out",
	}}}
	runtime, err := NewCluster(ClusterOptions{Enabled: true, NodeID: "node-a", IncarnationID: "inc-a", Backend: "memory"}, ClusterDependencies{
		SessionDirectory: &fakeSessionDirectory{},
		CommandBus:       bus,
		QueryStore:       fakeQueryStore{},
	})
	require.NoError(t, err)

	node := NewNode(nil)
	node.SetCluster(runtime)

	outcome, err := node.Survey(context.Background(), "chat.room", []byte("ping"), 200*time.Millisecond)
	require.NoError(t, err)
	require.Len(t, outcome.Results, 1)
	assert.Equal(t, "node-b", outcome.Results[0].NodeID)
	assert.Equal(t, "inc-b", outcome.Results[0].IncarnationID)
	require.Error(t, outcome.Results[0].Error)
	assert.Contains(t, outcome.Results[0].Error.Error(), "CLUSTER_COMMAND_SEND_FAILED")
	// PRR-07: the failed remote node contributes 0 to asked.
	assert.Zero(t, outcome.Asked)
}

// TestNode_Survey_BroadcastFailureKeepsLocalResults pins the P0-1 fix's
// failure path: when the cluster broadcast fails outright, the survey must
// still report the local answers instead of returning an error that
// discards results already collected.
func TestNode_Survey_BroadcastFailureKeepsLocalResults(t *testing.T) {
	t.Parallel()

	bus := &fakeClusterCommandBus{broadcastErr: errors.New("redis unavailable")}
	runtime, err := NewCluster(ClusterOptions{Enabled: true, NodeID: "node-a", IncarnationID: "inc-a", Backend: "memory"}, ClusterDependencies{
		SessionDirectory: &fakeSessionDirectory{},
		CommandBus:       bus,
		QueryStore:       fakeQueryStore{},
	})
	require.NoError(t, err)

	node := NewNode(nil)
	node.SetCluster(runtime)
	require.NoError(t, node.Run(context.Background()))
	t.Cleanup(node.Shutdown)

	ctx := context.Background()
	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	// Connect and subscribe through the message path (like TestNode_Survey_Basic):
	// the session must be attached for the survey request to go out on the
	// transport.
	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id:       "connect",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{Version: testProtocolVersion, ClientId: "survey-local"}},
	}))
	transport.resetMessages()
	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "subscribe",
		Envelope: &clientpb.InboundMessage_Subscribe{Subscribe: &clientpb.Subscribe{
			Subscriptions: []*clientpb.Subscription{{Channel: "survey.local"}},
		}},
	}))
	transport.resetMessages()

	type surveyOutcome struct {
		results []*SurveyResult
		asked   int
		err     error
	}
	done := make(chan surveyOutcome, 1)
	go func() {
		out, err := node.Survey(ctx, "survey.local", []byte("ping"), 500*time.Millisecond)
		record := surveyOutcome{err: err}
		if out != nil {
			record.results, record.asked = out.Results, out.Asked
		}
		done <- record
	}()

	// Answer the local survey request when it lands on the transport.
	var answered bool
	require.Eventually(t, func() bool {
		for _, data := range transport.snapshotMessages() {
			var out clientpb.OutboundMessage
			if (JSONMarshaler{}).Unmarshal(data, &out) != nil {
				continue
			}
			if sr := out.GetSurveyRequest(); sr != nil {
				require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
					Id: "reply-1",
					Envelope: &clientpb.InboundMessage_SurveyReply{
						SurveyReply: &clientpb.SurveyReply{
							RequestId: sr.RequestId,
							Payload:   &sharedpb.Payload{Data: &sharedpb.Payload_Binary{Binary: []byte("local-reply")}},
						},
					},
				}))
				answered = true
				return true
			}
		}
		return false
	}, 5*time.Second, 20*time.Millisecond, "the local survey request must reach the subscriber")
	require.True(t, answered)

	outcome := <-done
	require.NoError(t, outcome.err, "a broadcast failure must not discard the collected local answers")
	require.NotEmpty(t, outcome.results)
	// PRR-07: with the broadcast dead, asked covers the local sends only.
	require.Equal(t, 1, outcome.asked, "asked must count the local send even when the broadcast fails")
	found := false
	for _, r := range outcome.results {
		if r.SessionID == client.SessionID() {
			found = true
			assert.Equal(t, []byte("local-reply"), r.Payload)
			assert.Equal(t, "node-a", r.NodeID)
		}
	}
	assert.True(t, found, "the local answer must be present in the aggregated results")
}
