package serverapi

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/deeplooplabs/messageloop/internal/authz"
	"github.com/deeplooplabs/messageloop/internal/channel"
	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/occupancy"
	"github.com/deeplooplabs/messageloop/internal/runtime"
	"github.com/deeplooplabs/messageloop/internal/session"
	"github.com/deeplooplabs/messageloop/internal/stream"
	"github.com/deeplooplabs/messageloop/internal/wire"
	"github.com/deeplooplabs/messageloop/protocol"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	serverv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/server/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// captureTransport 捕获客户端写出的所有消息（会话组合用例用）。
type captureTransport struct {
	mu       sync.Mutex
	messages [][]byte
	closed   bool
}

func (t *captureTransport) Write(data []byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.messages = append(t.messages, append([]byte(nil), data...))
	return nil
}

func (t *captureTransport) WriteMany(data ...[]byte) error {
	for _, d := range data {
		if err := t.Write(d); err != nil {
			return err
		}
	}
	return nil
}

func (t *captureTransport) Close(protocol.Disconnect) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closed = true
	return nil
}

func (t *captureTransport) RemoteAddr() string { return "127.0.0.1:12345" }

func (t *captureTransport) Healthy() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return errors.New("transport closed")
	}
	return nil
}

// failPublishBroker is a Broker whose Publish fails. When failChannel is set,
// only publications to that channel fail; otherwise every Publish fails.
type failPublishBroker struct {
	failChannel string
}

func (b *failPublishBroker) Start(ctx context.Context, handler stream.PublicationHandler) error {
	<-ctx.Done()
	return nil
}

func (b *failPublishBroker) Subscribe(ch string) error   { return nil }
func (b *failPublishBroker) Unsubscribe(ch string) error { return nil }

func (b *failPublishBroker) Publish(ch string, pub *stream.Publication) (uint64, error) {
	if b.failChannel == "" || ch == b.failChannel {
		return 0, errors.New("broker unavailable")
	}
	return 1, nil
}

func (b *failPublishBroker) PublishTransient(ch string, pub *stream.Publication) error {
	return nil
}

func (b *failPublishBroker) PublishOccupancy(ch string, evt occupancy.OccupancyEvent) error {
	return nil
}

func (b *failPublishBroker) SetOccupancyHandler(stream.OccupancyHandler) error { return nil }
func (b *failPublishBroker) SetGapHandler(stream.GapHandler)                   {}

func (b *failPublishBroker) History(ch string, sinceOffset uint64, limit int) (*stream.HistoryPage, error) {
	return nil, nil
}

func (b *failPublishBroker) HistoryLatest(ch string, limit int) (*stream.HistoryPage, error) {
	return nil, nil
}

// mockTransport is a simple transport for testing
type mockTransport struct {
	closed bool
}

func (m *mockTransport) Write(data []byte) error {
	return nil
}

func (m *mockTransport) WriteMany(data ...[]byte) error {
	return nil
}

func (m *mockTransport) Close(disconnect protocol.Disconnect) error {
	m.closed = true
	return nil
}

func (m *mockTransport) RemoteAddr() string {
	return "127.0.0.1:12345"
}

func (m *mockTransport) Healthy() error {
	if m.closed {
		return errors.New("transport closed")
	}
	return nil
}

// probeBroker records every Publish / History call so tests can assert
// whether the data plane was exercised.
type probeBroker struct {
	publishCalls   int
	publishChannel string
	historyCalls   int
	historyChannel string
	latestCalls    int
	latestChannel  string
}

func (b *probeBroker) Start(ctx context.Context, handler stream.PublicationHandler) error {
	<-ctx.Done()
	return nil
}

func (b *probeBroker) Subscribe(ch string) error   { return nil }
func (b *probeBroker) Unsubscribe(ch string) error { return nil }

func (b *probeBroker) Publish(ch string, pub *stream.Publication) (uint64, error) {
	b.publishCalls++
	b.publishChannel = ch
	return 1, nil
}

func (b *probeBroker) PublishTransient(ch string, pub *stream.Publication) error { return nil }

func (b *probeBroker) PublishOccupancy(ch string, evt occupancy.OccupancyEvent) error {
	return nil
}

func (b *probeBroker) SetOccupancyHandler(stream.OccupancyHandler) error { return nil }
func (b *probeBroker) SetGapHandler(stream.GapHandler)                   {}

func (b *probeBroker) History(ch string, sinceOffset uint64, limit int) (*stream.HistoryPage, error) {
	b.historyCalls++
	b.historyChannel = ch
	return &stream.HistoryPage{}, nil
}

func (b *probeBroker) HistoryLatest(ch string, limit int) (*stream.HistoryPage, error) {
	b.latestCalls++
	b.latestChannel = ch
	return &stream.HistoryPage{}, nil
}

func policyBoolPtr(v bool) *bool { return &v }

// newUserTestClient registers a client in the node hub under the given user
// ID (bypassing proxy auth via ForceTestIDs) and returns it.
// apiTestNamespace is the namespace the test clients live in; requests that
// expand users must pass it as Namespace.
const apiTestNamespace = "dev"

// apiTestContext returns a handler context carrying the static superadmin
// identity, mirroring what the auth interceptor attaches for a static
// auth_tokens hit (design §2.1: ["*"] namespace scope, caps = node ceiling).
// The caps follow the node under test so capability-gate tests keep their
// exact old semantics (the former requireAdminCaps read the node bits).
func apiTestContext(node *runtime.Node) context.Context {
	return WithAPIIdentity(context.Background(), authz.APIIdentity{
		KeyID:      "static-token",
		Namespaces: []string{"*"},
		Caps:       node.APICapabilities(),
	})
}

func newUserTestClient(t *testing.T, node *runtime.Node, transport session.Transport, sessionID, userID string) *session.Client {
	t.Helper()
	client, _, err := runtime.NewClient(context.Background(), node, transport, shared.JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs(sessionID, userID, "client-"+sessionID)
	client.SetNamespaceForTest(apiTestNamespace)
	require.NoError(t, node.AddClient(client))
	return client
}

// transportContainsText reports whether the capture transport ever wrote a
// frame containing the given text.
func transportContainsText(transport *captureTransport, text string) bool {
	transport.mu.Lock()
	defer transport.mu.Unlock()
	for _, raw := range transport.messages {
		if bytes.Contains(raw, []byte(text)) {
			return true
		}
	}
	return false
}

// TestAPIServiceHandler_AddHistoryDeniedByPolicy verifies that an admin
// publish with add_history=true to a policy-disabled-history channel is
// counted as failed and never reaches a history-writing broker, while other
// channels in the same request still succeed (partial-success semantics).
func TestAPIServiceHandler_AddHistoryDeniedByPolicy(t *testing.T) {
	node := runtime.NewNode(&config.Server{
		Authorizer: config.AuthorizerConfig{
			Rules: []config.AuthorizerRule{
				{Pattern: "dev:game.tick.**", ChannelPolicySpec: config.ChannelPolicySpec{TransientOnly: policyBoolPtr(true)}},
				{Pattern: "dev:no-history.**", ChannelPolicySpec: config.ChannelPolicySpec{History: policyBoolPtr(false)}},
			},
		},
	})
	ctx := apiTestContext(node)
	probe := &probeBroker{}
	node.SetBroker(probe)
	handler := NewAPIServiceHandler(node)

	req := &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id: "admin-tick",
				Destination: &serverv2.Publication_Destination{
					Channels: []string{"dev:ok-channel", "dev:game.tick.fps", "dev:no-history.ch"},
				},
				Payload: &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "x"}},
				Options: &serverv2.Publication_Options{AddHistory: true},
			},
		},
	}

	resp, err := handler.Publish(ctx, req)
	require.NoError(t, err, "the denied channels must not fail the whole RPC (partial success)")
	require.NotNil(t, resp)
	require.Equal(t, 1, probe.publishCalls, "broker.Publish must be called only for the allowed channel")
	require.Equal(t, "dev:ok-channel", probe.publishChannel)
	// PRR-07: the per-target results expose the refusals (PRR-02-era
	// all-failed-Internal semantics are gone — target failures live in
	// results).
	require.Len(t, resp.Results, 1)
	result := resp.Results[0]
	require.Equal(t, "admin-tick", result.Id, "the publication id must be echoed")
	require.Len(t, result.Targets, 3)
	require.Nil(t, result.Targets[0].Error, "the allowed channel succeeded")
	require.NotNil(t, result.Targets[0].Position, "the history-writing channel reports its offset")
	require.NotNil(t, result.Targets[1].Error, "the transient-only channel reports the policy refusal")
	require.Equal(t, "POLICY_DENIED", result.Targets[1].Error.Code)
	require.Equal(t, "dev:game.tick.fps", result.Targets[1].GetChannel())
	require.NotNil(t, result.Targets[2].Error, "the history-disabled channel reports the policy refusal")
	require.Equal(t, "POLICY_DENIED", result.Targets[2].Error.Code)

	// A single add_history publication on a disabled channel: the RPC still
	// succeeds — every target failure is visible in results (PRR-07 removed
	// the all-failed Internal), and the broker is still never called.
	probe2 := &probeBroker{}
	node2 := runtime.NewNode(&config.Server{
		Authorizer: config.AuthorizerConfig{
			Rules: []config.AuthorizerRule{
				{Pattern: "dev:game.tick.**", ChannelPolicySpec: config.ChannelPolicySpec{TransientOnly: policyBoolPtr(true)}},
			},
		},
	})
	node2.SetBroker(probe2)
	handler2 := NewAPIServiceHandler(node2)
	resp2, err := handler2.Publish(ctx, &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id: "admin-tick-only",
				Destination: &serverv2.Publication_Destination{
					Channels: []string{"dev:game.tick.fps"},
				},
				Payload: &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "x"}},
				Options: &serverv2.Publication_Options{AddHistory: true},
			},
		},
	})
	require.NoError(t, err, "target-level failures must not fail the RPC itself (PRR-07)")
	require.Len(t, resp2.Results, 1)
	require.Len(t, resp2.Results[0].Targets, 1)
	require.Equal(t, "POLICY_DENIED", resp2.Results[0].Targets[0].Error.Code)
	require.Nil(t, resp2.Results[0].Targets[0].Position)
	require.Equal(t, 0, probe2.publishCalls, "the history-writing broker must not be called")
}

// TestAPIServiceHandler_PublishToChannelsWithoutAddHistoryOnDisabledChannel
// verifies that a transient admin publish (no add_history) on a
// policy-disabled-history channel is still delivered.
func TestAPIServiceHandler_PublishToChannelsWithoutAddHistoryOnDisabledChannel(t *testing.T) {
	node := runtime.NewNode(&config.Server{
		Authorizer: config.AuthorizerConfig{
			Rules: []config.AuthorizerRule{
				{Pattern: "dev:game.tick.**", ChannelPolicySpec: config.ChannelPolicySpec{TransientOnly: policyBoolPtr(true)}},
			},
		},
	})
	ctx := apiTestContext(node)
	probe := &probeBroker{}
	node.SetBroker(probe)
	handler := NewAPIServiceHandler(node)

	resp, err := handler.Publish(ctx, &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id: "admin-tick-transient",
				Destination: &serverv2.Publication_Destination{
					Channels: []string{"dev:game.tick.fps"},
				},
				Payload: &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "x"}},
			},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, 0, probe.publishCalls, "transient admin publish must not call the history-writing broker")
}

func TestAPIServiceHandler_PublishToSessions(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	// Create a test client
	transport := &mockTransport{}
	client, closeFn, err := runtime.NewClient(ctx, node, transport, shared.ProtobufMarshaler{})
	require.NoError(t, err)
	defer func() { _ = closeFn() }()

	// Authenticate the client (required for it to be in the hub)
	_ = node.AddClient(client)

	// Create payload
	s, _ := structpb.NewStruct(map[string]interface{}{"message": "test payload"})

	// Test publishing to the session
	req := &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id: uuid.NewString(),
				Destination: &serverv2.Publication_Destination{
					Sessions: []string{client.SessionID()},
				},
				Payload: &sharedv2.Payload{
					Data: &sharedv2.Payload_Json{
						Json: s,
					},
				},
			},
		},
	}

	resp, err := handler.Publish(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, resp)
}

func TestAPIServiceHandler_PublishToNonExistentSession(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	// Create payload
	s, _ := structpb.NewStruct(map[string]interface{}{"message": "test payload"})

	// Test publishing to a non-existent session - should not error
	req := &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id: uuid.NewString(),
				Destination: &serverv2.Publication_Destination{
					Sessions: []string{"non-existent-session-id"},
				},
				Payload: &sharedv2.Payload{
					Data: &sharedv2.Payload_Json{
						Json: s,
					},
				},
			},
		},
	}

	resp, err := handler.Publish(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, resp)
}

func TestAPIServiceHandler_PublishToChannels(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	_ = node.Run(ctx) // Start broker
	handler := NewAPIServiceHandler(node)

	// Create payload with binary data
	// Test publishing to channels
	req := &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id: uuid.NewString(),
				Destination: &serverv2.Publication_Destination{
					Channels: []string{"dev:test-channel-1", "dev:test-channel-2"},
				},
				Payload: &sharedv2.Payload{
					Data: &sharedv2.Payload_Binary{
						Binary: []byte("test payload"),
					},
				},
			},
		},
	}

	resp, err := handler.Publish(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, resp)
}

func TestAPIServiceHandler_PublishAddHistory(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	_ = node.Run(ctx)
	handler := NewAPIServiceHandler(node)

	req := &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id: "admin-history-msg",
				Destination: &serverv2.Publication_Destination{
					Channels: []string{"dev:history-channel"},
				},
				Payload: &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "hello history"}},
				Options: &serverv2.Publication_Options{AddHistory: true},
			},
		},
	}

	resp, err := handler.Publish(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, resp)

	history, err := handler.GetHistory(ctx, &serverv2.GetHistoryRequest{Channel: "dev:history-channel"})
	require.NoError(t, err)
	require.Len(t, history.Publications, 1)
	require.Equal(t, "hello history", history.Publications[0].Payload.GetText())
}

func TestAPIServiceHandler_PublishWithoutAddHistoryNotInHistory(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	_ = node.Run(ctx)
	handler := NewAPIServiceHandler(node)

	req := &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id: "admin-transient-msg",
				Destination: &serverv2.Publication_Destination{
					Channels: []string{"dev:no-history-channel"},
				},
				Payload: &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "hello transient"}},
			},
		},
	}

	resp, err := handler.Publish(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, resp)

	history, err := handler.GetHistory(ctx, &serverv2.GetHistoryRequest{Channel: "dev:no-history-channel"})
	require.NoError(t, err)
	require.Len(t, history.Publications, 0)
}

// TestAPIServiceHandler_PublishExplicitFalseAddHistoryNotInHistory：
// add_history=false 显式值同样不落历史（与缺省 false 语义一致，防止默认值漂移）。
func TestAPIServiceHandler_PublishExplicitFalseAddHistoryNotInHistory(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	_ = node.Run(ctx)
	handler := NewAPIServiceHandler(node)

	req := &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id: "admin-explicit-transient-msg",
				Destination: &serverv2.Publication_Destination{
					Channels: []string{"dev:explicit-no-history-channel"},
				},
				Payload: &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "hello explicit transient"}},
				Options: &serverv2.Publication_Options{AddHistory: false},
			},
		},
	}

	resp, err := handler.Publish(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, resp)

	history, err := handler.GetHistory(ctx, &serverv2.GetHistoryRequest{Channel: "dev:explicit-no-history-channel"})
	require.NoError(t, err)
	require.Len(t, history.Publications, 0)
}

// TestAPIServiceHandler_PublishSessionWithAddHistoryStaysSession：
// session 目标带 add_history=true 仍走 PublishToSession（不落频道历史），
// 且在线会话能实际收到消息（组合路径回归）。
func TestAPIServiceHandler_PublishSessionWithAddHistoryStaysSession(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	_ = node.Run(ctx)
	handler := NewAPIServiceHandler(node)

	// 注册一个真实客户端会话
	transport := &captureTransport{}
	client, closeFn, err := runtime.NewClient(ctx, node, transport, shared.JSONMarshaler{})
	require.NoError(t, err)
	defer func() { _ = closeFn() }()
	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{Version: "2.0.0"},
		},
	}))
	sessionID := client.SessionID()
	require.NotEmpty(t, sessionID)

	req := &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id: "session-history-msg",
				Destination: &serverv2.Publication_Destination{
					Sessions: []string{sessionID},
				},
				Payload: &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "session hello"}},
				Options: &serverv2.Publication_Options{AddHistory: true},
			},
		},
	}

	resp, err := handler.Publish(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, resp)

	// 会话应实际收到该消息（载荷文本出现在写出的 JSON 中即投递成功）
	require.Eventually(t, func() bool {
		for _, raw := range transport.messages {
			if bytes.Contains(raw, []byte("session hello")) {
				return true
			}
		}
		return false
	}, 2*time.Second, 20*time.Millisecond, "session must receive the publication")

	// add_history 对 session 目标无效：不写频道历史
	history, err := handler.GetHistory(ctx, &serverv2.GetHistoryRequest{Channel: "dev:session-history-check"})
	require.NoError(t, err)
	require.Len(t, history.Publications, 0)
}

// TestAPIServiceHandler_PublishBrokerFailureReportsPerTarget pins PRR-07
// (P0-8): a broker failure is a target-level failure inside results — the
// RPC itself still succeeds (the all-failed Internal rule is gone).
func TestAPIServiceHandler_PublishBrokerFailureReportsPerTarget(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	node.SetBroker(&failPublishBroker{})
	handler := NewAPIServiceHandler(node)

	req := &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id: "broken-target",
				Destination: &serverv2.Publication_Destination{
					Channels: []string{"dev:broken-channel"},
				},
				Payload: &sharedv2.Payload{
					Data: &sharedv2.Payload_Text{Text: "hello"},
				},
				Options: &serverv2.Publication_Options{AddHistory: true},
			},
		},
	}

	resp, err := handler.Publish(ctx, req)
	require.NoError(t, err, "a broker failure is reported per target, not as an RPC error")
	require.NotNil(t, resp)
	require.Len(t, resp.Results, 1)
	require.Equal(t, "broken-target", resp.Results[0].Id)
	require.Len(t, resp.Results[0].Targets, 1)
	require.Equal(t, "dev:broken-channel", resp.Results[0].Targets[0].GetChannel())
	require.Equal(t, "INTERNAL_ERROR", resp.Results[0].Targets[0].Error.Code)
	require.Nil(t, resp.Results[0].Targets[0].Position)
}

func TestAPIServiceHandler_PublishPartialFailureSucceeds(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	node.SetBroker(&failPublishBroker{failChannel: "dev:broken-channel"})
	handler := NewAPIServiceHandler(node)

	req := &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id: uuid.NewString(),
				Destination: &serverv2.Publication_Destination{
					Channels: []string{"dev:ok-channel", "dev:broken-channel"},
				},
				Payload: &sharedv2.Payload{
					Data: &sharedv2.Payload_Text{Text: "hello"},
				},
				Options: &serverv2.Publication_Options{AddHistory: true},
			},
		},
	}

	resp, err := handler.Publish(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, resp)
}

func TestAPIServiceHandler_Disconnect(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	// Create a test client
	transport := &mockTransport{}
	client, _, err := runtime.NewClient(ctx, node, transport, shared.ProtobufMarshaler{})
	require.NoError(t, err)

	// Add the client to the hub
	_ = node.AddClient(client)

	// Test disconnecting the session
	req := &serverv2.DisconnectRequest{
		Sessions: []string{client.SessionID()},
		Code:     3500,
		Reason:   "test disconnect",
	}

	resp, err := handler.Disconnect(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.True(t, resp.Results[client.SessionID()])
	require.True(t, transport.closed)
}

func TestAPIServiceHandler_DisconnectNonExistentSession(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	// Test disconnecting a non-existent session
	req := &serverv2.DisconnectRequest{
		Sessions: []string{"non-existent-session-id"},
		Code:     3500,
		Reason:   "test disconnect",
	}

	resp, err := handler.Disconnect(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.False(t, resp.Results["non-existent-session-id"])
}

func TestAPIServiceHandler_Subscribe(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	// Create a test client
	transport := &mockTransport{}
	client, closeFn, err := runtime.NewClient(ctx, node, transport, shared.ProtobufMarshaler{})
	require.NoError(t, err)
	defer func() { _ = closeFn() }()

	// Add the client to the hub
	_ = node.AddClient(client)

	// Test subscribing to channels
	req := &serverv2.SubscribeRequest{
		SessionId: client.SessionID(),
		Channels:  []string{"dev:test-channel-1", "dev:test-channel-2"},
	}

	resp, err := handler.Subscribe(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.True(t, resp.Results["dev:test-channel-1"])
	require.True(t, resp.Results["dev:test-channel-2"])
}

func TestAPIServiceHandler_SubscribeNonExistentSession(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	// Test subscribing with a non-existent session
	req := &serverv2.SubscribeRequest{
		SessionId: "non-existent-session-id",
		Channels:  []string{"dev:test-channel-1"},
	}

	resp, err := handler.Subscribe(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.False(t, resp.Results["dev:test-channel-1"])
}

func TestAPIServiceHandler_Unsubscribe(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	// Create a test client
	transport := &mockTransport{}
	client, closeFn, err := runtime.NewClient(ctx, node, transport, shared.ProtobufMarshaler{})
	require.NoError(t, err)
	defer func() { _ = closeFn() }()

	// Add the client to the hub
	_ = node.AddClient(client)

	// First subscribe to a channel
	subReq := &serverv2.SubscribeRequest{
		SessionId: client.SessionID(),
		Channels:  []string{"dev:test-channel-1"},
	}
	_, err = handler.Subscribe(ctx, subReq)
	require.NoError(t, err)

	// Then unsubscribe
	req := &serverv2.UnsubscribeRequest{
		SessionId: client.SessionID(),
		Channels:  []string{"dev:test-channel-1"},
	}

	resp, err := handler.Unsubscribe(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.True(t, resp.Results["dev:test-channel-1"])
}

func TestAPIServiceHandler_UnsubscribeNonExistentSession(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	// Test unsubscribing with a non-existent session
	req := &serverv2.UnsubscribeRequest{
		SessionId: "non-existent-session-id",
		Channels:  []string{"dev:test-channel-1"},
	}

	resp, err := handler.Unsubscribe(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.False(t, resp.Results["dev:test-channel-1"])
}

// Task 12 + PRR-07: admin Publish propagates id/metadata/content_type; the
// publish result echoes the id (PRR-07) and GetHistory returns the rest —
// with no id field (D14: the publisher id never enters the history read
// surface).
func TestAPIServiceHandler_GetHistory_ReturnsContentTypeAndId(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	_ = node.Run(ctx) // Start broker
	handler := NewAPIServiceHandler(node)

	req := &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id: "admin-m-1",
				Destination: &serverv2.Publication_Destination{
					Channels: []string{"dev:history-meta"},
				},
				Payload: &sharedv2.Payload{
					ContentType: "application/json",
					Data:        &sharedv2.Payload_Text{Text: `{"k":"v"}`},
				},
				Metadata: &sharedv2.Metadata{Entries: map[string]string{"origin": "admin"}},
				Options:  &serverv2.Publication_Options{AddHistory: true},
			},
		},
	}
	pubResp, err := handler.Publish(ctx, req)
	require.NoError(t, err)
	require.Len(t, pubResp.Results, 1)
	require.Equal(t, "admin-m-1", pubResp.Results[0].Id, "the publication id must be echoed in the publish result")
	require.NotNil(t, pubResp.Results[0].Targets[0].Position, "the history-writing target reports its offset")

	resp, err := handler.GetHistory(ctx, &serverv2.GetHistoryRequest{Channel: "dev:history-meta"})
	require.NoError(t, err)
	require.Len(t, resp.Publications, 1)
	p := resp.Publications[0]
	require.Equal(t, map[string]string{"origin": "admin"}, p.Metadata.GetEntries())
	require.NotNil(t, p.Payload)
	require.Equal(t, "application/json", p.Payload.ContentType)
	require.Equal(t, `{"k":"v"}`, p.Payload.GetText())
	require.NotZero(t, p.Time)
	require.NotNil(t, p.Position)
	require.Equal(t, uint64(1), p.Position.GetOffset())
	require.NotEmpty(t, p.Position.GetStreamEpoch())
}

// TestAPI_GetHistorySincePosition covers the server.v2 GetHistoryRequest.since
// Position semantics (D6): nil reads from the head, an offset-only position
// resumes from that offset, a matching stream_epoch reads, and a stale epoch
// fails with FailedPrecondition before the broker is read.
func TestAPI_GetHistorySincePosition(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	require.NoError(t, node.Run(ctx))
	handler := NewAPIServiceHandler(node)

	for _, text := range []string{"m1", "m2", "m3"} {
		_, err := node.Publish("dev:pos.ch", &stream.Publication{Payload: []byte(text), Kind: stream.PayloadKindText})
		require.NoError(t, err)
	}
	epoch := node.Broker().Epoch()
	require.NotEmpty(t, epoch)

	// since == nil: from the head within the limit.
	resp, err := handler.GetHistory(ctx, &serverv2.GetHistoryRequest{Channel: "dev:pos.ch", Limit: 10})
	require.NoError(t, err)
	require.Len(t, resp.Publications, 3)

	// offset-only position: resumes from that offset.
	off := uint64(2)
	resp, err = handler.GetHistory(ctx, &serverv2.GetHistoryRequest{
		Channel: "dev:pos.ch",
		Since:   &sharedv2.Position{Offset: &off},
		Limit:   10,
	})
	require.NoError(t, err)
	require.Len(t, resp.Publications, 2)
	require.Equal(t, "m2", resp.Publications[0].Payload.GetText())
	require.Equal(t, uint64(2), resp.Publications[0].Position.GetOffset())

	// matching epoch: reads normally.
	resp, err = handler.GetHistory(ctx, &serverv2.GetHistoryRequest{
		Channel: "dev:pos.ch",
		Since:   &sharedv2.Position{StreamEpoch: epoch, Offset: &off},
		Limit:   10,
	})
	require.NoError(t, err)
	require.Len(t, resp.Publications, 2)

	// stale epoch: FailedPrecondition, broker History never reached (probe).
	probe := &probeBroker{}
	probeNode := runtime.NewNode(nil)
	probeNode.SetBroker(probe)
	probeHandler := NewAPIServiceHandler(probeNode)
	_, err = probeHandler.GetHistory(ctx, &serverv2.GetHistoryRequest{
		Channel: "dev:pos.ch",
		Since:   &sharedv2.Position{StreamEpoch: "stale-epoch"},
		Limit:   10,
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Zero(t, probe.historyCalls, "epoch mismatch must fail before the broker is read")

	// the memory broker itself rejects a stale epoch too.
	_, err = handler.GetHistory(ctx, &serverv2.GetHistoryRequest{
		Channel: "dev:pos.ch",
		Since:   &sharedv2.Position{StreamEpoch: "stale-epoch"},
		Limit:   10,
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

// Task 13a: admin subscribe/publish must respect the authorizer rules.
func TestAPIServiceHandler_Subscribe_ACLDenied(t *testing.T) {
	node := runtime.NewNode(&config.Server{
		Authorizer: config.AuthorizerConfig{
			Rules: []config.AuthorizerRule{
				{Pattern: "dev:private.*", AllowSubscribe: []string{"alice"}},
			},
		},
	})
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	resp, err := handler.Subscribe(ctx, &serverv2.SubscribeRequest{
		SessionId: "sess-1",
		Channels:  []string{"dev:private.room"},
	})
	require.NoError(t, err)
	require.False(t, resp.Results["dev:private.room"], "admin subscribe to an ACL-denied channel must be rejected")

	// Without ACL rules the admin operation proceeds (session not found).
	openNode := runtime.NewNode(nil)
	openHandler := NewAPIServiceHandler(openNode)
	openResp, err := openHandler.Subscribe(ctx, &serverv2.SubscribeRequest{
		SessionId: "sess-1",
		Channels:  []string{"dev:open.room"},
	})
	require.NoError(t, err)
	require.NotNil(t, openResp)
}

func TestAPIServiceHandler_Publish_ACLDenied(t *testing.T) {
	node := runtime.NewNode(&config.Server{
		Authorizer: config.AuthorizerConfig{
			Rules: []config.AuthorizerRule{
				{Pattern: "dev:private.*", AllowPublish: []string{"bob"}},
			},
		},
	})
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	resp, err := handler.Publish(ctx, &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id: "admin-pub",
				Destination: &serverv2.Publication_Destination{
					Channels: []string{"dev:private.room"},
				},
				Payload: &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "x"}},
			},
		},
	})
	require.NoError(t, err, "an ACL refusal is a target-level result since PRR-07")
	require.Len(t, resp.Results, 1)
	require.Len(t, resp.Results[0].Targets, 1)
	require.Equal(t, "PERMISSION_DENIED", resp.Results[0].Targets[0].Error.Code, "admin publish to an ACL-denied channel must report the refusal per target")
}

// TestAPI_GetPresenceFillsNewFields verifies the server.v2 PresenceInfo
// semantics (D6): session_id is the formal session ID (falling back to the
// legacy client_id key) and client_id is the Connect.client_id. PRR-09: the
// member's self-reported data rides the response too.
func TestAPI_GetPresenceFillsNewFields(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	require.NoError(t, node.Run(ctx))

	// A held store reference lets the test seed the member's PRR-09 data
	// after the subscribe join wrote the record.
	store := occupancy.NewMemoryPresenceStore()
	node.SetPresenceStore(store)

	transport := &mockTransport{}
	client, _, err := runtime.NewClient(ctx, node, transport, shared.JSONMarshaler{})
	require.NoError(t, err)

	connect := &clientpb.InboundMessage{
		Id: "admin-connect",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{Version: "2.0.0", ClientId: "device-42"},
		},
	}
	require.NoError(t, client.HandleMessage(ctx, connect))

	sub := &clientpb.InboundMessage{
		Id: "admin-sub",
		Envelope: &clientpb.InboundMessage_Subscribe{
			Subscribe: &clientpb.Subscribe{
				Subscriptions: []*clientpb.Subscription{{Channel: "dev:admin.presence.ch"}},
			},
		},
	}
	require.NoError(t, client.HandleMessage(ctx, sub))

	require.NoError(t, store.UpdateData(ctx, "dev:admin.presence.ch", client.SessionID(),
		map[string]string{"status": "typing"}), "the member must be tracked after the subscribe")

	handler := NewAPIServiceHandler(node)
	resp, err := handler.GetPresence(ctx, &serverv2.GetPresenceRequest{Channel: "dev:admin.presence.ch"})
	require.NoError(t, err)

	info, ok := resp.GetClients()[client.SessionID()]
	require.True(t, ok, "the subscribed session must be present")
	require.Equal(t, client.SessionID(), info.GetSessionId(), "session_id is the formal session ID")
	require.Equal(t, "device-42", info.GetClientId(), "client_id is the Connect.client_id (device endpoint)")
	require.NotZero(t, info.GetConnectedAt())
	require.Equal(t, map[string]string{"status": "typing"}, info.GetData(),
		"the member's PRR-09 data must be visible in the GetPresence response")
}

// TestAPI_GetPresence_LegacyKeyFallsBackToClientID verifies that a store
// record written without the new fields (legacy Redis JSON) still reports a
// session_id derived from client_id and an empty client_id (no
// Connect.client_id was recorded).
func TestAPI_GetPresence_LegacyKeyFallsBackToClientID(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	require.NoError(t, node.Run(ctx))

	store := occupancy.NewMemoryPresenceStore()
	node.SetPresenceStore(store)
	// Simulate a legacy record: only client_id/user_id/connected_at set.
	require.NoError(t, store.Add(ctx, "dev:legacy.ch", &occupancy.PresenceInfo{
		ClientID:    "legacy-session",
		UserID:      "legacy-user",
		ConnectedAt: 1,
	}))

	handler := NewAPIServiceHandler(node)
	resp, err := handler.GetPresence(ctx, &serverv2.GetPresenceRequest{Channel: "dev:legacy.ch"})
	require.NoError(t, err)
	info, ok := resp.GetClients()["legacy-session"]
	require.True(t, ok)
	require.Equal(t, "legacy-session", info.GetSessionId(), "session_id falls back to the legacy client_id key")
	require.Empty(t, info.GetClientId(), "no Connect.client_id was recorded for the legacy record")
}

// --- PR-06: Admin publish/disconnect/subscribe by user_id ---

// TestAPI_PublishDestinationUsers verifies that a users-only destination
// (no sessions, no channels) fans the publication out to every local session
// of the user and to no one else.
func TestAPI_PublishDestinationUsers(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	transportA := &captureTransport{}
	transportB := &captureTransport{}
	otherTransport := &captureTransport{}
	clientA := newUserTestClient(t, node, transportA, "sess-user-a-1", "U")
	clientB := newUserTestClient(t, node, transportB, "sess-user-a-2", "U")
	newUserTestClient(t, node, otherTransport, "sess-other-user", "other-user")

	resp, err := handler.Publish(ctx, &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id:          "user-fanout-pub",
				Destination: &serverv2.Publication_Destination{Namespace: apiTestNamespace, Users: []string{"U"}},
				Payload:     &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "hello user fanout"}},
			},
		},
	})
	require.NoError(t, err, "a users-only destination is a valid destination")
	require.NotNil(t, resp)

	require.True(t, transportContainsText(transportA, "hello user fanout"),
		"session %s must receive the user publication", clientA.SessionID())
	require.True(t, transportContainsText(transportB, "hello user fanout"),
		"session %s must receive the user publication", clientB.SessionID())
	require.False(t, transportContainsText(otherTransport, "hello user fanout"),
		"other users must not receive the publication")
}

// TestAPI_PublishUsersNoCluster verifies the single-node path explicitly:
// with cluster disabled the expansion uses only the local Hub.SessionsByUser,
// no session directory or Redis is involved.
func TestAPI_PublishUsersNoCluster(t *testing.T) {
	node := runtime.NewNode(nil) // cluster.enabled=false
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	transport := &captureTransport{}
	client := newUserTestClient(t, node, transport, "sess-nocluster", "U")

	resp, err := handler.Publish(ctx, &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id:          "nocluster-pub",
				Destination: &serverv2.Publication_Destination{Namespace: apiTestNamespace, Users: []string{"U"}},
				Payload:     &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "local only"}},
			},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.True(t, transportContainsText(transport, "local only"),
		"local SessionsByUser must be enough without a cluster (session %s)", client.SessionID())
}

// TestAPI_DisconnectUsers verifies that Disconnect by user fans out to
// every session of the user and reports per-session results.
func TestAPI_DisconnectUsers(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	transportA := &mockTransport{}
	transportB := &mockTransport{}
	clientA := newUserTestClient(t, node, transportA, "sess-disc-a", "U")
	clientB := newUserTestClient(t, node, transportB, "sess-disc-b", "U")
	newUserTestClient(t, node, &mockTransport{}, "sess-disc-other", "other-user")

	resp, err := handler.Disconnect(ctx, &serverv2.DisconnectRequest{
		Namespace: apiTestNamespace,
		Users:     []string{"U"},
		Code:      3500,
		Reason:    "admin user disconnect",
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Len(t, resp.Results, 2, "results must be keyed per session")
	require.True(t, resp.Results[clientA.SessionID()], "session A must be disconnected")
	require.True(t, resp.Results[clientB.SessionID()], "session B must be disconnected")
	require.True(t, transportA.closed)
	require.True(t, transportB.closed)
}

// TestAPI_EmptyUserInvalidArgument verifies that empty user IDs in any
// user-targeted field are rejected with InvalidArgument before any scanning,
// and that a registered session survives the rejected requests untouched.
func TestAPI_EmptyUserInvalidArgument(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	transport := &mockTransport{}
	client := newUserTestClient(t, node, transport, "sess-no-scan", "U")

	_, err := handler.Publish(ctx, &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id:          "bad-user-pub",
				Destination: &serverv2.Publication_Destination{Users: []string{""}},
				Payload:     &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "x"}},
			},
		},
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err), "empty users entry must be InvalidArgument")

	_, err = handler.Disconnect(ctx, &serverv2.DisconnectRequest{Users: []string{""}})
	require.Equal(t, codes.InvalidArgument, status.Code(err), "empty users entry must be InvalidArgument")

	_, err = handler.Subscribe(ctx, &serverv2.SubscribeRequest{Channels: []string{"ch"}})
	require.Equal(t, codes.InvalidArgument, status.Code(err), "empty session_id and user_id must be InvalidArgument")

	_, err = handler.Unsubscribe(ctx, &serverv2.UnsubscribeRequest{Channels: []string{"ch"}})
	require.Equal(t, codes.InvalidArgument, status.Code(err), "empty session_id and user_id must be InvalidArgument")

	// No scanning side effects: the registered session is still connected.
	require.Same(t, client, node.Hub().LookupSession("sess-no-scan"))
	require.False(t, transport.closed)
}

// TestAPI_SubscribeByUser verifies Subscribe/Unsubscribe by user_id: the
// user's local sessions enter the hub subscription, other users are
// untouched, and the results are keyed by channel.
func TestAPI_SubscribeByUser(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	newUserTestClient(t, node, &mockTransport{}, "sess-sub-user", "U")
	newUserTestClient(t, node, &mockTransport{}, "sess-sub-other", "other-user")

	resp, err := handler.Subscribe(ctx, &serverv2.SubscribeRequest{
		Namespace: apiTestNamespace,
		UserId:    "U",
		Channels:  []string{"dev:user.sub.channel"},
	})
	require.NoError(t, err)
	require.True(t, resp.Results["dev:user.sub.channel"], "the channel must be subscribed for the user")
	require.Equal(t, 1, node.Hub().NumSubscribers("dev:user.sub.channel"),
		"only the user's session may be subscribed, not other users")

	// Unsubscribe by user works symmetrically.
	unsubResp, err := handler.Unsubscribe(ctx, &serverv2.UnsubscribeRequest{
		Namespace: apiTestNamespace,
		UserId:    "U",
		Channels:  []string{"dev:user.sub.channel"},
	})
	require.NoError(t, err)
	require.True(t, unsubResp.Results["dev:user.sub.channel"])
	require.Zero(t, node.Hub().NumSubscribers("dev:user.sub.channel"))
}

// --- PR-KA-A4 §9.9: capability gates ---

// TestAPI_GetHistoryRequiresCapability verifies that without history.read
// GetHistory fails with PERMISSION_DENIED and the broker History is never
// called (spy broker).
func TestAPI_GetHistoryRequiresCapability(t *testing.T) {
	node := runtime.NewNode(&config.Server{
		API: config.ServerAPI{Capabilities: []string{"channels.list"}},
	})
	ctx := apiTestContext(node)
	probe := &probeBroker{}
	node.SetBroker(probe)
	handler := NewAPIServiceHandler(node)

	_, err := handler.GetHistory(ctx, &serverv2.GetHistoryRequest{Channel: "dev:cap.history.ch"})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "missing history.read must fail softly")
	require.Zero(t, probe.historyCalls, "the broker must never be touched without history.read")
}

// TestAPI_GetHistoryDefaultCapabilities verifies that omitted capabilities
// keep GetHistory usable (the default bits include history.read).
func TestAPI_GetHistoryDefaultCapabilities(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	probe := &probeBroker{}
	node.SetBroker(probe)
	handler := NewAPIServiceHandler(node)

	resp, err := handler.GetHistory(ctx, &serverv2.GetHistoryRequest{Channel: "dev:cap.history.ch"})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, 1, probe.historyCalls, "the default bits must include history.read")
}

// TestAPI_GetHistoryExplicitEmptyCapabilities verifies that an explicit
// empty capability list locks the admin data plane: GetHistory is denied and
// the broker is never touched.
func TestAPI_GetHistoryExplicitEmptyCapabilities(t *testing.T) {
	node := runtime.NewNode(&config.Server{
		API: config.ServerAPI{Capabilities: []string{}},
	})
	ctx := apiTestContext(node)
	probe := &probeBroker{}
	node.SetBroker(probe)
	handler := NewAPIServiceHandler(node)

	_, err := handler.GetHistory(ctx, &serverv2.GetHistoryRequest{Channel: "dev:cap.history.ch"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	require.Zero(t, probe.historyCalls)

	// GetPresence / GetChannels are locked too.
	_, err = handler.GetPresence(ctx, &serverv2.GetPresenceRequest{Channel: "dev:cap.presence.ch"})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "presence.read missing")
	_, err = handler.GetChannels(ctx, &serverv2.GetChannelsRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "channels.list missing")
}

// TestAPI_GetHistoryDecideDenied verifies GetHistory also requires
// Decide(admin, ActionRecover, ch): a deny_all rule on the channel fails the
// read before the broker is touched, even with history.read held.
func TestAPI_GetHistoryDecideDenied(t *testing.T) {
	node := runtime.NewNode(&config.Server{
		Authorizer: config.AuthorizerConfig{
			Rules: []config.AuthorizerRule{{Pattern: "dev:secret.**", DenyAll: true}},
		},
	})
	ctx := apiTestContext(node)
	probe := &probeBroker{}
	node.SetBroker(probe)
	handler := NewAPIServiceHandler(node)

	_, err := handler.GetHistory(ctx, &serverv2.GetHistoryRequest{Channel: "dev:secret.room"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	require.Zero(t, probe.historyCalls, "deny_all must fail GetHistory before the broker is read")

	// A non-denied channel is served.
	resp, err := handler.GetHistory(ctx, &serverv2.GetHistoryRequest{Channel: "dev:open.room"})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, 1, probe.historyCalls)
}

// TestAPI_GetPresenceDecideDenied verifies GetPresence requires
// Decide(admin, ActionPresence, ch): presence=false channels and deny_all
// channels fail softly.
func TestAPI_GetPresenceDecideDenied(t *testing.T) {
	node := runtime.NewNode(&config.Server{
		Authorizer: config.AuthorizerConfig{
			Rules: []config.AuthorizerRule{
				{Pattern: "dev:secret.**", DenyAll: true},
				{Pattern: "dev:nopres.**", ChannelPolicySpec: config.ChannelPolicySpec{Presence: policyBoolPtr(false)}},
			},
		},
	})
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	_, err := handler.GetPresence(ctx, &serverv2.GetPresenceRequest{Channel: "dev:secret.room"})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "deny_all must fail GetPresence")
	_, err = handler.GetPresence(ctx, &serverv2.GetPresenceRequest{Channel: "dev:nopres.room"})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "presence=false must fail GetPresence")
}

// TestAPI_PublishSessionRequiresCapability verifies session/user
// destinations are capability-gated (session.act / user.fanout).
func TestAPI_PublishSessionRequiresCapability(t *testing.T) {
	node := runtime.NewNode(&config.Server{
		API: config.ServerAPI{Capabilities: []string{"user.fanout"}},
	})
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	_, err := handler.Publish(ctx, &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id: "no-session-act",
				Destination: &serverv2.Publication_Destination{
					Sessions: []string{"sess-x"},
				},
				Payload: &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "x"}},
			},
		},
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "session publish requires session.act")

	// user.fanout without session.act is not enough for user destinations.
	_, err = handler.Publish(ctx, &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{
			{
				Id: "no-session-act-user",
				Destination: &serverv2.Publication_Destination{
					Users: []string{"U"},
				},
				Payload: &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "x"}},
			},
		},
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "user fanout still delivers per-session")
}

// Epoch satisfies the Broker interface epoch capability (no epoch concept).
func (b *probeBroker) Epoch() string { return "" }

// Epoch satisfies the Broker interface epoch capability (no epoch concept).
func (b *failPublishBroker) Epoch() string { return "" }

// --- PRR-02 / D8: the five bare Go-error paths map to gRPC status codes ---
// The raw error stays in the server log (Warn) and the RPC answers with a
// fixed status message; the existing PermissionDenied / ResourceExhausted /
// FailedPrecondition / InvalidArgument mappings are untouched.

// surveyProbeRuntime pins the Survey handler's error mapping against the
// ServerAPIRuntime seam: only the Survey path's methods are stubbed, every
// other call would hit the embedded nil interface (and fail the test loudly).
type surveyProbeRuntime struct {
	runtime.ServerAPIRuntime

	gateAllow bool
	count     int
	countErr  error
	surveyErr error
	asked     int
}

func (f *surveyProbeRuntime) APIDecide(authz.Principal, authz.Action, string) authz.Decision {
	pol := channel.DefaultChannelPolicy()
	pol.Survey = true
	pol.Presence = true
	return authz.Decision{Allow: f.gateAllow, Effects: pol}
}

func (f *surveyProbeRuntime) CountMatchingSubscribers(context.Context, string) (int, error) {
	return f.count, f.countErr
}

func (f *surveyProbeRuntime) Survey(context.Context, string, []byte, time.Duration) (*runtime.SurveyOutcome, error) {
	if f.surveyErr != nil {
		return nil, f.surveyErr
	}
	return &runtime.SurveyOutcome{Asked: f.asked}, nil
}

func (f *surveyProbeRuntime) ChannelPolicy(string) channel.ChannelPolicy {
	return channel.DefaultChannelPolicy()
}

// probeIdentity builds a superadmin-scope identity like apiTestContext, with
// an explicit capability override (dropping survey.bypass_gate sends Survey
// through the gated path).
func probeIdentity(caps authz.Capability) context.Context {
	return WithAPIIdentity(context.Background(), authz.APIIdentity{
		KeyID:      "probe-key",
		Namespaces: []string{"*"},
		Caps:       caps,
	})
}

func TestAPI_Survey_CountFailureMapsToInternal(t *testing.T) {
	handler := NewAPIServiceHandler(&surveyProbeRuntime{
		gateAllow: true,
		countErr:  errors.New("cluster bus down"),
	})
	// Without survey.bypass_gate the Survey takes the gated path, whose count
	// preflight fails here.
	ctx := probeIdentity(authz.DefaultCapabilityCeiling &^ authz.CapSurveyBypassGate)

	_, err := handler.Survey(ctx, &serverv2.SurveyRequest{Channel: "dev:survey.ch"})
	require.Equal(t, codes.Internal, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "survey subscriber count failed")
	require.NotContains(t, status.Convert(err).Message(), "cluster bus down",
		"the raw error must stay in the server log")
}

// NOTE on the payloadBytes → codes.InvalidArgument mapping (added in the
// handler per PRR-02): the branch is defensive — structpb.AsInterface renders
// NaN/Inf as the strings "NaN"/"Infinity" (protobuf v1.36), so
// stream.PublicationFromPayloadV2 cannot be made to fail from any
// wire-constructible Payload, and there is no test for this mapping. The
// other four D8 mappings are pinned below.

func TestAPI_Survey_ExecutionFailureMapsToInternal(t *testing.T) {
	handler := NewAPIServiceHandler(&surveyProbeRuntime{
		gateAllow: true,
		count:     3,
		surveyErr: errors.New("survey registry full"),
	})
	ctx := probeIdentity(authz.DefaultCapabilityCeiling)

	_, err := handler.Survey(ctx, &serverv2.SurveyRequest{Channel: "dev:survey.ch"})
	require.Equal(t, codes.Internal, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "survey execution failed")
	require.NotContains(t, status.Convert(err).Message(), "registry full",
		"the raw error must stay in the server log")
}

// failingPresenceStore makes Get fail so the handler's Presence mapping runs.
type failingPresenceStore struct{}

func (failingPresenceStore) Add(context.Context, string, *occupancy.PresenceInfo) error {
	return nil
}
func (failingPresenceStore) Remove(context.Context, string, string) error { return nil }
func (failingPresenceStore) Get(context.Context, string) (map[string]*occupancy.PresenceInfo, error) {
	return nil, errors.New("presence backend unavailable")
}
func (failingPresenceStore) UpdateData(context.Context, string, string, map[string]string) error {
	return errors.New("presence backend unavailable")
}

func TestAPI_GetPresence_StoreFailureMapsToInternal(t *testing.T) {
	node := runtime.NewNode(nil)
	node.SetPresenceStore(failingPresenceStore{})
	ctx := apiTestContext(node)

	handler := NewAPIServiceHandler(node)
	_, err := handler.GetPresence(ctx, &serverv2.GetPresenceRequest{Channel: "dev:presence.ch"})
	require.Equal(t, codes.Internal, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "presence query failed")
	require.NotContains(t, status.Convert(err).Message(), "presence backend unavailable",
		"the raw error must stay in the server log")
}

// failHistoryBroker fails every History read.
type failHistoryBroker struct {
	failPublishBroker
}

func (b *failHistoryBroker) History(ch string, sinceOffset uint64, limit int) (*stream.HistoryPage, error) {
	return nil, errors.New("history backend unavailable")
}

func TestAPI_GetHistory_BrokerFailureMapsToInternal(t *testing.T) {
	node := runtime.NewNode(nil)
	node.SetBroker(&failHistoryBroker{})
	ctx := apiTestContext(node)

	handler := NewAPIServiceHandler(node)
	_, err := handler.GetHistory(ctx, &serverv2.GetHistoryRequest{Channel: "dev:history.ch", Limit: 10})
	require.Equal(t, codes.Internal, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "history read failed")
	require.NotContains(t, status.Convert(err).Message(), "history backend unavailable",
		"the raw error must stay in the server log")
}

// --- PRR-07: Server API result integrity ---

// TestAPI_Publish_ResultsMixedSuccessAndFailure pins the P0-8 shape end to
// end: one publication with a live session target, an unknown session target,
// and a channel target — one result row per target, the id echoed, the
// position backfilled on the history channel hit, and metadata carried on the
// direct delivery (P1-8).
func TestAPI_Publish_ResultsMixedSuccessAndFailure(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	require.NoError(t, node.Run(ctx))
	handler := NewAPIServiceHandler(node)

	transport := &captureTransport{}
	client, _, err := runtime.NewClient(ctx, node, transport, shared.JSONMarshaler{})
	require.NoError(t, err)
	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id:       "connect-mixed",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{Version: "2.0.0"}},
	}))

	resp, err := handler.Publish(ctx, &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{{
			Id: "mixed-pub",
			Destination: &serverv2.Publication_Destination{
				Sessions: []string{"no-such-session", client.SessionID()},
				Channels: []string{"dev:mixed.results.ch"},
			},
			Payload:  &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "mixed"}},
			Metadata: &sharedv2.Metadata{Entries: map[string]string{"origin": "admin"}},
			Options:  &serverv2.Publication_Options{AddHistory: true},
		}},
	})
	require.NoError(t, err)
	require.Len(t, resp.Results, 1, "one result per publication, in request order")
	result := resp.Results[0]
	require.Equal(t, "mixed-pub", result.Id, "the publication id must be echoed")

	var live, gone, channel *serverv2.TargetResult
	for _, row := range result.Targets {
		switch {
		case row.GetSessionId() == client.SessionID():
			live = row
		case row.GetSessionId() == "no-such-session":
			gone = row
		case row.GetChannel() == "dev:mixed.results.ch":
			channel = row
		}
	}
	require.NotNil(t, live, "the live session target must have a row")
	require.NotNil(t, gone, "the unknown session target must have a row")
	require.NotNil(t, channel, "the channel target must have a row")

	// The live session succeeds without a position (session-directed
	// deliveries have no channel position — P1-8's documented shape).
	require.Nil(t, live.Error)
	require.Nil(t, live.Position)
	// The unknown session reports not-found without failing the RPC.
	require.Equal(t, "BAD_REQUEST", gone.Error.Code)
	// The channel hit carries the history position.
	require.Nil(t, channel.Error)
	require.NotNil(t, channel.Position)
	require.Equal(t, uint64(1), channel.Position.GetOffset())
	require.Equal(t, node.StreamEpoch(), channel.Position.GetStreamEpoch())

	// P1-8: the direct delivery carries the publication metadata.
	require.Eventually(t, func() bool {
		return transportContainsText(transport, "mixed")
	}, 2*time.Second, 20*time.Millisecond, "the session must receive the publication")
	require.True(t, transportContainsText(transport, `"origin":"admin"`),
		"the session-directed Message must carry the metadata")
}

// TestAPI_Publish_EmptyDestinationEchoesId pins the empty-destination row:
// the publication result echoes the id and attempts nothing.
func TestAPI_Publish_EmptyDestinationEchoesId(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	resp, err := handler.Publish(ctx, &serverv2.PublishRequest{
		RequestId: uuid.NewString(),
		Publications: []*serverv2.Publication{{
			Id:          "no-targets",
			Destination: nil,
			Payload:     &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "x"}},
		}},
	})
	require.NoError(t, err)
	require.Len(t, resp.Results, 1)
	require.Equal(t, "no-targets", resp.Results[0].Id)
	require.Empty(t, resp.Results[0].Targets, "an empty destination attempts nothing")
}

// TestAPI_GetHistory_PagingAndLatest covers the PRR-07 §2.2 contract through
// the handler: since-mode paging with the +1 cursor and empty-page echo,
// latest-mode tail windows without a cursor, and latest ignoring since (no
// epoch check).
func TestAPI_GetHistory_PagingAndLatest(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	require.NoError(t, node.Run(ctx))
	handler := NewAPIServiceHandler(node)

	for _, text := range []string{"m1", "m2", "m3", "m4", "m5"} {
		_, err := node.Publish("dev:page.ch", &stream.Publication{Payload: []byte(text), Kind: stream.PayloadKindText})
		require.NoError(t, err)
	}

	// since page 1: o1,o2 with the exact cursor (last offset + 1) and has_more.
	resp, err := handler.GetHistory(ctx, &serverv2.GetHistoryRequest{Channel: "dev:page.ch", Limit: 2})
	require.NoError(t, err)
	require.Len(t, resp.Publications, 2)
	require.Equal(t, "m1", resp.Publications[0].Payload.GetText())
	require.Equal(t, uint64(3), resp.NextSince.GetOffset())
	require.Equal(t, node.StreamEpoch(), resp.NextSince.GetStreamEpoch())
	require.True(t, resp.HasMore)
	require.False(t, resp.Gap)

	// next page from the cursor: o3,o4.
	off := resp.NextSince.GetOffset()
	resp, err = handler.GetHistory(ctx, &serverv2.GetHistoryRequest{
		Channel: "dev:page.ch", Since: &sharedv2.Position{Offset: &off}, Limit: 2,
	})
	require.NoError(t, err)
	require.Len(t, resp.Publications, 2)
	require.Equal(t, "m3", resp.Publications[0].Payload.GetText())
	require.Equal(t, uint64(5), resp.NextSince.GetOffset())
	require.True(t, resp.HasMore)

	// the tail page: o5 only, nothing newer.
	off = resp.NextSince.GetOffset()
	resp, err = handler.GetHistory(ctx, &serverv2.GetHistoryRequest{
		Channel: "dev:page.ch", Since: &sharedv2.Position{Offset: &off}, Limit: 2,
	})
	require.NoError(t, err)
	require.Len(t, resp.Publications, 1)
	require.Equal(t, "m5", resp.Publications[0].Payload.GetText())
	require.False(t, resp.HasMore)
	require.Equal(t, uint64(6), resp.NextSince.GetOffset())

	// an empty page echoes the cursor.
	off = resp.NextSince.GetOffset()
	resp, err = handler.GetHistory(ctx, &serverv2.GetHistoryRequest{
		Channel: "dev:page.ch", Since: &sharedv2.Position{Offset: &off}, Limit: 2,
	})
	require.NoError(t, err)
	require.Empty(t, resp.Publications)
	require.False(t, resp.HasMore)
	require.Equal(t, uint64(6), resp.NextSince.GetOffset(), "an empty page echoes the requested offset")

	// latest mode: the newest 2 in ascending order, no cursor set, older
	// entries exist.
	respL, err := handler.GetHistory(ctx, &serverv2.GetHistoryRequest{Channel: "dev:page.ch", Limit: 2, Latest: true})
	require.NoError(t, err)
	require.Len(t, respL.Publications, 2)
	require.Equal(t, "m4", respL.Publications[0].Payload.GetText())
	require.Equal(t, "m5", respL.Publications[1].Payload.GetText())
	require.Nil(t, respL.NextSince, "latest mode never sets a forward cursor")
	require.True(t, respL.HasMore, "older retained entries exist")

	// latest with a limit beyond the retained range: everything, nothing
	// older.
	respL, err = handler.GetHistory(ctx, &serverv2.GetHistoryRequest{Channel: "dev:page.ch", Limit: 10, Latest: true})
	require.NoError(t, err)
	require.Len(t, respL.Publications, 5)
	require.False(t, respL.HasMore)

	// latest ignores since: a stale epoch is not validated in this mode.
	_, err = handler.GetHistory(ctx, &serverv2.GetHistoryRequest{
		Channel: "dev:page.ch", Limit: 2, Latest: true, Since: &sharedv2.Position{StreamEpoch: "stale-epoch"},
	})
	require.NoError(t, err, "latest mode ignores since and skips the epoch check")
}

// TestAPI_GetHistory_GapExposed pins the gap fields on the response: a head
// that was trimmed reports HEAD_TRIMMED and an unverifiable positive offset
// on an empty channel reports EMPTY_EXPIRED. D14 is pinned by compilation:
// HistoryPublication carries no id field at all.
func TestAPI_GetHistory_GapExposed(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	require.NoError(t, node.Run(ctx))
	handler := NewAPIServiceHandler(node)

	// A small ring keeps only the newest two entries.
	for i := 0; i < 3; i++ {
		_, err := node.Publish("dev:gap.ch", &stream.Publication{
			Payload:     []byte{byte('a' + i)},
			Kind:        stream.PayloadKindBinary,
			HistorySize: 2,
		})
		require.NoError(t, err)
	}
	off := uint64(1)
	resp, err := handler.GetHistory(ctx, &serverv2.GetHistoryRequest{Channel: "dev:gap.ch", Since: &sharedv2.Position{Offset: &off}})
	require.NoError(t, err)
	require.Len(t, resp.Publications, 2)
	require.True(t, resp.Gap, "the trimmed head must surface on the response")
	require.Equal(t, sharedv2.GapReason_GAP_REASON_HEAD_TRIMMED, resp.GapReason)

	// A positive offset on a channel that never published cannot be proven
	// covered.
	off2 := uint64(7)
	resp2, err := handler.GetHistory(ctx, &serverv2.GetHistoryRequest{Channel: "dev:never.ch", Since: &sharedv2.Position{Offset: &off2}})
	require.NoError(t, err)
	require.Empty(t, resp2.Publications)
	require.True(t, resp2.Gap)
	require.Equal(t, sharedv2.GapReason_GAP_REASON_EMPTY_EXPIRED, resp2.GapReason)
}

// TestAPI_GetPresence_OccupancyAndTruncated pins P1-14: occupancy counts the
// whole channel (including truncated-away clients) and truncated reports the
// policy cut truthfully.
func TestAPI_GetPresence_OccupancyAndTruncated(t *testing.T) {
	limit := 1
	node := runtime.NewNode(&config.Server{
		Authorizer: config.AuthorizerConfig{
			Rules: []config.AuthorizerRule{{
				Pattern:           "dev:presence.cap.**",
				ChannelPolicySpec: config.ChannelPolicySpec{PresenceSnapshotLimit: &limit},
			}},
		},
	})
	require.NoError(t, node.Run(context.Background()))
	handler := NewAPIServiceHandler(node)

	connectAndSubscribe := func(t *testing.T, id string) *captureTransport {
		t.Helper()
		transport := &captureTransport{}
		client, _, err := runtime.NewClient(context.Background(), node, transport, shared.JSONMarshaler{})
		require.NoError(t, err)
		require.NoError(t, client.HandleMessage(context.Background(), &clientpb.InboundMessage{
			Id:       "connect-" + id,
			Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{Version: "2.0.0"}},
		}))
		require.NoError(t, client.HandleMessage(context.Background(), &clientpb.InboundMessage{
			Id: "sub-" + id,
			Envelope: &clientpb.InboundMessage_Subscribe{Subscribe: &clientpb.Subscribe{
				Subscriptions: []*clientpb.Subscription{{Channel: "dev:presence.cap.room"}},
			}},
		}))
		return transport
	}
	connectAndSubscribe(t, "a")
	connectAndSubscribe(t, "b")

	// Without presence.large_snapshot the snapshot is capped at 1 — and the
	// truncated-away client still counts in occupancy.
	limited := probeIdentity(authz.DefaultCapabilityCeiling &^ authz.CapPresenceLargeSnapshot)
	resp, err := handler.GetPresence(limited, &serverv2.GetPresenceRequest{Channel: "dev:presence.cap.room"})
	require.NoError(t, err)
	require.Len(t, resp.Clients, 1)
	require.Equal(t, int32(2), resp.GetOccupancy(), "occupancy includes the truncated-away client")
	require.True(t, resp.GetTruncated())

	// With the bit the snapshot stays full.
	full, err := handler.GetPresence(apiTestContext(node), &serverv2.GetPresenceRequest{Channel: "dev:presence.cap.room"})
	require.NoError(t, err)
	require.Len(t, full.Clients, 2)
	require.Equal(t, int32(2), full.GetOccupancy())
	require.False(t, full.GetTruncated())
}

// TestAPI_Disconnect_InvalidCodeRejected pins P1-16: only 0, 3000, and
// 3500-3516 are accepted; everything else is InvalidArgument with a fixed
// message that never echoes the rejected value.
func TestAPI_Disconnect_InvalidCodeRejected(t *testing.T) {
	node := runtime.NewNode(nil)
	ctx := apiTestContext(node)
	handler := NewAPIServiceHandler(node)

	for _, code := range []uint32{1, 2999, 3001, 3499, 3517, 4000} {
		_, err := handler.Disconnect(ctx, &serverv2.DisconnectRequest{Sessions: []string{"sess-x"}, Code: code})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "code %d", code)
		if code >= 1000 {
			require.NotContains(t, status.Convert(err).Message(), strconv.FormatUint(uint64(code), 10),
				"the message must not echo the rejected value (code %d)", code)
		}
	}

	// Valid codes reach the delivery path (not-found here, not an RPC error).
	for _, code := range []uint32{0, 3000, 3500, 3516} {
		resp, err := handler.Disconnect(ctx, &serverv2.DisconnectRequest{Sessions: []string{"sess-not-there"}, Code: code})
		require.NoError(t, err, "code %d", code)
		require.False(t, resp.Results["sess-not-there"])
	}
}

// TestAPI_Survey_AskedReported pins the asked passthrough: the response
// carries the runtime's asked aggregate (P1-15).
func TestAPI_Survey_AskedReported(t *testing.T) {
	handler := NewAPIServiceHandler(&surveyProbeRuntime{gateAllow: true, asked: 7})
	ctx := probeIdentity(authz.DefaultCapabilityCeiling)

	resp, err := handler.Survey(ctx, &serverv2.SurveyRequest{Channel: "dev:survey.ch"})
	require.NoError(t, err)
	require.Equal(t, int32(7), resp.GetAsked())
	require.Empty(t, resp.GetResults())
}

// channelsProbeRuntime fails only the channel listing (GetChannels error
// mapping probe).
type channelsProbeRuntime struct {
	runtime.ServerAPIRuntime
	err error
}

func (f *channelsProbeRuntime) Channels(context.Context) ([]runtime.ChannelInfo, error) {
	return nil, f.err
}

// TestAPI_GetChannels_StoreFailureMapsToInternal pins the last D8 leak:
// GetChannels maps a raw listing failure to a fixed Internal message while
// the raw error stays in the server log.
func TestAPI_GetChannels_StoreFailureMapsToInternal(t *testing.T) {
	handler := NewAPIServiceHandler(&channelsProbeRuntime{err: errors.New("query store down")})
	ctx := probeIdentity(authz.DefaultCapabilityCeiling)

	_, err := handler.GetChannels(ctx, &serverv2.GetChannelsRequest{})
	require.Equal(t, codes.Internal, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "channel listing failed")
	require.NotContains(t, status.Convert(err).Message(), "query store down",
		"the raw error must stay in the server log")
}

func (b *failPublishBroker) HistorySinceTime(ch string, sinceTimeMs int64, limit int) (*stream.HistoryPage, error) {
	return nil, nil
}

func (b *probeBroker) HistorySinceTime(ch string, sinceTimeMs int64, limit int) (*stream.HistoryPage, error) {
	return nil, nil
}
