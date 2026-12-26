package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	proxypb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/proxy/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

func TestNewHTTPProxy(t *testing.T) {
	cfg := &ProxyConfig{
		Name:     "test-http",
		Endpoint: "http://example.com/rpc",
		HTTP: &HTTPProxyConfig{
			TLS: &TLSConfig{
				InsecureSkipVerify: true,
			},
			Headers: map[string]string{
				"X-Custom": "value",
			},
		},
	}

	p, err := NewHTTPProxy(cfg)
	require.NoError(t, err)
	assert.NotNil(t, p)
	assert.Equal(t, "test-http", p.Name())
	assert.NoError(t, p.Close())
}

func TestHTTPProxy_RPC(t *testing.T) {
	// Create a test HTTP server
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Verify request
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "application/json", r.Header.Get("Content-Type"))

		// Parse request body
		var reqBody map[string]interface{}
		err := json.NewDecoder(r.Body).Decode(&reqBody)
		require.NoError(t, err)

		// Build response using JSON directly with new Payload structure
		respJSON := `{
			"id": "` + reqBody["id"].(string) + `",
			"payload": {
				"json": {"result": "success"}
			}
		}`

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(respJSON))
	}))
	defer server.Close()

	cfg := &ProxyConfig{
		Name:     "test-http",
		Endpoint: server.URL,
		HTTP:     &HTTPProxyConfig{},
	}

	p, err := NewHTTPProxy(cfg)
	require.NoError(t, err)
	defer func() { _ = p.Close() }()

	ctx := context.Background()

	// Create Payload
	s, _ := structpb.NewStruct(map[string]interface{}{"input": "data"})
	req := &RPCProxyRequest{
		ID:      "req-123",
		Channel: "test.channel",
		Method:  "testMethod",
		Payload: &sharedv2.Payload{
			Data: &sharedv2.Payload_Json{
				Json: s,
			},
		},
	}

	resp, err := p.RPC(ctx, req)
	require.NoError(t, err)
	assert.NotNil(t, resp.Payload)
}

func TestHTTPProxy_Timeout(t *testing.T) {
	// Create a test server that delays response
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	cfg := &ProxyConfig{
		Name:     "test-timeout",
		Endpoint: server.URL,
		Timeout:  50 * time.Millisecond,
		HTTP:     &HTTPProxyConfig{},
	}

	p, err := NewHTTPProxy(cfg)
	require.NoError(t, err)
	defer func() { _ = p.Close() }()

	ctx := context.Background()
	s, _ := structpb.NewStruct(map[string]interface{}{})
	req := &RPCProxyRequest{
		ID:      "req-timeout",
		Channel: "test",
		Method:  "test",
		Payload: &sharedv2.Payload{
			Data: &sharedv2.Payload_Json{
				Json: s,
			},
		},
	}

	_, err = p.RPC(ctx, req)
	assert.Error(t, err)
}

func TestNewGRPCProxy(t *testing.T) {
	// Create a test gRPC server
	lis, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)

	server := grpc.NewServer()
	proxypb.RegisterProxyServiceServer(server, &mockGRPCServer{})
	go func() { _ = server.Serve(lis) }()
	defer server.Stop()

	cfg := &ProxyConfig{
		Name:     "test-grpc",
		Endpoint: lis.Addr().String(),
		GRPC: &GRPCProxyConfig{
			Insecure: true,
		},
	}

	p, err := NewGRPCProxy(cfg)
	require.NoError(t, err)
	assert.NotNil(t, p)
	assert.Equal(t, "test-grpc", p.Name())
	assert.NoError(t, p.Close())
}

func TestGRPCProxy_RPC(t *testing.T) {
	// Create a test gRPC server
	lis, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)

	expectedReq := &proxypb.RPCRequest{}
	serverReady := make(chan struct{})

	mockSrv := &mockGRPCServer{
		handler: func(ctx context.Context, req *proxypb.RPCRequest) (*proxypb.RPCResponse, error) {
			expectedReq = req
			close(serverReady)

			// Create response payload
			s, _ := structpb.NewStruct(map[string]interface{}{"result": "grpc-success"})

			return &proxypb.RPCResponse{
				Id: req.Id,
				Payload: &sharedv2.Payload{
					Data: &sharedv2.Payload_Json{
						Json: s,
					},
				},
			}, nil
		},
	}

	s := grpc.NewServer()
	proxypb.RegisterProxyServiceServer(s, mockSrv)
	go func() { _ = s.Serve(lis) }()
	defer s.Stop()

	cfg := &ProxyConfig{
		Name:     "test-grpc",
		Endpoint: lis.Addr().String(),
		GRPC: &GRPCProxyConfig{
			Insecure: true,
		},
	}

	p, err := NewGRPCProxy(cfg)
	require.NoError(t, err)
	defer func() { _ = p.Close() }()

	ctx := context.Background()

	// Create request payload
	reqPayload, _ := structpb.NewStruct(map[string]interface{}{"input": "grpc-data"})
	req := &RPCProxyRequest{
		ID:      "req-grpc-123",
		Channel: "grpc.channel",
		Method:  "grpcMethod",
		Payload: &sharedv2.Payload{
			Data: &sharedv2.Payload_Json{
				Json: reqPayload,
			},
		},
	}

	resp, err := p.RPC(ctx, req)
	require.NoError(t, err)

	// Wait for server to process
	<-serverReady

	assert.NotNil(t, resp.Payload)
	assert.Equal(t, "req-grpc-123", expectedReq.Id)
	assert.Equal(t, "grpc.channel", expectedReq.Channel)
	assert.Equal(t, "grpcMethod", expectedReq.Method)
}

// mockGRPCServer is a mock implementation of proxypb.ProxyServiceServer.
type mockGRPCServer struct {
	proxypb.UnimplementedProxyServiceServer
	handler func(context.Context, *proxypb.RPCRequest) (*proxypb.RPCResponse, error)
	// authHandler backs Authenticate (nil = not implemented); used by the
	// auth_timeout selection tests to delay the auth answer.
	authHandler func(context.Context, *proxypb.AuthenticateRequest) (*proxypb.AuthenticateResponse, error)
}

func (m *mockGRPCServer) RPC(ctx context.Context, req *proxypb.RPCRequest) (*proxypb.RPCResponse, error) {
	if m.handler != nil {
		return m.handler(ctx, req)
	}
	return &proxypb.RPCResponse{}, nil
}

func (m *mockGRPCServer) Authenticate(ctx context.Context, req *proxypb.AuthenticateRequest) (*proxypb.AuthenticateResponse, error) {
	if m.authHandler != nil {
		return m.authHandler(ctx, req)
	}
	return nil, fmt.Errorf("not implemented")
}

func (m *mockGRPCServer) SubscribeAcl(ctx context.Context, req *proxypb.SubscribeAclRequest) (*proxypb.SubscribeAclResponse, error) {
	return nil, fmt.Errorf("not implemented")
}

func (m *mockGRPCServer) OnConnected(ctx context.Context, req *proxypb.OnConnectedRequest) (*proxypb.OnConnectedResponse, error) {
	return nil, fmt.Errorf("not implemented")
}

func (m *mockGRPCServer) OnSubscribed(ctx context.Context, req *proxypb.OnSubscribedRequest) (*proxypb.OnSubscribedResponse, error) {
	return nil, fmt.Errorf("not implemented")
}

func (m *mockGRPCServer) OnUnsubscribed(ctx context.Context, req *proxypb.OnUnsubscribedRequest) (*proxypb.OnUnsubscribedResponse, error) {
	return nil, fmt.Errorf("not implemented")
}

func (m *mockGRPCServer) OnDisconnected(ctx context.Context, req *proxypb.OnDisconnectedRequest) (*proxypb.OnDisconnectedResponse, error) {
	return nil, fmt.Errorf("not implemented")
}

func TestRPCProxyRequest_ToProtoRequest(t *testing.T) {
	s, _ := structpb.NewStruct(map[string]interface{}{"data": "test"})

	req := &RPCProxyRequest{
		ID:        "test-id",
		ClientID:  "client-1",
		SessionID: "session-1",
		UserID:    "user-1",
		Channel:   "test.channel",
		Method:    "testMethod",
		Payload: &sharedv2.Payload{
			Data: &sharedv2.Payload_Json{
				Json: s,
			},
		},
		Meta: map[string]string{
			"key": "value",
		},
	}

	protoReq, err := req.ToProtoRequest()
	require.NoError(t, err)

	assert.Equal(t, "test-id", protoReq.Id)
	assert.Equal(t, "test.channel", protoReq.Channel)
	assert.Equal(t, "testMethod", protoReq.Method)
	assert.Equal(t, "user-1", protoReq.UserId, "user identity must be serialized for per-user authorization")
	assert.Equal(t, "session-1", protoReq.SessionId, "session identity must be serialized for per-user authorization")
	assert.Equal(t, "client-1", protoReq.ClientId, "client identity must be serialized for per-user authorization")
	assert.NotNil(t, protoReq.Payload)
}

// TestRPCProxyRequest_ToProtoRequest_IdentityRoundTrip locks the wire contract
// of the RPCRequest identity fields: after a binary serialization round-trip
// (what the gRPC transport sends) the user/session/client identity must still
// be present so proxy backends can authorize RPCs per user.
func TestRPCProxyRequest_ToProtoRequest_IdentityRoundTrip(t *testing.T) {
	req := &RPCProxyRequest{
		ID:        "test-id",
		UserID:    "u1",
		SessionID: "s1",
		ClientID:  "c1",
		Channel:   "test.channel",
		Method:    "testMethod",
	}

	protoReq, err := req.ToProtoRequest()
	require.NoError(t, err)

	wire, err := proto.Marshal(protoReq)
	require.NoError(t, err)

	var decoded proxypb.RPCRequest
	require.NoError(t, proto.Unmarshal(wire, &decoded))

	assert.Equal(t, "u1", decoded.UserId)
	assert.Equal(t, "s1", decoded.SessionId)
	assert.Equal(t, "c1", decoded.ClientId)
}

func TestFromProtoReply(t *testing.T) {
	s, _ := structpb.NewStruct(map[string]interface{}{"result": "ok"})

	reply := &proxypb.RPCResponse{
		Id: "reply-id",
		Payload: &sharedv2.Payload{
			Data: &sharedv2.Payload_Json{
				Json: s,
			},
		},
	}

	resp, err := FromProtoReply(reply)
	require.NoError(t, err)

	assert.NotNil(t, resp.Payload)
	assert.Nil(t, resp.Error)
}

func TestFromProtoReply_Nil(t *testing.T) {
	resp, err := FromProtoReply(nil)
	require.NoError(t, err)

	assert.NotNil(t, resp)
	assert.Nil(t, resp.Payload)
	assert.Nil(t, resp.Error)
}

// TestHTTPProxy_AuthTimeoutSelection pins the S1M-03 timeout split: the
// $authenticate call is bounded by auth_timeout while the RPC call keeps the
// (longer) timeout. A backend that answers after the auth window but within
// the RPC window is reachable by RPC and times Authenticate out.
func TestHTTPProxy_AuthTimeoutSelection(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(250 * time.Millisecond)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer server.Close()

	cfg := &ProxyConfig{
		Name:        "test-auth-timeout",
		Endpoint:    server.URL,
		Timeout:     2 * time.Second,
		AuthTimeout: 50 * time.Millisecond,
		HTTP:        &HTTPProxyConfig{},
	}
	p, err := NewHTTPProxy(cfg)
	require.NoError(t, err)
	defer func() { _ = p.Close() }()

	ctx := context.Background()

	authReq := &AuthenticateProxyRequest{ClientID: "client-1", Token: "tok"}
	_, err = p.Authenticate(ctx, authReq)
	require.Error(t, err, "authenticate must hit the auth_timeout deadline")

	s, _ := structpb.NewStruct(map[string]interface{}{"input": "data"})
	rpcReq := &RPCProxyRequest{
		ID:      "req-auth-split",
		Channel: "test",
		Method:  "test",
		Payload: &sharedv2.Payload{Data: &sharedv2.Payload_Json{Json: s}},
	}
	resp, err := p.RPC(ctx, rpcReq)
	require.NoError(t, err, "rpc must keep the longer timeout")
	require.NotNil(t, resp)
}

// TestHTTPProxy_DefaultAuthTimeout pins the default resolution: an
// unconfigured auth_timeout (zero) resolves to DefaultAuthTimeout at
// construction, and an explicit value is kept.
func TestHTTPProxy_DefaultAuthTimeout(t *testing.T) {
	defaultCfg := &ProxyConfig{Name: "p-default", Endpoint: "http://example.com/rpc", HTTP: &HTTPProxyConfig{}}
	p, err := NewHTTPProxy(defaultCfg)
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	assert.Equal(t, DefaultAuthTimeout, p.authTimeout, "zero auth_timeout resolves to the default")

	explicit := &ProxyConfig{Name: "p-explicit", Endpoint: "http://example.com/rpc", AuthTimeout: 3 * time.Second, HTTP: &HTTPProxyConfig{}}
	p, err = NewHTTPProxy(explicit)
	require.NoError(t, err)
	defer func() { _ = p.Close() }()
	assert.Equal(t, 3*time.Second, p.authTimeout)
}

// TestProxyConfig_ValidateRejectsNegativeAuthTimeout pins the S1M-03
// validation: a negative auth_timeout is a Validate error, zero (unconfigured)
// and positive values pass.
func TestProxyConfig_ValidateRejectsNegativeAuthTimeout(t *testing.T) {
	negative := &ProxyConfig{Name: "p-neg", Endpoint: "127.0.0.1:1", AuthTimeout: -time.Second}
	err := negative.Validate()
	require.ErrorContains(t, err, "auth_timeout must be positive")

	assert.NoError(t, (&ProxyConfig{Name: "p-zero", Endpoint: "127.0.0.1:1"}).Validate())
	assert.NoError(t, (&ProxyConfig{Name: "p-pos", Endpoint: "127.0.0.1:1", AuthTimeout: time.Second}).Validate())
}

// TestProxyConfig_ValidateAuthCacheTTLBounds pins the S1M-15 validation
// (design §3.3:326): auth_cache_ttl must sit in [0, MaxAuthCacheTTL] — 0 is
// the disabled default, 60s is the documented cap, anything above or below
// is a startup error.
func TestProxyConfig_ValidateAuthCacheTTLBounds(t *testing.T) {
	assert.NoError(t, (&ProxyConfig{Name: "p-off", Endpoint: "127.0.0.1:1"}).Validate(),
		"unconfigured (0) keeps the cache disabled and validates")
	assert.NoError(t, (&ProxyConfig{Name: "p-max", Endpoint: "127.0.0.1:1", AuthCacheTTL: MaxAuthCacheTTL}).Validate(),
		"the 60s cap itself is allowed")

	over := &ProxyConfig{Name: "p-over", Endpoint: "127.0.0.1:1", AuthCacheTTL: MaxAuthCacheTTL + time.Second}
	err := over.Validate()
	require.ErrorContains(t, err, "auth_cache_ttl must be between 0 (disabled) and")

	negative := &ProxyConfig{Name: "p-neg", Endpoint: "127.0.0.1:1", AuthCacheTTL: -time.Second}
	require.ErrorContains(t, negative.Validate(), "auth_cache_ttl must be between 0 (disabled) and")
}

// TestGRPCProxy_AuthTimeoutSelection pins the same S1M-03 split on the gRPC
// transport: Authenticate rides the auth_timeout deadline, RPC keeps the
// longer timeout.
func TestGRPCProxy_AuthTimeoutSelection(t *testing.T) {
	mock := &mockGRPCServer{
		authHandler: func(ctx context.Context, req *proxypb.AuthenticateRequest) (*proxypb.AuthenticateResponse, error) {
			time.Sleep(250 * time.Millisecond)
			return &proxypb.AuthenticateResponse{}, nil
		},
		handler: func(ctx context.Context, req *proxypb.RPCRequest) (*proxypb.RPCResponse, error) {
			return &proxypb.RPCResponse{Id: req.Id}, nil
		},
	}
	lis, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)
	s := grpc.NewServer()
	proxypb.RegisterProxyServiceServer(s, mock)
	go func() { _ = s.Serve(lis) }()
	defer s.Stop()

	cfg := &ProxyConfig{
		Name:        "test-grpc-auth-timeout",
		Endpoint:    lis.Addr().String(),
		Timeout:     2 * time.Second,
		AuthTimeout: 50 * time.Millisecond,
		GRPC: &GRPCProxyConfig{
			Insecure: true,
		},
	}
	p, err := NewGRPCProxy(cfg)
	require.NoError(t, err)
	defer func() { _ = p.Close() }()

	ctx := context.Background()
	_, err = p.Authenticate(ctx, &AuthenticateProxyRequest{ClientID: "client-1", Token: "tok"})
	require.Error(t, err, "authenticate must hit the auth_timeout deadline")

	reqPayload, _ := structpb.NewStruct(map[string]interface{}{"input": "grpc-data"})
	resp, err := p.RPC(ctx, &RPCProxyRequest{
		ID:      "req-grpc-auth-split",
		Channel: "test",
		Method:  "test",
		Payload: &sharedv2.Payload{Data: &sharedv2.Payload_Json{Json: reqPayload}},
	})
	require.NoError(t, err, "rpc keeps the longer timeout")
	require.NotNil(t, resp)
}

// TestServiceProxy_WithAuthTimeout pins the S1M-03 acceptance follow-up: the
// service-type proxy applies the authenticate-specific auth_timeout the same
// way HTTPProxy/GRPCProxy do — bounded when the caller has no deadline,
// untouched when it already has one.
func TestServiceProxy_WithAuthTimeout(t *testing.T) {
	assert := assert.New(t)
	p := &ServiceProxy{authTimeout: 50 * time.Millisecond}

	ctx, cancel := p.withAuthTimeout(context.Background())
	defer cancel()
	_, ok := ctx.Deadline()
	assert.True(ok, "no-deadline context gets the auth timeout")

	bounded, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	kept, keepCancel := p.withAuthTimeout(bounded)
	defer keepCancel()
	assert.Equal(bounded, kept, "an existing deadline is not replaced")
}
