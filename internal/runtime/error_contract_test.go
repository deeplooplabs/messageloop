package runtime

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/deeplooplabs/messageloop/internal/config"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// metadataChannel returns the Error.metadata "channel" entry (D16 subject key).
func metadataChannel(errEnv *sharedpb.Error) string {
	if errEnv == nil || errEnv.GetMetadata() == nil {
		return ""
	}
	v := errEnv.GetMetadata().GetFields()["channel"]
	if v == nil {
		return ""
	}
	return v.GetStringValue()
}

// requireErrorFrame decodes exactly one expected frame at index i and asserts
// it is the given error code with the channel in metadata.
func requireChannelErrorFrame(t *testing.T, transport *capturingTransport, index int, code string, wantChannel string) *sharedpb.Error {
	t.Helper()
	msgs := transport.snapshotMessages()
	require.Greater(t, len(msgs), index, "expected at least %d frames on the transport", index+1)
	var out clientpb.OutboundMessage
	require.NoError(t, (JSONMarshaler{}).Unmarshal(msgs[index], &out))
	errEnv := out.GetError()
	require.NotNil(t, errEnv, "frame %d must be a top-level error envelope", index)
	require.Equal(t, code, errEnv.GetCode())
	if wantChannel != "" {
		require.Equal(t, wantChannel, metadataChannel(errEnv),
			"the %s denial must name its channel in Error.metadata (D16)", code)
	}
	return errEnv
}

// TestErrorContract_SubscribePublishDenialsCarryChannelMetadata pins D16 for
// the two single-channel ACL denials (P1-10's original subscribe case and the
// matching publish case): the fixed message stays, the channel moves into
// Error.metadata.
func TestErrorContract_SubscribePublishDenialsCarryChannelMetadata(t *testing.T) {
	ctx := context.Background()
	node := NewNode(&config.Server{
		Authorizer: config.AuthorizerConfig{
			Rules: []config.AuthorizerRule{
				{Pattern: "locked.**", DenyAll: true},
			},
		},
	})
	require.NoError(t, node.Run(ctx))
	client, transport := connectClient(t, node)

	// Subscribe: the denial envelope names the channel.
	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "sub-1",
		Envelope: &clientpb.InboundMessage_Subscribe{
			Subscribe: &clientpb.Subscribe{Subscriptions: []*clientpb.Subscription{{Channel: "locked.room"}}},
		},
	}))
	requireChannelErrorFrame(t, transport, 0, "PERMISSION_DENIED", "locked.room")
	assert.Zero(t, node.Hub().NumSubscribers("locked.room"))

	// Publish: the denial envelope names the channel too.
	transport.resetMessages()
	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "pub-1",
		Envelope: &clientpb.InboundMessage_Publish{
			Publish: &clientpb.Publish{Channel: "locked.room", Payload: &sharedpb.Payload{Data: &sharedpb.Payload_Text{Text: "x"}}},
		},
	}))
	errEnv := requireChannelErrorFrame(t, transport, 0, "PERMISSION_DENIED", "locked.room")
	assert.Equal(t, "publish denied by ACL rule", errEnv.GetMessage())
}

// TestErrorContract_PresenceQueryDenialsCarryChannelMetadata pins D16 for the
// three presence-query rejections: coverage, channel policy and ACL.
func TestErrorContract_PresenceQueryDenialsCarryChannelMetadata(t *testing.T) {
	t.Run("coverage denial", func(t *testing.T) {
		ctx := context.Background()
		node := NewNode(nil)
		require.NoError(t, node.Run(ctx))
		client, transport := connectClient(t, node)
		require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
			Id: "sub-1",
			Envelope: &clientpb.InboundMessage_Subscribe{
				Subscribe: &clientpb.Subscribe{Subscriptions: []*clientpb.Subscription{{Channel: "open.ch"}}},
			},
		}))
		transport.resetMessages()

		require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
			Id:       "pq-1",
			Envelope: &clientpb.InboundMessage_PresenceQuery{PresenceQuery: &clientpb.PresenceQuery{Channel: "other.ch"}},
		}))
		errEnv := requireChannelErrorFrame(t, transport, 0, "PERMISSION_DENIED", "other.ch")
		assert.Equal(t, "presence query denied: channel not covered by session", errEnv.GetMessage())
	})

	t.Run("policy denial", func(t *testing.T) {
		ctx := context.Background()
		node := NewNode(&config.Server{
			Authorizer: config.AuthorizerConfig{
				Default: config.ChannelPolicySpec{Presence: policyBoolPtr(false)},
			},
		})
		require.NoError(t, node.Run(ctx))
		client, transport := connectClient(t, node)
		// The subscription itself is unaffected by presence=false; coverage
		// passes, the policy gate denies the query.
		require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
			Id: "sub-1",
			Envelope: &clientpb.InboundMessage_Subscribe{
				Subscribe: &clientpb.Subscribe{Subscriptions: []*clientpb.Subscription{{Channel: "nopresence.ch"}}},
			},
		}))
		transport.resetMessages()

		require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
			Id:       "pq-2",
			Envelope: &clientpb.InboundMessage_PresenceQuery{PresenceQuery: &clientpb.PresenceQuery{Channel: "nopresence.ch"}},
		}))
		errEnv := requireChannelErrorFrame(t, transport, 0, "POLICY_DENIED", "nopresence.ch")
		assert.Equal(t, "presence query denied by channel policy", errEnv.GetMessage())
	})

	t.Run("ACL denial", func(t *testing.T) {
		ctx := context.Background()
		node := NewNode(&config.Server{
			Authorizer: config.AuthorizerConfig{
				Rules: []config.AuthorizerRule{
					{Pattern: "secret.**", DenyAll: true},
				},
			},
		})
		require.NoError(t, node.Run(ctx))
		client, transport := connectClient(t, node)
		// Subscribe would be denied by the same rule, so the coverage is
		// seeded directly in the hub — the query (not the subscription) is
		// the thing under test.
		require.NoError(t, node.AddSubscription(ctx, "secret.room", NewSubscriber(client, false)))
		transport.resetMessages()

		require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
			Id:       "pq-3",
			Envelope: &clientpb.InboundMessage_PresenceQuery{PresenceQuery: &clientpb.PresenceQuery{Channel: "secret.room"}},
		}))
		errEnv := requireChannelErrorFrame(t, transport, 0, "PERMISSION_DENIED", "secret.room")
		assert.Equal(t, "presence query denied by ACL rule", errEnv.GetMessage())
	})
}

// TestErrorContract_SurveyDenialsCarryChannelMetadata pins D16 for the two
// per-channel survey rejections sent through sendSurveyError: the coverage
// refusal and the ACL refusal.
func TestErrorContract_SurveyDenialsCarryChannelMetadata(t *testing.T) {
	t.Run("coverage denial", func(t *testing.T) {
		ctx := context.Background()
		node := surveyOpenNode(t, "cov")
		client, transport := newSurveyTestClient(t, node, "cov.a.ch")

		require.NoError(t, client.HandleMessage(ctx, surveyRequestMessage("cov.b.ch", 300)))
		errEnv := requireChannelErrorFrame(t, transport, 0, "PERMISSION_DENIED", "cov.b.ch")
		assert.Equal(t, "survey denied: channel not covered by session", errEnv.GetMessage())
	})

	t.Run("ACL denial", func(t *testing.T) {
		ctx := context.Background()
		node := NewNode(&config.Server{
			Authorizer: config.AuthorizerConfig{
				Default: config.ChannelPolicySpec{Survey: policyBoolPtr(true)},
				Rules: []config.AuthorizerRule{
					{Pattern: "aclsrv.**", AllowSurvey: []string{"alice"}},
				},
			},
		})
		require.NoError(t, node.Run(ctx))
		client, transport := newSurveyTestClient(t, node, "aclsrv.ch")

		require.NoError(t, client.HandleMessage(ctx, surveyRequestMessage("aclsrv.ch", 300)))
		errEnv := requireChannelErrorFrame(t, transport, 0, "PERMISSION_DENIED", "aclsrv.ch")
		assert.Equal(t, "survey denied by ACL rule", errEnv.GetMessage())
	})
}

// TestErrorContract_UnknownAndEmptyEnvelopeAreSoftErrors pins D19: an inbound
// frame that decodes but carries no known envelope member — a wire-unknown
// member or a bare {"id": ...} — is answered with a BAD_REQUEST soft error
// echoing the envelope ID, and the connection stays up (3501 is gone).
func TestErrorContract_UnknownAndEmptyEnvelopeAreSoftErrors(t *testing.T) {
	ctx := context.Background()
	node := NewNode(nil)
	require.NoError(t, node.Run(ctx))
	client, transport := connectClient(t, node)

	cases := []struct {
		name string
		raw  string
		id   string
	}{
		{"unknown member", `{"id":"m-1","totally_unknown":{"x":1}}`, "m-1"},
		{"bare id", `{"id":"m-2"}`, "m-2"},
		{"null member", `{"id":"m-3","ping":null}`, "m-3"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var in clientpb.InboundMessage
			require.NoError(t, (JSONMarshaler{}).Unmarshal([]byte(tc.raw), &in),
				"the frame must decode the same way it does on the wire (unknown members discarded)")
			require.Nil(t, in.GetEnvelope(), "the decoded envelope must be empty — the P1-12 shape")

			require.NoError(t, client.HandleMessage(ctx, &in), "a soft error must not return a disconnect")
			require.False(t, transport.isClosed(), "the connection must stay up")

			msgs := transport.snapshotMessages()
			require.Len(t, msgs, 1, "exactly one soft-error envelope expected")
			var out clientpb.OutboundMessage
			require.NoError(t, (JSONMarshaler{}).Unmarshal(msgs[0], &out))
			errEnv := out.GetError()
			require.NotNil(t, errEnv)
			assert.Equal(t, "BAD_REQUEST", errEnv.GetCode())
			assert.Equal(t, "client_error", errEnv.GetType())
			assert.Equal(t, "unknown or empty envelope", errEnv.GetMessage())
			assert.Equal(t, tc.id, out.Id, "the soft error must echo the request envelope ID")
			transport.resetMessages()
		})
	}
}

// TestErrorContract_ConnectNeverAdoptsClientSessionID pins D17: under
// require_auth, a fresh connect that presents a session ID still gets the
// server-generated one, and only a genuine resume (live session, same user)
// continues under the presented ID.
func TestErrorContract_ConnectNeverAdoptsClientSessionID(t *testing.T) {
	ctx := context.Background()
	node := NewNode(&config.Server{RequireAuth: true, Namespace: "dev"})
	authProxy := &connectAuthProxyStub{userID: "user-1"}
	require.NoError(t, node.AddProxy(authProxy, "", SystemMethodAuthenticate))

	// Establish session A.
	transportA := &capturingTransport{}
	clientA, _, err := NewClient(ctx, node, transportA, JSONMarshaler{})
	require.NoError(t, err)
	require.NoError(t, clientA.HandleMessage(ctx, &clientpb.InboundMessage{
		Id:       "msg-1",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{Version: testProtocolVersion, ClientId: "client-a", Token: "t"}},
	}))
	sessionA := clientA.SessionID()
	require.NotEmpty(t, sessionA)

	// Fresh connect presenting a made-up session ID: the server-generated ID
	// wins, the presented one is never adopted.
	transportB := &capturingTransport{}
	clientB, _, err := NewClient(ctx, node, transportB, JSONMarshaler{})
	require.NoError(t, err)
	serverIDB := clientB.SessionID()
	require.NotEqual(t, "forged-1", serverIDB)
	require.NoError(t, clientB.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "msg-2",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version: testProtocolVersion, ClientId: "client-b", Token: "t", SessionId: "forged-1",
		}},
	}))
	assert.Equal(t, serverIDB, clientB.SessionID(), "a fresh connect keeps its server-generated session ID")
	assert.NotEqual(t, "forged-1", clientB.SessionID())
	assert.NotEqual(t, sessionA, clientB.SessionID())

	// A genuine resume (the live session A, same user) still restores the
	// original ID: the takeover hands the connection to session A (its hub
	// entry is unchanged) and the Connected frame on the new transport carries
	// session A's ID.
	transportC := &capturingTransport{}
	clientC, _, err := NewClient(ctx, node, transportC, JSONMarshaler{})
	require.NoError(t, err)
	require.NoError(t, clientC.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "msg-3",
		Envelope: &clientpb.InboundMessage_Connect{Connect: &clientpb.Connect{
			Version: testProtocolVersion, ClientId: "client-c", Token: "t", SessionId: sessionA,
		}},
	}))
	require.Same(t, clientA, node.Hub().LookupSession(sessionA),
		"the resume must continue session A, not mint a fresh session")
	require.True(t, transportA.isClosed(), "the takeover must detach session A's old transport")
	var connected *clientpb.Connected
	for _, raw := range transportC.snapshotMessages() {
		var out clientpb.OutboundMessage
		require.NoError(t, (JSONMarshaler{}).Unmarshal(raw, &out))
		if c := out.GetConnected(); c != nil {
			connected = c
			break
		}
	}
	require.NotNil(t, connected, "the resuming connection must receive a Connected frame")
	assert.Equal(t, sessionA, connected.GetSessionId(),
		"the resume path keeps restoring the original session ID")
}

// TestErrorContract_SurveyResultFrameEchoesRequestEnvelopeID pins the D5
// end-to-end face of the worker echo: the async SurveyResult frame's envelope
// ID equals the initiating SurveyRequest's envelope ID, not a fresh UUID.
func TestErrorContract_SurveyResultFrameEchoesRequestEnvelopeID(t *testing.T) {
	node := surveyOpenNode(t, "echo2")
	ctx := context.Background()

	clientA, transportA := newSurveyTestClient(t, node, "echo2.ch")
	clientB, transportB := newSurveyTestClient(t, node, "echo2.ch")

	require.NoError(t, clientA.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "survey-initiate",
		Envelope: &clientpb.InboundMessage_SurveyRequest{
			SurveyRequest: &clientpb.SurveyRequest{
				RequestId: "srv-echo",
				Channel:   "echo2.ch",
				Payload:   &sharedpb.Payload{Data: &sharedpb.Payload_Binary{Binary: []byte("ping")}},
				TimeoutMs: 300,
			},
		},
	}))

	reqA := waitForSurveyRequest(t, transportA)
	reqB := waitForSurveyRequest(t, transportB)
	require.NotEmpty(t, reqA.GetRequestId())
	replyWith(t, ctx, clientA, reqA.GetRequestId(), []byte("self"))
	replyWith(t, ctx, clientB, reqB.GetRequestId(), []byte("pong"))

	// The SurveyResult frame must echo "survey-initiate" (the request
	// envelope ID) while SurveyResult.request_id stays "srv-echo".
	msg := waitForOutbound(t, transportA, func(msg *clientpb.OutboundMessage) bool {
		return msg.GetSurveyResult() != nil
	})
	require.NotNil(t, msg.GetSurveyResult())
	assert.Equal(t, "survey-initiate", msg.Id, "the success frame must echo the request envelope ID (D5)")
	assert.Equal(t, "srv-echo", msg.GetSurveyResult().GetRequestId(),
		"SurveyResult.request_id stays filled")
}

// TestErrorContract_SurveyReplyKeepsErrorWithJSONPayload pins P2-9: a reply
// carrying both an error and a JSON payload forwards both — the legacy
// JSON-resets-error quirk is gone.
func TestErrorContract_SurveyReplyKeepsErrorWithJSONPayload(t *testing.T) {
	ctx := context.Background()
	node := NewNode(nil)
	require.NoError(t, node.Run(ctx))
	transport := &capturingTransport{}

	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs("sess-err-keep", "user-1", "client-1")

	sv := NewSurvey("survey-err-keep", "err.ch", []byte("ping"), time.Second)
	sv.AddExpectedSession("sess-err-keep")
	node.surveyMu.Lock()
	node.surveys["survey-err-keep"] = sv
	node.surveyMu.Unlock()

	reply := &clientpb.InboundMessage{
		Id: "msg-1",
		Envelope: &clientpb.InboundMessage_SurveyReply{
			SurveyReply: &clientpb.SurveyReply{
				RequestId: "survey-err-keep",
				Error:     &sharedpb.Error{Code: "HANDLER_FAILED", Message: "worker exploded"},
				Payload: &sharedpb.Payload{Data: &sharedpb.Payload_Json{Json: &structpb.Struct{
					Fields: map[string]*structpb.Value{"k": structpb.NewStringValue("v")},
				}}},
			},
		},
	}
	require.NoError(t, client.HandleMessage(ctx, reply))

	results := sv.Results()
	require.Len(t, results, 1)
	require.Error(t, results[0].Error, "the JSON payload must no longer clear the reply error")
	assert.Contains(t, results[0].Error.Error(), "HANDLER_FAILED")
	assert.NotEmpty(t, results[0].Payload, "the JSON payload is forwarded alongside the error")
}
