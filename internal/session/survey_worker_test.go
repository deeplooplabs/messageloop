package session

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/channel"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// newSurveyWorkerSession builds an attached, authenticated session on a
// fresh fakeRuntime whose transport captures every frame the survey worker
// (or the INTERNAL_ERROR fallback) writes.
func newSurveyWorkerSession(t *testing.T, rt *fakeRuntime) (*Session, *mockTransport) {
	t.Helper()
	transport := &mockTransport{}
	c, _, err := NewClient(context.Background(), rt, transport, JSONMarshaler{})
	require.NoError(t, err)
	c.ForceTestIDs("sess-survey-worker", "user-1", "client-1")
	// ForceTestIDs attached the initial attachment: the writer goroutine is
	// draining the queue, so the transport captures asynchronous frames.
	c.MarkAuthenticated()
	require.NoError(t, rt.hub.Add(c))
	return c, transport
}

// surveyFrames decodes every frame the transport captured so far.
func surveyFrames(t *testing.T, transport *mockTransport) []*clientpb.OutboundMessage {
	t.Helper()
	frames := make([]*clientpb.OutboundMessage, 0, transport.getMessageCount())
	for i := 0; i < transport.getMessageCount(); i++ {
		var out clientpb.OutboundMessage
		require.NoError(t, (JSONMarshaler{}).Unmarshal(transport.getMessage(i), &out))
		frames = append(frames, &out)
	}
	return frames
}

// waitForErrorCode waits until the transport captured an error envelope with
// the given code and returns it together with its envelope ID.
func waitForErrorCode(t *testing.T, transport *mockTransport, code string) (*clientpb.OutboundMessage, *sharedv2.Error) {
	t.Helper()
	require.Eventually(t, func() bool {
		for _, out := range surveyFrames(t, transport) {
			if e := out.GetError(); e != nil && e.GetCode() == code {
				return true
			}
		}
		return false
	}, 2*time.Second, 5*time.Millisecond, "no %s error envelope reached the transport", code)
	for _, out := range surveyFrames(t, transport) {
		if e := out.GetError(); e != nil && e.GetCode() == code {
			return out, e
		}
	}
	t.Fatalf("unreachable: %s envelope vanished", code)
	return nil, nil
}

// TestSession_SurveyWorker_FramesEchoRequestEnvelopeID pins D4/D5: every
// frame the asynchronous survey worker emits — the three failure forms and
// the success SurveyResult alike — echoes the initiating SurveyRequest's
// envelope ID instead of a fresh UUID, and the INTERNAL_ERROR forms carry the
// fixed wire copy with the raw error only in the log (D8).
func TestSession_SurveyWorker_FramesEchoRequestEnvelopeID(t *testing.T) {
	request := &clientpb.InboundMessage{
		Id: "survey-req-1",
		Envelope: &clientpb.InboundMessage_SurveyRequest{
			SurveyRequest: &clientpb.SurveyRequest{Channel: "ns:room"},
		},
	}

	t.Run("count failure", func(t *testing.T) {
		rt := newFakeRuntime()
		rt.countSubscribersErr = errors.New("cluster bus unavailable")
		c, transport := newSurveyWorkerSession(t, rt)

		c.runSurveyWorker(request, "srv-1", "ns:room", nil, time.Second)

		out, errEnv := waitForErrorCode(t, transport, "INTERNAL_ERROR")
		assert.Equal(t, request.Id, out.Id, "the async failure frame must echo the request envelope ID")
		assert.Equal(t, "server_error", errEnv.GetType())
		assert.Equal(t, "survey subscriber count failed", errEnv.GetMessage())
		assert.NotContains(t, errEnv.GetMessage(), "cluster bus unavailable",
			"the raw error must stay in the log, never reach the wire")
		assert.False(t, c.surveyInFlight.Load(), "the worker must clear the in-flight flag on failure")
	})

	t.Run("over-limit recheck", func(t *testing.T) {
		rt := newFakeRuntime()
		rt.surveySubscriberCount = 300
		pol := channel.DefaultChannelPolicy()
		pol.MaxSurveySubscribers = 256
		rt.surveyPolicyOverride = &pol
		c, transport := newSurveyWorkerSession(t, rt)

		c.runSurveyWorker(request, "srv-2", "ns:room", nil, time.Second)

		out, errEnv := waitForErrorCode(t, transport, "SURVEY_TOO_MANY_SUBSCRIBERS")
		assert.Equal(t, request.Id, out.Id, "the async failure frame must echo the request envelope ID")
		assert.Equal(t, "survey_error", errEnv.GetType())
		assert.Equal(t, "survey refused: too many subscribers", errEnv.GetMessage())
	})

	t.Run("execution failure", func(t *testing.T) {
		rt := newFakeRuntime()
		rt.surveyErr = errors.New("survey registry full")
		c, transport := newSurveyWorkerSession(t, rt)

		c.runSurveyWorker(request, "srv-3", "ns:room", nil, time.Second)

		out, errEnv := waitForErrorCode(t, transport, "INTERNAL_ERROR")
		assert.Equal(t, request.Id, out.Id, "the async failure frame must echo the request envelope ID")
		assert.Equal(t, "server_error", errEnv.GetType())
		assert.Equal(t, "survey execution failed", errEnv.GetMessage())
		assert.NotContains(t, errEnv.GetMessage(), "survey registry full",
			"the raw error must stay in the log, never reach the wire")
		assert.False(t, c.surveyInFlight.Load(), "the worker must clear the in-flight flag on failure")
	})

	t.Run("success result", func(t *testing.T) {
		rt := newFakeRuntime()
		c, transport := newSurveyWorkerSession(t, rt)

		c.runSurveyWorker(request, "srv-4", "ns:room", nil, time.Second)

		require.Eventually(t, func() bool {
			for _, out := range surveyFrames(t, transport) {
				if out.GetSurveyResult() != nil {
					return true
				}
			}
			return false
		}, 2*time.Second, 5*time.Millisecond, "no survey_result reached the transport")
		for _, out := range surveyFrames(t, transport) {
			if out.GetSurveyResult() != nil {
				assert.Equal(t, request.Id, out.Id,
					"the success SurveyResult must echo the request envelope ID too (D5: responses always carry the request ID)")
			}
		}
		assert.False(t, c.surveyInFlight.Load(), "the worker must clear the in-flight flag when done")
	})
}

// TestSession_HandleMessage_InternalErrorFallback_FixedMessage pins the D8
// fallback: a non-disconnect handler error answers with the INTERNAL_ERROR
// envelope carrying the fixed "internal error" copy — the raw error travels
// only in the server log — and the connection stays up.
func TestSession_HandleMessage_InternalErrorFallback_FixedMessage(t *testing.T) {
	rt := newFakeRuntime()
	rt.publishForSessionErr = errors.New("broker write failed: 127.0.0.1:6379 refused")
	c, transport := newSurveyWorkerSession(t, rt)

	err := c.HandleMessage(context.Background(), &clientpb.InboundMessage{
		Id: "pub-1",
		Envelope: &clientpb.InboundMessage_Publish{Publish: &clientpb.Publish{
			Channel: "ns:room",
			Payload: &sharedv2.Payload{Data: &sharedv2.Payload_Text{Text: "x"}},
		}},
	})
	require.Error(t, err, "the broker failure must surface as a non-disconnect error")
	var dis Disconnect
	require.False(t, errors.As(err, &dis), "a broker failure must not be a disconnect")

	out, errEnv := waitForErrorCode(t, transport, "INTERNAL_ERROR")
	assert.Equal(t, "internal error", errEnv.GetMessage(),
		"the fallback must carry the fixed copy, never the raw error text")
	assert.NotContains(t, errEnv.GetMessage(), "127.0.0.1",
		"the raw error must stay in the log, never reach the wire")
	assert.Equal(t, "pub-1", out.Id, "the fallback frame must echo the request envelope ID")
	assert.False(t, transport.closed, "the connection must stay up after a soft internal error")
}
