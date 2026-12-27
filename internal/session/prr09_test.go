package session

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/channel"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// PRR-09 session-plane tests: the presence_update rejection family (every
// rejection is a top-level soft error envelope with metadata.channel) and
// the accepted path (the occupancy update runs, the id-correlated reply is
// the post-update snapshot).

func presenceUpdateMsg(id, ch string, data map[string]string) *clientpb.InboundMessage {
	return &clientpb.InboundMessage{Id: id, Envelope: &clientpb.InboundMessage_PresenceUpdate{
		PresenceUpdate: &clientpb.PresenceUpdate{Channel: ch, Data: data},
	}}
}

// decodePR09Outbound decodes one captured outbound JSON frame.
func decodePR09Outbound(t *testing.T, data []byte) *clientpb.OutboundMessage {
	t.Helper()
	var out clientpb.OutboundMessage
	require.NoError(t, JSONMarshaler{}.Unmarshal(data, &out))
	return &out
}

func pr09Frames(t *testing.T, transport *mockTransport) []*clientpb.OutboundMessage {
	t.Helper()
	frames := make([]*clientpb.OutboundMessage, transport.getMessageCount())
	for i := range frames {
		frames[i] = decodePR09Outbound(t, transport.getMessage(i))
	}
	return frames
}

// metadataChannelOf returns Error.metadata["channel"].
func metadataChannelOf(t *testing.T, err *sharedv2.Error) string {
	t.Helper()
	require.NotNil(t, err.GetMetadata(), "the rejection must name its channel in metadata")
	return err.GetMetadata().GetFields()["channel"].GetStringValue()
}

// TestSession_PresenceUpdate_Rejections drives the four rejection classes of
// presence_update: wildcard, out-of-namespace, not tracked (unsubscribed /
// policy-off), and ephemeral. Each is a soft error envelope (one frame, no
// disconnect, no ack) carrying metadata.channel.
func TestSession_PresenceUpdate_Rejections(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)
	ctx := context.Background()

	assertChannelMeta := func(t *testing.T, err *sharedv2.Error, wantCode, wantType, ch string) {
		t.Helper()
		assert.Equal(wantCode, err.GetCode())
		assert.Equal(wantType, err.GetType())
		assert.Equal(ch, metadataChannelOf(t, err))
	}

	t.Run("wildcard channel is BAD_REQUEST before the namespace check", func(t *testing.T) {
		// The channel is out-of-namespace too, pinning the presence_query
		// precedence: the exact-channel check fires first.
		c, transport := newPrecheckTestClient(t)
		require.NoError(c.HandleMessage(ctx, presenceUpdateMsg("u1", "other:*", map[string]string{"k": "v"})))
		frames := pr09Frames(t, transport)
		require.Len(frames, 1)
		assertChannelMeta(t, frames[0].GetError(), "BAD_REQUEST", "request_error", "other:*")
	})

	t.Run("empty channel is BAD_REQUEST", func(t *testing.T) {
		c, transport := newPrecheckTestClient(t)
		require.NoError(c.HandleMessage(ctx, presenceUpdateMsg("u1", "", nil)))
		frames := pr09Frames(t, transport)
		require.Len(frames, 1)
		assertChannelMeta(t, frames[0].GetError(), "BAD_REQUEST", "request_error", "")
	})

	t.Run("cross-namespace channel is NAMESPACE_MISMATCH with the channel in metadata", func(t *testing.T) {
		// Driven through the dispatch precheck (the dispatch entry rejects
		// before the handler runs); PRR-09 makes this rejection carry
		// metadata.channel too.
		c, transport := newPrecheckTestClient(t)
		require.NoError(c.HandleMessage(ctx, presenceUpdateMsg("u1", "other:chat", map[string]string{"k": "v"})))
		frames := pr09Frames(t, transport)
		require.Len(frames, 1)
		err := frames[0].GetError()
		require.NotNil(err)
		assert.Equal("NAMESPACE_MISMATCH", err.GetCode())
		assert.Equal("acl_error", err.GetType())
		assert.Equal("other:chat", metadataChannelOf(t, err))
		if _, ok := c.rt.Hub().LookupSubscriber("other:chat", c); ok {
			t.Fatal("a rejected update must not touch the hub")
		}
	})

	t.Run("in-namespace but untracked channel is BAD_REQUEST", func(t *testing.T) {
		// The session holds no subscription on acme:chat: nothing is tracked.
		c, transport := newPrecheckTestClient(t)
		require.NoError(c.HandleMessage(ctx, presenceUpdateMsg("u1", "acme:chat", map[string]string{"k": "v"})))
		frames := pr09Frames(t, transport)
		require.Len(frames, 1)
		assertChannelMeta(t, frames[0].GetError(), "BAD_REQUEST", "request_error", "acme:chat")
		assert.Empty(c.rt.(*fakeRuntime).presenceUpdates(), "the runtime update face must not run")
	})

	t.Run("wildcard-covered channel is BAD_REQUEST (presence is exact-only)", func(t *testing.T) {
		// A wildcard subscription covers acme:chat for delivery, but wildcard
		// patterns are never presence-tracked, so the update is untracked.
		c, _, transport := newPrecheckTrackedClient(t, "acme:chat.**", false)
		require.NoError(c.HandleMessage(ctx, presenceUpdateMsg("u1", "acme:chat.room", map[string]string{"k": "v"})))
		frames := pr09Frames(t, transport)
		require.Len(frames, 1)
		assertChannelMeta(t, frames[0].GetError(), "BAD_REQUEST", "request_error", "acme:chat.room")
	})

	t.Run("ephemeral subscription is BAD_REQUEST", func(t *testing.T) {
		c, rt, transport := newPrecheckTrackedClient(t, "acme:chat", true)
		require.NoError(c.HandleMessage(ctx, presenceUpdateMsg("u1", "acme:chat", map[string]string{"k": "v"})))
		frames := pr09Frames(t, transport)
		require.Len(frames, 1)
		assertChannelMeta(t, frames[0].GetError(), "BAD_REQUEST", "request_error", "acme:chat")
		assert.Empty(rt.presenceUpdates(), "the runtime update face must not run")
	})

	t.Run("presence-disabled channel policy is BAD_REQUEST", func(t *testing.T) {
		// The subscription exists and is exact, but the channel policy turns
		// presence off: the session is not presence-tracked (the same
		// shouldTrackPresence gate the subscribe path applies).
		c, rt, transport := newPrecheckTrackedClient(t, "acme:nopresence", false)
		noPresence := channel.ChannelPolicy{Presence: false}
		rt.surveyPolicyOverride = &noPresence
		require.NoError(c.HandleMessage(ctx, presenceUpdateMsg("u1", "acme:nopresence", map[string]string{"k": "v"})))
		frames := pr09Frames(t, transport)
		require.Len(frames, 1)
		assertChannelMeta(t, frames[0].GetError(), "BAD_REQUEST", "request_error", "acme:nopresence")
		assert.Empty(rt.presenceUpdates(), "the runtime update face must not run")
	})
}

// newPrecheckTrackedClient registers an (optionally ephemeral) subscription
// on ch for the "acme"-namespaced session, mirroring a real tracked member.
func newPrecheckTrackedClient(t *testing.T, ch string, ephemeral bool) (*Session, *fakeRuntime, *mockTransport) {
	t.Helper()
	c, transport := newPrecheckTestClient(t)
	rt := c.rt.(*fakeRuntime)
	if _, err := rt.hub.AddSub(ch, Subscriber{Session: c, Ephemeral: ephemeral}); err != nil {
		t.Fatalf("AddSub: %v", err)
	}
	c.ForceTrackChannel(ch)
	// A tracked member's join already happened: mirror the real subscribe
	// path so the store holds the membership record the update targets.
	if !ephemeral {
		rt.PresenceJoin(context.Background(), ch, c)
	}
	return c, rt, transport
}

// TestSession_PresenceUpdate_Success runs the accepted path: the runtime
// update face receives the channel and the data map whole, and the single
// reply is the id-correlated post-update snapshot.
func TestSession_PresenceUpdate_Success(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)
	ctx := context.Background()

	c, rt, transport := newPrecheckTrackedClient(t, "acme:chat", false)
	data := map[string]string{"status": "typing"}
	require.NoError(c.HandleMessage(ctx, presenceUpdateMsg("upd-1", "acme:chat", data)))

	updates := rt.presenceUpdates()
	require.Len(updates, 1, "exactly one runtime update must run")
	assert.Equal("acme:chat", updates[0].channel)
	assert.Equal(data, updates[0].data, "the data map travels whole (整体覆盖)")

	frames := pr09Frames(t, transport)
	require.Len(frames, 1, "the accepted path answers with exactly the snapshot reply")
	snap := frames[0].GetPresenceSnapshot()
	require.NotNil(snap, "the reply is the id-correlated PresenceSnapshot")
	assert.Equal("upd-1", frames[0].GetId(), "the reply echoes the request id")
	assert.Equal("acme:chat", snap.GetChannel())
}

// TestSession_PresenceUpdate_SuccessSnapshotCarriesData pins the observable
// self-update face: the fake store holds the new data and the session's
// snapshot reply reports it (the UPDATE event fan-out excludes the subject,
// so this id-correlated reply is the actor's only synchronous confirmation).
func TestSession_PresenceUpdate_SuccessSnapshotCarriesData(t *testing.T) {
	require := require.New(t)
	ctx := context.Background()

	c, _, transport := newPrecheckTrackedClient(t, "acme:chat", false)
	require.NoError(c.HandleMessage(ctx, presenceUpdateMsg("upd-1", "acme:chat", map[string]string{"status": "busy"})))

	frames := pr09Frames(t, transport)
	require.Len(frames, 1)
	snap := frames[0].GetPresenceSnapshot()
	require.NotNil(snap)
	// The fake's PresenceSnapshot reads the same store the update wrote.
	found := false
	for _, info := range snap.GetClients() {
		if info.GetSessionId() == c.SessionID() {
			found = true
			require.Equal(map[string]string{"status": "busy"}, info.GetData())
		}
	}
	require.True(found, "the updating member must appear in the snapshot with its data")
}
