package session

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/proxy"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// denySubscribeACLProxy denies every subscribe ACL check and records the
// requests it received. The embedded nil Proxy satisfies the rest of the
// interface: any other method would panic, which is the intent — SubRefresh
// must only ever call SubscribeAcl.
type denySubscribeACLProxy struct {
	proxy.Proxy
	calls *[]*proxy.SubscribeAclProxyRequest
}

func (p *denySubscribeACLProxy) SubscribeAcl(_ context.Context, req *proxy.SubscribeAclProxyRequest) (*proxy.SubscribeAclProxyResponse, error) {
	*p.calls = append(*p.calls, req)
	return &proxy.SubscribeAclProxyResponse{
		Error: &sharedv2.Error{Code: "PERMISSION_DENIED", Type: "acl_error", Message: "denied by test"},
	}, nil
}

// allowSubscribeACLProxy approves every subscribe ACL check and records the
// requests it received, so tests can pin the request shape (PRR-12: the
// item's refreshed token must reach the backend).
type allowSubscribeACLProxy struct {
	proxy.Proxy
	calls *[]*proxy.SubscribeAclProxyRequest
}

func (p *allowSubscribeACLProxy) SubscribeAcl(_ context.Context, req *proxy.SubscribeAclProxyRequest) (*proxy.SubscribeAclProxyResponse, error) {
	*p.calls = append(*p.calls, req)
	return &proxy.SubscribeAclProxyResponse{}, nil
}

// failSubscribeACLProxy simulates a backend failure (timeout, network,
// decode): the call errors instead of answering, the shape the PRR-12
// three-way outcome calls "backend failure, no revocation".
type failSubscribeACLProxy struct {
	proxy.Proxy
	calls *[]*proxy.SubscribeAclProxyRequest
}

func (p *failSubscribeACLProxy) SubscribeAcl(_ context.Context, req *proxy.SubscribeAclProxyRequest) (*proxy.SubscribeAclProxyResponse, error) {
	*p.calls = append(*p.calls, req)
	return nil, context.DeadlineExceeded
}

// subRefreshRequest builds the PRR-12 SubRefresh request from channel/token
// pairs.
func subRefreshRequest(id string, items ...*clientpb.SubRefreshItem) *clientpb.InboundMessage {
	return &clientpb.InboundMessage{
		Id: id,
		Envelope: &clientpb.InboundMessage_SubRefresh{
			SubRefresh: &clientpb.SubRefresh{Items: items},
		},
	}
}

// assertChannelError pins one D16 subject-metadata error envelope: the given
// code with the channel named in Error.metadata.
func assertChannelError(t *testing.T, errEnv *sharedv2.Error, code, channel string) {
	t.Helper()
	require.NotNil(t, errEnv, "an error envelope must be present")
	assert.Equal(t, code, errEnv.Code)
	require.NotNil(t, errEnv.Metadata, "the rejection must name its channel in metadata")
	assert.Equal(t, channel, errEnv.Metadata.GetFields()["channel"].GetStringValue())
}

// TestSession_SubRefresh_TokenReachesSubscribeAclAndAllowKeeps pins the
// D13-A request shape end to end: the item's refreshed token (not the
// subscribe-time token) travels to the SubscribeAcl backend together with the
// caller's identity, an approval keeps the subscription, and the channel
// stays out of the ack's revoked list.
func TestSession_SubRefresh_TokenReachesSubscribeAclAndAllowKeeps(t *testing.T) {
	ctx := context.Background()
	node := newFakeRuntime()
	node.subscribeProxy = &allowSubscribeACLProxy{calls: &node.subscribeACLCalls}

	transport := &mockTransport{}
	sess, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	sess.ForceTestIDs("sess-subrefresh", "user-1", "client-1")
	require.NoError(t, node.AddClient(sess))

	const held = "ns:held"
	require.NoError(t, node.AddSubscription(ctx, held, Subscriber{Session: sess}))

	require.NoError(t, sess.HandleMessage(ctx, subRefreshRequest("refresh-1",
		&clientpb.SubRefreshItem{Channel: held, Token: "token-refreshed"},
	)))

	// The item's token and the caller's identity reach the backend.
	require.Len(t, node.subscribeACLCalls, 1)
	assert.Equal(t, held, node.subscribeACLCalls[0].Channel)
	assert.Equal(t, "token-refreshed", node.subscribeACLCalls[0].Token,
		"the refreshed token from the refresh item must reach the backend, not the subscribe-time one")
	assert.Equal(t, "user-1", node.subscribeACLCalls[0].UserID)
	assert.Equal(t, "sess-subrefresh", node.subscribeACLCalls[0].SessionID)

	// Approval keeps the subscription: exactly one frame (the ack), the
	// channel is absent from revoked, and no Unsubscribed notification fires.
	frames := prr11Frames(t, transport)
	require.Len(t, frames, 1)
	ack := frames[0].GetSubRefreshAck()
	require.NotNil(t, ack, "SubRefresh must be acked")
	assert.Equal(t, "refresh-1", frames[0].Id, "the ack echoes the request envelope ID")
	assert.Empty(t, ack.GetRevoked(), "an approved channel must not enter revoked")
	assert.True(t, sess.HasSubscription(held))
	assert.Empty(t, node.leaveCalls(), "no revocation, no presence leave")
}

// TestSession_SubRefresh_NoRouteKeepsSubscription pins the second arm of the
// "keep" outcome: with no proxy route matching the channel there is nothing
// to re-validate against, so the subscription stays and the refresh is a bare
// ack.
func TestSession_SubRefresh_NoRouteKeepsSubscription(t *testing.T) {
	ctx := context.Background()
	node := newFakeRuntime()

	transport := &mockTransport{}
	sess, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	sess.ForceTestIDs("sess-subrefresh-nr", "user-1", "client-1")
	require.NoError(t, node.AddClient(sess))

	const held = "ns:held"
	require.NoError(t, node.AddSubscription(ctx, held, Subscriber{Session: sess}))

	require.NoError(t, sess.HandleMessage(ctx, subRefreshRequest("refresh-1",
		&clientpb.SubRefreshItem{Channel: held},
	)))

	frames := prr11Frames(t, transport)
	require.Len(t, frames, 1)
	ack := frames[0].GetSubRefreshAck()
	require.NotNil(t, ack)
	assert.Empty(t, ack.GetRevoked())
	assert.True(t, sess.HasSubscription(held), "no route: the subscription stays")
}

// TestSession_SubRefresh_DenyRevokesThroughFullTeardown pins the explicit
// denial arm: the subscription is revoked through the exact PRR-08 teardown
// (hub removal, presence leave, $on_unsubscribed hook), reported as
// unsubscribed{ACL_REVOKED} (PRR-11), and listed in the ack's revoked.
func TestSession_SubRefresh_DenyRevokesThroughFullTeardown(t *testing.T) {
	ctx := context.Background()
	node := newFakeRuntime()
	node.subscribeProxy = &denySubscribeACLProxy{calls: &node.subscribeACLCalls}
	hooks := &hookRecordingProxy{}
	node.hookProxy = hooks // $on_unsubscribed route

	transport := &mockTransport{}
	sess, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	sess.ForceTestIDs("sess-subrefresh-deny", "user-1", "client-1")
	require.NoError(t, node.AddClient(sess))

	const held = "ns:held"
	require.NoError(t, node.AddSubscription(ctx, held, Subscriber{Session: sess}))
	node.PresenceJoin(ctx, held, sess)

	require.NoError(t, sess.HandleMessage(ctx, subRefreshRequest("refresh-1",
		&clientpb.SubRefreshItem{Channel: held},
	)))

	// The full teardown ran: presence leave and the $on_unsubscribed hook.
	assert.Equal(t, []string{held}, node.leaveCalls())
	require.Len(t, hooks.unsubCalls, 1, "the revocation must notify the backend through $on_unsubscribed (PRR-08 face)")
	assert.Equal(t, held, hooks.unsubCalls[0].Channel)
	assert.Equal(t, "sess-subrefresh-deny", hooks.unsubCalls[0].Identity.SessionID)
	assert.Equal(t, "user-1", hooks.unsubCalls[0].Identity.UserID)
	assert.False(t, sess.HasSubscription(held))

	// Frames: unsubscribed{ACL_REVOKED} before the ack (PRR-11), then the ack
	// listing the channel in revoked and echoing the request ID.
	frames := prr11Frames(t, transport)
	require.Len(t, frames, 2)
	unsub := frames[0].GetUnsubscribed()
	require.NotNil(t, unsub, "the revocation must reach the session as an Unsubscribed envelope")
	assert.Equal(t, []string{held}, unsub.GetChannels())
	assert.Equal(t, clientpb.SubscriptionReason_SUBSCRIPTION_REASON_ACL_REVOKED, unsub.GetReason())
	ack := frames[1].GetSubRefreshAck()
	require.NotNil(t, ack, "SubRefresh must be acked")
	assert.Equal(t, []string{held}, ack.GetRevoked())
	assert.Equal(t, "refresh-1", frames[1].Id)
}

// TestSession_SubRefresh_BackendFailureKeepsSubscription pins the PRR-12
// semantic verdict: a proxy call failure (timeout, network, decode) must NOT
// revoke — the subscription stays, the channel is answered with a top-level
// PROXY_ERROR frame carrying the fixed wire message and metadata.channel, it
// never enters revoked, and no Unsubscribed notification fires. The raw error
// goes to the server log only.
func TestSession_SubRefresh_BackendFailureKeepsSubscription(t *testing.T) {
	ctx := context.Background()
	node := newFakeRuntime()
	node.subscribeProxy = &failSubscribeACLProxy{calls: &node.subscribeACLCalls}

	transport := &mockTransport{}
	sess, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	sess.ForceTestIDs("sess-subrefresh-fail", "user-1", "client-1")
	require.NoError(t, node.AddClient(sess))

	const held = "ns:held"
	require.NoError(t, node.AddSubscription(ctx, held, Subscriber{Session: sess}))
	node.PresenceJoin(ctx, held, sess)

	require.NoError(t, sess.HandleMessage(ctx, subRefreshRequest("refresh-1",
		&clientpb.SubRefreshItem{Channel: held, Token: "token-refreshed"},
	)))

	require.Len(t, node.subscribeACLCalls, 1, "the backend must have been called")

	// Frames: the PROXY_ERROR frame, then the ack with an empty revoked.
	frames := prr11Frames(t, transport)
	require.Len(t, frames, 2)
	errEnv := frames[0].GetError()
	require.NotNil(t, errEnv, "the backend failure must be reported as a top-level error frame")
	assert.Equal(t, "PROXY_ERROR", errEnv.Code)
	assert.Equal(t, "proxy_error", errEnv.Type)
	assert.Equal(t, "subscription refresh backend failed", errEnv.Message,
		"the wire message is fixed; the raw error stays in the server log")
	assertChannelError(t, errEnv, "PROXY_ERROR", held)

	ack := frames[1].GetSubRefreshAck()
	require.NotNil(t, ack, "SubRefresh must be acked")
	assert.Empty(t, ack.GetRevoked(), "a backend failure must not enter revoked")

	// The subscription survived: still held, no leave, no revocation notice.
	assert.True(t, sess.HasSubscription(held), "a backend failure must not revoke the subscription")
	assert.Empty(t, node.leaveCalls())
	for _, f := range frames {
		assert.Nil(t, f.GetUnsubscribed(), "no Unsubscribed notification may fire for a backend failure")
	}
}

// TestSession_SubRefresh_OnlyTouchesSubscribedChannels is the regression test
// for review 2026-09-14 #4 (second half): a refresh naming a channel the
// session never subscribed must not reach the proxy and must not broadcast a
// presence leave — before the fix, RemoveSubscription was a no-op but
// PresenceLeave still fired, so any client could forge a leave event on any
// in-namespace channel and spend one backend round trip per named channel.
// PRR-12: the not-held channel became a reported soft error instead of a
// silent skip, and the request is still acked.
func TestSession_SubRefresh_OnlyTouchesSubscribedChannels(t *testing.T) {
	ctx := context.Background()
	node := newFakeRuntime()
	node.subscribeProxy = &denySubscribeACLProxy{calls: &node.subscribeACLCalls}

	transport := newScriptedTransport()
	transport.unblock()
	sess, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	sess.ForceTestIDs("sess-subrefresh", "user-1", "client-1")
	require.NoError(t, node.AddClient(sess))

	const held, foreign = "ns:held", "ns:never-subscribed"
	require.NoError(t, node.AddSubscription(ctx, held, Subscriber{Session: sess}))
	node.PresenceJoin(ctx, held, sess)

	err = sess.HandleMessage(ctx, subRefreshRequest("refresh-1",
		&clientpb.SubRefreshItem{Channel: held},
		&clientpb.SubRefreshItem{Channel: foreign},
	))
	require.NoError(t, err)

	// Only the held channel is sent to the proxy, and the request carries the
	// caller's identity so the backend can decide and audit on it.
	require.Len(t, node.subscribeACLCalls, 1, "the unsubscribed channel must not reach the proxy")
	assert.Equal(t, held, node.subscribeACLCalls[0].Channel)
	assert.Equal(t, "user-1", node.subscribeACLCalls[0].UserID)
	assert.Equal(t, "sess-subrefresh", node.subscribeACLCalls[0].SessionID)

	// A leave is emitted for the revoked subscription only.
	assert.Equal(t, []string{held}, node.leaveCalls(),
		"no presence leave may be broadcast for a channel the session never held")
	assert.False(t, sess.HasSubscription(held), "the denied channel must be revoked")
	assert.False(t, sess.HasSubscription(foreign), "the untouched channel was never subscribed")

	// The refresh is still acked, and revoked names exactly the denied
	// channel; the not-held channel is reported as its own soft error.
	ack := lastSubRefreshAck(transport)
	require.NotNil(t, ack, "SubRefresh must be acked")
	assert.Equal(t, []string{held}, ack.GetRevoked())
}

// TestSession_SubRefresh_InputRejectionsAreSoftErrors pins the four per-item
// input rejections (PRR-12 §3): empty channel, in-namespace wildcard,
// cross-namespace channel and a channel the session does not hold are each
// answered with their own top-level error envelope naming the channel in
// metadata; the connection stays up and the request is still acked — with the
// held channel (which the proxy denies) as the only revoked entry.
func TestSession_SubRefresh_InputRejectionsAreSoftErrors(t *testing.T) {
	ctx := context.Background()
	node := newFakeRuntime()
	node.subscribeProxy = &denySubscribeACLProxy{calls: &node.subscribeACLCalls}

	transport := &mockTransport{}
	sess, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	sess.ForceTestIDs("sess-subrefresh-input", "user-1", "client-1")
	sess.SetNamespaceForTest("acme")
	require.NoError(t, node.AddClient(sess))

	const held, ghost = "acme:held", "acme:ghost"
	require.NoError(t, node.AddSubscription(ctx, held, Subscriber{Session: sess}))

	require.NoError(t, sess.HandleMessage(ctx, subRefreshRequest("refresh-1",
		&clientpb.SubRefreshItem{Channel: ""},
		&clientpb.SubRefreshItem{Channel: "acme:*"},
		&clientpb.SubRefreshItem{Channel: "other:chat"},
		&clientpb.SubRefreshItem{Channel: ghost},
		&clientpb.SubRefreshItem{Channel: held},
	)))

	// Only the held channel reaches the proxy.
	require.Len(t, node.subscribeACLCalls, 1)
	assert.Equal(t, held, node.subscribeACLCalls[0].Channel)

	// Frames: the precheck's NAMESPACE_MISMATCH for other:chat, the three
	// handler-level BAD_REQUEST rejections (empty, wildcard, not held), the
	// PRR-11 revocation notification for held, and the ack.
	frames := prr11Frames(t, transport)
	require.Len(t, frames, 6)

	nsErr := frames[0].GetError()
	require.NotNil(t, nsErr, "the cross-namespace item must be rejected at the dispatch precheck")
	assert.Equal(t, "NAMESPACE_MISMATCH", nsErr.Code)
	assertChannelError(t, nsErr, "NAMESPACE_MISMATCH", "other:chat")

	assertChannelError(t, frames[1].GetError(), "BAD_REQUEST", "")
	assertChannelError(t, frames[2].GetError(), "BAD_REQUEST", "acme:*")
	assertChannelError(t, frames[3].GetError(), "BAD_REQUEST", ghost)
	for i := 1; i <= 3; i++ {
		assert.Equal(t, "request_error", frames[i].GetError().GetType(), "frame %d must be a request_error", i)
	}

	unsub := frames[4].GetUnsubscribed()
	require.NotNil(t, unsub, "the held channel's denial must notify as ACL_REVOKED")
	assert.Equal(t, []string{held}, unsub.GetChannels())

	ack := frames[5].GetSubRefreshAck()
	require.NotNil(t, ack, "the request is acked despite the input rejections")
	assert.Equal(t, []string{held}, ack.GetRevoked(), "only the held channel enters revoked")
	assert.Equal(t, "refresh-1", frames[5].Id)

	// Soft errors: the connection is up (frames were answered in order) and
	// only the denied channel left the session.
	assert.False(t, sess.HasSubscription(held))
	assert.False(t, sess.HasSubscription(ghost), "a rejected item never subscribes anything")
}

// lastSubRefreshAck returns the last SubRefreshAck written to the transport,
// nil when the session never sent one.
func lastSubRefreshAck(transport *scriptedTransport) *clientpb.SubRefreshAck {
	var ack *clientpb.SubRefreshAck
	for i := 0; i < transport.writeCount(); i++ {
		if got := transport.writeEnvelope(i).GetSubRefreshAck(); got != nil {
			ack = got
		}
	}
	return ack
}
