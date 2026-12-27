package runtime

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/proxy"
	"github.com/deeplooplabs/messageloop/internal/session"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// --- helpers ---

// sinceTimeHistoryBroker serves History from a fixed set and HistorySinceTime
// by Publication.Time filtering (the memory broker's semantics in miniature),
// so the runtime-level since_time start point is testable without Redis.
type sinceTimeHistoryBroker struct {
	pubs []*Publication
}

func (b *sinceTimeHistoryBroker) Epoch() string { return "" }

func (b *sinceTimeHistoryBroker) Start(ctx context.Context, handler PublicationHandler) error {
	<-ctx.Done()
	return nil
}

func (b *sinceTimeHistoryBroker) Subscribe(string) error   { return nil }
func (b *sinceTimeHistoryBroker) Unsubscribe(string) error { return nil }

func (b *sinceTimeHistoryBroker) Publish(ch string, pub *Publication) (uint64, error) {
	return 0, nil
}

func (b *sinceTimeHistoryBroker) PublishTransient(ch string, pub *Publication) error {
	return nil
}

func (b *sinceTimeHistoryBroker) PublishOccupancy(string, OccupancyEvent) error { return nil }
func (b *sinceTimeHistoryBroker) SetOccupancyHandler(OccupancyHandler) error    { return nil }
func (b *sinceTimeHistoryBroker) SetGapHandler(GapHandler)                      {}

func (b *sinceTimeHistoryBroker) History(ch string, sinceOffset uint64, limit int) (*HistoryPage, error) {
	var result []*Publication
	for _, p := range b.pubs {
		if p.Offset >= sinceOffset {
			if limit > 0 && len(result) >= limit {
				break
			}
			result = append(result, p)
		}
	}
	return &HistoryPage{Publications: result}, nil
}

func (b *sinceTimeHistoryBroker) HistoryLatest(ch string, limit int) (*HistoryPage, error) {
	start := 0
	if limit > 0 && len(b.pubs) > limit {
		start = len(b.pubs) - limit
	}
	return &HistoryPage{Publications: b.pubs[start:]}, nil
}

func (b *sinceTimeHistoryBroker) HistorySinceTime(ch string, sinceTimeMs int64, limit int) (*HistoryPage, error) {
	var result []*Publication
	for _, p := range b.pubs {
		if p.Time >= sinceTimeMs {
			if limit > 0 && len(result) >= limit {
				break
			}
			result = append(result, p)
		}
	}
	return &HistoryPage{Publications: result}, nil
}

// prr11AllFrames decodes every frame the transport captured so far.
func prr11AllFrames(t *testing.T, transport *capturingTransport) []*clientpb.OutboundMessage {
	t.Helper()
	return outboundMessages(t, transport)
}

// prr11Subscribed returns the Subscribed envelopes among the frames.
func prr11Subscribed(frames []*clientpb.OutboundMessage) []*clientpb.Subscribed {
	var out []*clientpb.Subscribed
	for _, f := range frames {
		if s := f.GetSubscribed(); s != nil {
			out = append(out, s)
		}
	}
	return out
}

// prr11Unsubscribed returns the Unsubscribed envelopes among the frames.
func prr11Unsubscribed(frames []*clientpb.OutboundMessage) []*clientpb.Unsubscribed {
	var out []*clientpb.Unsubscribed
	for _, f := range frames {
		if u := f.GetUnsubscribed(); u != nil {
			out = append(out, u)
		}
	}
	return out
}

// prr11HookProxy records $on_subscribed / $on_unsubscribed hook calls.
type prr11HookProxy struct {
	proxy.Proxy
	subscribedHooks   []string
	unsubscribedHooks []string
	identities        []proxy.SessionIdentity
}

func (p *prr11HookProxy) OnSubscribed(_ context.Context, req *proxy.OnSubscribedProxyRequest) (*proxy.OnSubscribedProxyResponse, error) {
	p.subscribedHooks = append(p.subscribedHooks, req.Channel)
	p.identities = append(p.identities, req.Identity)
	return &proxy.OnSubscribedProxyResponse{}, nil
}

func (p *prr11HookProxy) OnUnsubscribed(_ context.Context, req *proxy.OnUnsubscribedProxyRequest) (*proxy.OnUnsubscribedProxyResponse, error) {
	p.unsubscribedHooks = append(p.unsubscribedHooks, req.Channel)
	p.identities = append(p.identities, req.Identity)
	return &proxy.OnUnsubscribedProxyResponse{}, nil
}

func (p *prr11HookProxy) Name() string { return "prr11-hook" }
func (p *prr11HookProxy) Close() error { return nil }

// prr11Connect fixes the test client in the hub without a full connect
// handshake: the Server API command paths address sessions through the hub.
func prr11Connect(t *testing.T, node *Node, sessionID string) (*Session, *capturingTransport) {
	t.Helper()
	ctx := context.Background()
	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs(sessionID, "user-1", "client-1")
	require.NoError(t, node.AddClient(client))
	return client, transport
}

// --- rewind / since_time start points (recover.go) ---

// TestRecovery_RewindNewClientGetsLatestN pins the PRR-11 rewind start point:
// a position-less subscription with rewind=N replays the newest N retained
// publications (PRR-07 latest read mode) and completes with the last written
// offset — no recover flag needed, rewind itself requests the replay.
func TestRecovery_RewindNewClientGetsLatestN(t *testing.T) {
	ctx := context.Background()

	node := NewNode(nil)
	node.SetBroker(&fakeEpochHistoryBroker{
		epoch: "v2",
		pubs:  makeOffsetPubs(1, 30),
	})
	_ = node.Run(ctx)
	defer node.Shutdown()

	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)

	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{
				Version:  testProtocolVersion,
				ClientId: "client-1",
				Subscriptions: []*clientpb.Subscription{
					// No Recover flag, no cursor: rewind itself requests the
					// replay (PRR-11 recoveryRequested).
					{Channel: "epoch-ch", Rewind: 20},
				},
			},
		},
	}))

	msgs := outboundMessages(t, transport)
	replays := publicationOffsets(replayPublications(msgs))
	require.Len(t, replays, 20, "rewind=20 must replay exactly the newest 20 publications")
	assert.Equal(t, []uint64{11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30}, replays)

	completes := recoverCompletes(msgs)
	require.Len(t, completes, 1)
	complete := completes[0]
	assert.False(t, complete.GetTruncated(),
		"rewind N within every cap is exactly what was asked — not truncated, even when the window is full")
	assert.False(t, complete.GetGap())
	require.NotNil(t, complete.GetPosition())
	assert.True(t, complete.GetPosition().Offset != nil && complete.GetPosition().GetOffset() == 30,
		"the replay must complete at the last written offset so live continues from there")
	assert.Equal(t, clientpb.RecoverState_RECOVER_STATE_PENDING,
		node.recoverState(client, []*clientpb.Subscription{{Channel: "epoch-ch", Rewind: 20}}, nil),
		"a rewind subscription counts as a recovery request for the ack state")
}

// TestRecovery_RewindClampedToCapTruncated pins the clamp rule: rewind N over
// the recovery cap (default 1000, shared across channels) clamps to the cap
// and recover_complete.truncated says so when the broker fills the clamped
// window.
func TestRecovery_RewindClampedToCapTruncated(t *testing.T) {
	ctx := context.Background()

	node := NewNode(nil)
	node.SetBroker(&fakeEpochHistoryBroker{
		epoch: "v2",
		pubs:  makeOffsetPubs(1, MaxRecoveredPublications+200),
	})
	_ = node.Run(ctx)
	defer node.Shutdown()

	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)

	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{
				Version:  testProtocolVersion,
				ClientId: "client-1",
				Subscriptions: []*clientpb.Subscription{
					{Channel: "epoch-ch", Rewind: 5000},
				},
			},
		},
	}))

	msgs := outboundMessages(t, transport)
	replays := publicationOffsets(replayPublications(msgs))
	require.Len(t, replays, MaxRecoveredPublications, "rewind=5000 clamps to the 1000 cap")
	assert.Equal(t, uint64(201), replays[0], "the newest 1000 are offsets 201..1200")
	assert.Equal(t, uint64(MaxRecoveredPublications+200), replays[len(replays)-1])

	completes := recoverCompletes(msgs)
	require.Len(t, completes, 1)
	assert.True(t, completes[0].GetTruncated(), "a clamped, filled rewind window must report truncated")
}

// TestRecovery_RewindClampedButRetentionSmaller pins the honest-truncated
// rule's other half: a clamped window the broker could not fill replayed
// everything retained — that is complete, not truncated.
func TestRecovery_RewindClampedButRetentionSmaller(t *testing.T) {
	ctx := context.Background()

	node := NewNode(nil)
	node.SetBroker(&fakeEpochHistoryBroker{
		epoch: "v2",
		pubs:  makeOffsetPubs(1, 40),
	})
	_ = node.Run(ctx)
	defer node.Shutdown()

	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)

	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{
				Version:  testProtocolVersion,
				ClientId: "client-1",
				Subscriptions: []*clientpb.Subscription{
					{Channel: "epoch-ch", Rewind: 5000},
				},
			},
		},
	}))

	msgs := outboundMessages(t, transport)
	replays := publicationOffsets(replayPublications(msgs))
	require.Len(t, replays, 40, "a clamped window replays everything retained (40 < cap)")
	completes := recoverCompletes(msgs)
	require.Len(t, completes, 1)
	assert.False(t, completes[0].GetTruncated(),
		"the broker could not fill the clamped window: nothing was cut, not truncated")
}

// TestRecovery_PositionBeatsRewind pins the PRR-11 precedence: a subscription
// carrying a recovery position (client cursor) replays from the position and
// ignores rewind — the cursor semantics are never bypassed.
func TestRecovery_PositionBeatsRewind(t *testing.T) {
	ctx := context.Background()

	node := NewNode(nil)
	node.SetBroker(&fakeEpochHistoryBroker{
		epoch: "v2",
		pubs:  makeOffsetPubs(1, 30),
	})
	_ = node.Run(ctx)
	defer node.Shutdown()

	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)

	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{
				Version:  testProtocolVersion,
				ClientId: "client-1",
				Subscriptions: []*clientpb.Subscription{
					{Channel: "epoch-ch", Recover: true, Cursor: cursorOf("", 25), Rewind: 3},
				},
			},
		},
	}))

	msgs := outboundMessages(t, transport)
	replays := publicationOffsets(replayPublications(msgs))
	assert.Equal(t, []uint64{26, 27, 28, 29, 30}, replays,
		"the cursor position wins: replay from 26, rewind=3 ignored")
	completes := recoverCompletes(msgs)
	require.Len(t, completes, 1)
	assert.False(t, completes[0].GetTruncated())
}

// TestRecovery_FreshBeatsRewind pins the fresh precedence: an explicit
// from-the-start request wins over rewind / since_time.
func TestRecovery_FreshBeatsRewind(t *testing.T) {
	ctx := context.Background()

	node := NewNode(nil)
	node.SetBroker(&fakeEpochHistoryBroker{
		epoch: "v2",
		pubs:  makeOffsetPubs(1, 30),
	})
	_ = node.Run(ctx)
	defer node.Shutdown()

	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)

	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{
				Version:  testProtocolVersion,
				ClientId: "client-1",
				Subscriptions: []*clientpb.Subscription{
					{Channel: "epoch-ch", Recover: true, Fresh: true, Rewind: 3},
					{Channel: "epoch-ch-2", Recover: true, Fresh: true, SinceTime: 1700000000000},
				},
			},
		},
	}))

	msgs := outboundMessages(t, transport)
	replays := publicationOffsets(replayPublications(msgs))
	require.Len(t, replays, 60, "fresh replays from the beginning on both channels; rewind/since_time ignored")
	assert.Equal(t, uint64(1), replays[0])
	assert.Equal(t, uint64(1), replays[30])
}

// TestRecovery_RewindQuotaSharedAcrossChannels pins the shared-budget rule:
// the rewind clamp shares the per-request MaxRecoveredPublications budget
// with every other channel of the request, and a channel cut by the shared
// budget reports truncated.
func TestRecovery_RewindQuotaSharedAcrossChannels(t *testing.T) {
	ctx := context.Background()

	node := NewNode(nil)
	node.SetBroker(&fakeEpochHistoryBroker{
		epoch: "v2",
		pubs:  makeOffsetPubs(1, 2000),
	})
	_ = node.Run(ctx)
	defer node.Shutdown()

	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)

	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{
				Version:  testProtocolVersion,
				ClientId: "client-1",
				Subscriptions: []*clientpb.Subscription{
					{Channel: "epoch-ch", Rewind: 1200},
					{Channel: "epoch-ch-2", Rewind: 1200},
				},
			},
		},
	}))

	// The fake broker serves both channels from the same pub set, so the
	// assertion works per channel: the first gets its clamp at the cap
	// (1200 > 1000 → 1000), the second gets the remaining 0 of the shared
	// budget — truncated with an empty batch.
	msgs := outboundMessages(t, transport)
	completes := recoverCompletes(msgs)
	require.Len(t, completes, 2)
	first, second := completes[0], completes[1]
	assert.Equal(t, "epoch-ch", first.GetChannel())
	assert.Equal(t, "epoch-ch-2", second.GetChannel())
	assert.True(t, first.GetTruncated(), "rewind 1200 clamps to the 1000 cap and reports truncated")
	assert.True(t, second.GetTruncated(),
		"the second channel finds the shared budget exhausted: truncated with an empty batch")
	secondReplays := publicationOffsets(replayPublications(msgs))
	assert.Len(t, secondReplays, MaxRecoveredPublications,
		"the shared budget pays out exactly once: 1000 total across both channels")
}

// TestRecovery_SinceTimeStartPoint pins the since_time start point through
// the broker's time-based read mode: publications at or after the timestamp
// replay, the completion echoes the last written offset, and a start after
// every publication yields an empty, complete replay.
func TestRecovery_SinceTimeStartPoint(t *testing.T) {
	ctx := context.Background()

	broker := &sinceTimeHistoryBroker{
		pubs: []*Publication{
			{Channel: "time-ch", Offset: 1, Payload: []byte("m1"), Time: 1000},
			{Channel: "time-ch", Offset: 2, Payload: []byte("m2"), Time: 2000},
			{Channel: "time-ch", Offset: 3, Payload: []byte("m3"), Time: 3000},
		},
	}
	node := NewNode(nil)
	node.SetBroker(broker)
	_ = node.Run(ctx)
	defer node.Shutdown()

	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)

	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{
				Version:  testProtocolVersion,
				ClientId: "client-1",
				Subscriptions: []*clientpb.Subscription{
					{Channel: "time-ch", SinceTime: 2000},
					{Channel: "time-ch-2", SinceTime: 9000},
				},
			},
		},
	}))

	msgs := outboundMessages(t, transport)
	batches := replayPublications(msgs)
	var first []uint64
	for _, b := range batches {
		if b.GetMessages()[0].GetChannel() == "time-ch" {
			first = append(first, b.GetMessages()[0].GetPosition().GetOffset())
		}
	}
	assert.Equal(t, []uint64{2, 3}, first, "since_time=2000 replays the entries at or after the timestamp")

	completes := recoverCompletes(msgs)
	require.Len(t, completes, 2)
	byChannel := map[string]*clientpb.RecoverComplete{}
	for _, c := range completes {
		byChannel[c.GetChannel()] = c
	}
	require.Contains(t, byChannel, "time-ch")
	assert.False(t, byChannel["time-ch"].GetTruncated())
	assert.False(t, byChannel["time-ch"].GetGap())
	assert.Equal(t, uint64(3), byChannel["time-ch"].GetPosition().GetOffset())

	require.Contains(t, byChannel, "time-ch-2")
	assert.False(t, byChannel["time-ch-2"].GetGap(),
		"a provably empty tail is a clean empty replay, not a gap")
	_, offsetSet := posOffset(byChannel["time-ch-2"].GetPosition())
	assert.False(t, offsetSet,
		"a position-less empty replay echoes no offset (nothing was delivered, nothing to merge)")
}

// --- memory broker end-to-end (rewind + since_time through the real
// broker's HistoryLatest / HistorySinceTime) ---

func TestRecovery_MemoryBroker_RewindLatestNThenLive(t *testing.T) {
	ctx := context.Background()

	node := NewNode(nil)
	node.SetBroker(NewMemoryBroker(MemoryBrokerOptions{}))
	_ = node.Run(ctx)
	defer node.Shutdown()

	const ch = "dev:rewind"
	for i := 0; i < 30; i++ {
		_, err := node.Publish(ch, &Publication{Payload: []byte{byte('a' + i)}, Kind: PayloadKindBinary})
		require.NoError(t, err)
	}

	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "connect-1",
		Envelope: &clientpb.InboundMessage_Connect{
			Connect: &clientpb.Connect{
				Version:  testProtocolVersion,
				ClientId: "client-1",
				Subscriptions: []*clientpb.Subscription{
					{Channel: ch, Rewind: 20},
				},
			},
		},
	}))

	msgs := outboundMessages(t, transport)
	replays := publicationOffsets(replayPublications(msgs))
	require.Len(t, replays, 20, "the memory broker serves the newest 20 of the 30 retained")
	assert.Equal(t, uint64(11), replays[0])
	assert.Equal(t, uint64(30), replays[len(replays)-1])
	completes := recoverCompletes(msgs)
	require.Len(t, completes, 1)
	assert.False(t, completes[0].GetTruncated())

	// Live continuation: the publication published after the replay arrives
	// as a live (non-replay) frame.
	_, err = node.Publish(ch, &Publication{Payload: []byte("live"), Kind: PayloadKindBinary})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		for _, f := range prr11AllFrames(t, transport) {
			for _, b := range f.GetPublication().GetMessages() {
				if !b.GetReplay() && b.GetChannel() == ch && string(b.GetPayload().GetBinary()) == "live" {
					return true
				}
			}
		}
		return false
	}, 5*time.Second, 20*time.Millisecond, "after the rewind replay the subscription continues live")
}

func TestMemoryBroker_HistorySinceTimeFilterAndGaps(t *testing.T) {
	ctx := context.Background()
	broker := NewMemoryBroker(MemoryBrokerOptions{})

	node := NewNode(nil)
	node.SetBroker(broker)
	require.NoError(t, node.Run(ctx))
	defer node.Shutdown()

	const ch = "dev:since"
	before := time.Now().UnixMilli()
	for i := 0; i < 3; i++ {
		_, err := node.Publish(ch, &Publication{Payload: []byte("m"), Kind: PayloadKindBinary})
		require.NoError(t, err)
	}

	// Start before the first publish: the whole retained range, no gap (the
	// ring is below capacity — nothing ever evicted).
	page, err := broker.HistorySinceTime(ch, before, 100)
	require.NoError(t, err)
	require.Len(t, page.Publications, 3)
	assert.False(t, page.Gap)
	assert.False(t, page.HasMore)

	// Start far in the future: provably empty, no gap (eviction only drops
	// the oldest entries — nothing at/after the start would ever be missing).
	page, err = broker.HistorySinceTime(ch, before+60_000, 100)
	require.NoError(t, err)
	assert.Empty(t, page.Publications)
	assert.False(t, page.Gap, "an empty tail the broker can prove is a clean page")

	// Head-trim case: a full ring evicts, so a start before the (new) head
	// cannot prove the skipped region empty — HeadTrimmed.
	small := NewMemoryBroker(MemoryBrokerOptions{HistorySize: 2})
	node2 := NewNode(nil)
	node2.SetBroker(small)
	require.NoError(t, node2.Run(ctx))
	defer node2.Shutdown()
	before2 := time.Now().UnixMilli()
	for i := 0; i < 3; i++ {
		_, err := node2.Publish(ch, &Publication{Payload: []byte("m"), Kind: PayloadKindBinary})
		require.NoError(t, err)
	}
	page, err = small.HistorySinceTime(ch, before2, 100)
	require.NoError(t, err)
	require.Len(t, page.Publications, 2, "the ring retained only the newest 2")
	assert.True(t, page.Gap, "entries between the start and the retained head may have been evicted: head-trimmed gap")
	assert.Equal(t, HistoryGapHeadTrimmed, page.GapReason)
}

// --- server-initiated subscription notifications (cluster_commands.go) ---

func TestServerAPI_SubscribeSession_NotifiesSession(t *testing.T) {
	ctx := context.Background()
	node := NewNode(nil)
	node.SetBroker(&fakeEpochHistoryBroker{epoch: "v2"})
	_ = node.Run(ctx)
	defer node.Shutdown()

	hooks := &prr11HookProxy{}
	require.NoError(t, node.AddProxy(hooks, "notify.*", session.SystemMethodOnSubscribed))
	require.NoError(t, node.AddProxy(hooks, "notify.*", session.SystemMethodOnUnsubscribed))

	client, transport := prr11Connect(t, node, "sess-notify")
	_ = client

	ok, err := node.SubscribeSession(ctx, node.APIPrincipal(), "sess-notify", "notify.ch")
	require.NoError(t, err)
	require.True(t, ok)

	frames := prr11AllFrames(t, transport)
	subs := prr11Subscribed(frames)
	require.Len(t, subs, 1, "the Server API subscribe must notify the target session")
	change := subs[0]
	assert.Equal(t, clientpb.SubscriptionReason_SUBSCRIPTION_REASON_SERVER_API, change.GetReason())
	require.Len(t, change.GetSubscriptions(), 1)
	assert.Equal(t, "notify.ch", change.GetSubscriptions()[0].GetChannel())
	assert.NotEmpty(t, frames[0].Id, "a server-initiated envelope carries a server-generated UUID")

	assert.Equal(t, []string{"notify.ch"}, hooks.subscribedHooks,
		"the server-initiated subscribe fires the $on_subscribed hook (P1-17)")
	require.Len(t, hooks.identities, 1)
	assert.Equal(t, "sess-notify", hooks.identities[0].SessionID)
	assert.Equal(t, "user-1", hooks.identities[0].UserID)

	// Idempotent re-subscribe: nothing new to announce.
	snapshot := transport.getMessageCount()
	ok, err = node.SubscribeSession(ctx, node.APIPrincipal(), "sess-notify", "notify.ch")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, snapshot, transport.getMessageCount(),
		"an idempotent re-subscribe adds nothing the session does not already hold: no second envelope")
	assert.Len(t, hooks.subscribedHooks, 1, "no duplicate hook call either")
}

func TestServerAPI_UnsubscribeSession_NotifiesSession(t *testing.T) {
	ctx := context.Background()
	node := NewNode(nil)
	node.SetBroker(&fakeEpochHistoryBroker{epoch: "v2"})
	_ = node.Run(ctx)
	defer node.Shutdown()

	hooks := &prr11HookProxy{}
	require.NoError(t, node.AddProxy(hooks, "notify.*", session.SystemMethodOnSubscribed))
	require.NoError(t, node.AddProxy(hooks, "notify.*", session.SystemMethodOnUnsubscribed))

	client, transport := prr11Connect(t, node, "sess-unnotify")
	_ = client

	ok, err := node.SubscribeSession(ctx, node.APIPrincipal(), "sess-unnotify", "notify.ch")
	require.NoError(t, err)
	require.True(t, ok)
	snapshot := transport.getMessageCount()

	ok, err = node.UnsubscribeSession(ctx, node.APIPrincipal(), "sess-unnotify", "notify.ch")
	require.NoError(t, err)
	require.True(t, ok)

	frames := prr11AllFrames(t, transport)[snapshot:]
	unsubs := prr11Unsubscribed(frames)
	require.Len(t, unsubs, 1, "the Server API unsubscribe must notify the target session")
	assert.Equal(t, []string{"notify.ch"}, unsubs[0].GetChannels())
	assert.Equal(t, clientpb.SubscriptionReason_SUBSCRIPTION_REASON_SERVER_API, unsubs[0].GetReason())
	assert.Equal(t, []string{"notify.ch"}, hooks.unsubscribedHooks,
		"the server-initiated unsubscribe fires the $on_unsubscribed hook (P1-17)")

	// Unsubscribing a channel the session does not hold: no envelope.
	snapshot = transport.getMessageCount()
	ok, err = node.UnsubscribeSession(ctx, node.APIPrincipal(), "sess-unnotify", "notify.ch")
	require.NoError(t, err)
	require.True(t, ok, "removing a not-held subscription is a no-op success")
	assert.Equal(t, snapshot, transport.getMessageCount(), "no notification for a no-op unsubscribe")
}

func TestServerAPI_SubscribeSession_NamespaceMismatchRejected(t *testing.T) {
	ctx := context.Background()
	node := NewNode(nil)
	node.SetBroker(&fakeEpochHistoryBroker{epoch: "v2"})
	_ = node.Run(ctx)
	defer node.Shutdown()

	client, transport := prr11Connect(t, node, "sess-ns")
	client.SetNamespaceForTest("acme")

	ok, err := node.SubscribeSession(ctx, node.APIPrincipal(), "sess-ns", "other:chat")
	require.NoError(t, err)
	assert.False(t, ok, "an out-of-namespace channel must fail the command")

	frames := prr11AllFrames(t, transport)
	assert.Empty(t, prr11Subscribed(frames), "no envelope on a rejected subscribe")
	_, registered := node.Hub().LookupSubscriber("other:chat", client)
	assert.False(t, registered, "the rejected channel must not register")

	ok, err = node.UnsubscribeSession(ctx, node.APIPrincipal(), "sess-ns", "other:chat")
	require.NoError(t, err)
	assert.False(t, ok, "the unsubscribe direction enforces the same namespace gate")
	assert.Empty(t, prr11Unsubscribed(prr11AllFrames(t, transport)))
}

func TestServerAPI_SubscribeSession_ChannelLimitRejected(t *testing.T) {
	ctx := context.Background()
	node := NewNode(&config.Server{Limits: config.Limits{MaxSubscriptionsPerClient: 1}})
	node.SetBroker(&fakeEpochHistoryBroker{epoch: "v2"})
	_ = node.Run(ctx)
	defer node.Shutdown()

	client, transport := prr11Connect(t, node, "sess-limit")
	_ = client

	ok, err := node.SubscribeSession(ctx, node.APIPrincipal(), "sess-limit", "limit.a")
	require.NoError(t, err)
	require.True(t, ok)

	snapshot := transport.getMessageCount()
	ok, err = node.SubscribeSession(ctx, node.APIPrincipal(), "sess-limit", "limit.b")
	require.NoError(t, err)
	assert.False(t, ok, "over max_subscriptions_per_client the command fails (no disconnect code applies)")
	assert.Equal(t, snapshot, transport.getMessageCount(), "no envelope on a rejected subscribe")
	_, registered := node.Hub().LookupSubscriber("limit.b", client)
	assert.False(t, registered)
}

// TestClientInitiatedSubscribe_NoServerEnvelope pins the boundary on a real
// node: the client's own subscribe/unsubscribe produce only their acks.
func TestClientInitiatedSubscribe_NoServerEnvelope(t *testing.T) {
	ctx := context.Background()
	node := NewNode(nil)
	node.SetBroker(&fakeEpochHistoryBroker{epoch: "v2"})
	_ = node.Run(ctx)
	defer node.Shutdown()

	transport := &capturingTransport{}
	client, _, err := NewClient(ctx, node, transport, JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs("sess-quiet", "user-1", "client-1")
	require.NoError(t, node.AddClient(client))

	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "sub-1",
		Envelope: &clientpb.InboundMessage_Subscribe{
			Subscribe: &clientpb.Subscribe{Subscriptions: []*clientpb.Subscription{{Channel: "quiet.ch"}}},
		},
	}))
	require.NoError(t, client.HandleMessage(ctx, &clientpb.InboundMessage{
		Id: "unsub-1",
		Envelope: &clientpb.InboundMessage_Unsubscribe{
			Unsubscribe: &clientpb.Unsubscribe{Channels: []string{"quiet.ch"}},
		},
	}))

	frames := prr11AllFrames(t, transport)
	assert.Empty(t, prr11Subscribed(frames), "client-initiated subscribe never emits Subscribed")
	assert.Empty(t, prr11Unsubscribed(frames), "client-initiated unsubscribe never emits Unsubscribed")
}
