package redisbroker

// PRR-09 Redis-face tests: the member record carries data (JSON field, so
// old records decode with empty data), the data survives a store restart
// (fresh store instance over the same Redis), and the UPDATE occupancy event
// crosses the shared live bus with its enum action and data map intact.

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/occupancy"
	"github.com/deeplooplabs/messageloop/internal/stream"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// prr09OwnerRedisConfig mirrors requirePresenceOwnerRedis's config so a test
// can open a second store over the same DB (the "restart" reader).
func prr09OwnerRedisConfig(t *testing.T) config.RedisConfig {
	t.Helper()
	return config.RedisConfig{
		Addr:     firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_ADDR"), "127.0.0.1:6379"),
		Password: firstNonEmpty(os.Getenv("MESSAGELOOP_TEST_REDIS_PASSWORD"), os.Getenv("REDIS_PASSWORD")),
		DB:       presenceOwnerTestDB,
	}
}

// TestRedisPresenceStore_UpdateDataRoundTrip pins the store-level PRR-09
// face: UpdateData replaces the data map whole (never merged), a member with
// no record is ErrNotPresent, a legacy JSON record without a data field
// decodes as empty (no double-read needed — protobuf/JSON defaults carry
// it), and a re-Add (subscribe refresh / restore) keeps the stored data.
func TestRedisPresenceStore_UpdateDataRoundTrip(t *testing.T) {
	store, _ := requirePresenceOwnerRedis(t)
	ctx := context.Background()
	ch := "pr09.update.ch"

	require.NoError(t, store.Add(ctx, ch, &occupancy.PresenceInfo{
		ClientID: "c1", UserID: "u1", SessionID: "c1", ConnectClientID: "dev-1",
		Data: map[string]string{"seed": "1"},
	}))

	present, err := store.Get(ctx, ch)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"seed": "1"}, present["c1"].Data,
		"Add stores the data it was given")

	// Whole replacement: a new map wins, the old keys are gone.
	require.NoError(t, store.UpdateData(ctx, ch, "c1", map[string]string{"status": "typing", "v": "2"}))
	present, err = store.Get(ctx, ch)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"status": "typing", "v": "2"}, present["c1"].Data,
		"UpdateData replaces the map wholesale")

	// Empty map clears the data.
	require.NoError(t, store.UpdateData(ctx, ch, "c1", map[string]string{}))
	present, err = store.Get(ctx, ch)
	require.NoError(t, err)
	require.Empty(t, present["c1"].Data, "an empty replacement clears the data")

	// The updated record still decodes for the member read path: the data
	// field lands in the same JSON block the owner fields live in.
	require.NoError(t, store.UpdateData(ctx, ch, "c1", map[string]string{"status": "busy"}))
	raw, err := store.client.Get(ctx, store.memberKey(ch, "c1")).Result()
	require.NoError(t, err)
	require.Contains(t, raw, `"session_id":"c1"`, "the record keeps its JSON shape")
	require.Contains(t, raw, `"data":{"status":"busy"}`)

	// Legacy record shape: strip the data field entirely — an old writer's
	// blob. It must decode with empty data, not error.
	require.NoError(t, store.client.Set(ctx, store.memberKey(ch, "legacy"),
		`{"client_id":"legacy","user_id":"u2","connected_at":5}`, 0).Err())
	_, err = store.client.SAdd(ctx, store.indexKey(ch), "legacy").Result()
	require.NoError(t, err)
	present, err = store.Get(ctx, ch)
	require.NoError(t, err)
	require.Contains(t, present, "legacy")
	require.Empty(t, present["legacy"].Data, "a legacy record without a data field reads as unset")

	// Re-Add with a data-less record (the SetPresenceForSession shape) keeps
	// the stored data: subscribe refresh / cluster restore must not drop it.
	require.NoError(t, store.Add(ctx, ch, &occupancy.PresenceInfo{
		ClientID: "c1", UserID: "u1", SessionID: "c1", ConnectClientID: "dev-1",
	}))
	present, err = store.Get(ctx, ch)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"status": "busy"}, present["c1"].Data,
		"a re-Add without data carries the stored data forward")

	// A fresh join after Remove starts data-less: the record was deleted.
	require.NoError(t, store.Remove(ctx, ch, "c1"))
	require.NoError(t, store.Add(ctx, ch, &occupancy.PresenceInfo{ClientID: "c1", UserID: "u1"}))
	present, err = store.Get(ctx, ch)
	require.NoError(t, err)
	require.Empty(t, present["c1"].Data, "a fresh join after Remove has no data")

	// Updating a member that is not present reports ErrNotPresent.
	require.ErrorIs(t, store.UpdateData(ctx, ch, "ghost", map[string]string{"k": "v"}), occupancy.ErrNotPresent)
}

// TestRedisPresenceStore_DataSurvivesRestart pins the persistence face: the
// data lives in the member record, so a store instance created after the
// writer is gone ("restart") reads the same data — nothing about it is
// node-local.
func TestRedisPresenceStore_DataSurvivesRestart(t *testing.T) {
	store, _ := requirePresenceOwnerRedis(t)
	ctx := context.Background()
	ch := "pr09.restart.ch"

	require.NoError(t, store.Add(ctx, ch, &occupancy.PresenceInfo{
		ClientID: "c1", UserID: "u1", SessionID: "c1",
	}))
	require.NoError(t, store.UpdateData(ctx, ch, "c1", map[string]string{"status": "afk"}))

	// A brand-new store over the same Redis (the post-restart reader).
	reborn := NewPresenceStore(prr09OwnerRedisConfig(t)).(*redisPresenceStore)
	t.Cleanup(func() { _ = reborn.client.Close() })
	present, err := reborn.Get(ctx, ch)
	require.NoError(t, err)
	require.Contains(t, present, "c1", "the member survives the restart")
	require.Equal(t, map[string]string{"status": "afk"}, present["c1"].Data,
		"the member data survives the restart")
}

// TestRedisBroker_OccupancyUpdateCrossesBus pins the live-bus face for
// PRR-09: an UPDATE occupancy event published by one broker arrives at the
// other broker's occupancy handler with the enum action and the data map
// intact (the protojson envelope carries both), and the gen is untouched.
func TestRedisBroker_OccupancyUpdateCrossesBus(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	brokerA := New(redisCfg).(*redisBroker)
	brokerB := New(redisCfg).(*redisBroker)
	t.Cleanup(func() { _ = brokerB.client.Close() })

	occA := make(chan occupancy.OccupancyEvent, 8)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan error, 1)
	require.NoError(t, brokerA.SetOccupancyHandler(func(_ string, evt occupancy.OccupancyEvent) error {
		occA <- evt
		return nil
	}))
	go func() { started <- brokerA.Start(ctx, func(string, *stream.Publication) error { return nil }) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-started:
		case <-time.After(3 * time.Second):
		}
	})

	require.NoError(t, brokerA.Subscribe("pr09.ch"))
	waitLiveActive(t, brokerA, []string{brokerA.opts.PubSubPrefix + "pr09.ch"})

	require.NoError(t, brokerB.PublishOccupancy("pr09.ch", occupancy.OccupancyEvent{
		Gen: 9,
		Event: &clientpb.PresenceEvent{
			Channel: "pr09.ch",
			Action:  clientpb.PresenceAction_UPDATE,
			Info: &sharedv2.PresenceInfo{
				SessionId: "sess-x", UserId: "u1", ClientId: "dev-1", ConnectedAt: 42,
				Data: map[string]string{"status": "typing"},
			},
		},
	}))
	select {
	case evt := <-occA:
		require.Equal(t, uint64(9), evt.Gen, "the gen must survive the live bus untouched")
		require.Equal(t, clientpb.PresenceAction_UPDATE, evt.Event.GetAction(),
			"the enum action must decode back to UPDATE")
		require.Equal(t, map[string]string{"status": "typing"}, evt.Event.GetInfo().GetData(),
			"the data map must survive the protojson envelope")
	case <-time.After(5 * time.Second):
		t.Fatal("the interested node's occupancy handler did not receive the UPDATE")
	}
}
