package redisbroker

// PRR-10 tests: the server-stamped publisher identity rides the Redis
// storage and live envelopes, and survives a broker restart (a fresh broker
// instance reading the same stream replays identity and original time).
// Records written before PRR-10 (no "ci" key) decode with a nil identity —
// protobuf-default absence, no dual read.

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/stream"
)

// TestRedisBroker_PublishTimeAndIdentitySurviveRestart publishes with an
// identity, closes the broker, opens a fresh one on the same Redis stream
// (the restart shape) and reads history: the stored publish time and the
// publisher identity come back unchanged.
func TestRedisBroker_PublishTimeAndIdentitySurviveRestart(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ch := "prr10-restart"

	broker1 := New(redisCfg).(*redisBroker)
	stored, err := broker1.Publish(ch, &stream.Publication{
		Payload:    []byte("persisted"),
		Kind:       stream.PayloadKindText,
		ClientInfo: &stream.ClientInfo{UserID: "user-1", ClientID: "client-1", SessionID: "session-1"},
	})
	require.NoError(t, err)
	require.NotZero(t, stored)
	require.NoError(t, broker1.client.Close())

	// A restarted broker: a fresh instance over the same stream prefix/DB.
	broker2 := New(redisCfg).(*redisBroker)
	t.Cleanup(func() { _ = broker2.client.Close() })

	page, err := broker2.History(ch, 0, 10)
	require.NoError(t, err)
	require.Len(t, page.Pubs(), 1, "the publication must survive the restart")
	pub := page.Pubs()[0]
	assert.Equal(t, stored, pub.Offset, "offset identity survives")
	assert.NotZero(t, pub.Time, "the stored publish time survives")
	assert.LessOrEqual(t, pub.Time, time.Now().UnixMilli())
	require.NotNil(t, pub.ClientInfo, "the publisher identity survives the restart")
	assert.Equal(t, "user-1", pub.ClientInfo.UserID)
	assert.Equal(t, "client-1", pub.ClientInfo.ClientID)
	assert.Equal(t, "session-1", pub.ClientInfo.SessionID)
}

// TestRedisMessage_ClientInfoEncoding pins the envelope encoding face: the
// identity serializes into the "ci" key, absent-key records (pre-PRR-10)
// decode to nil, and messageToPublication/publicationsFromMessages map both
// shapes.
func TestRedisMessage_ClientInfoEncoding(t *testing.T) {
	full := &redisMessage{
		Type:       messageTypePublication,
		Channel:    "ch",
		ClientInfo: &redisClientInfo{UserID: "u", ClientID: "c", SessionID: "s"},
	}
	raw, err := serializeMessage(full)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"ci"`)

	decoded, err := deserializeMessage(raw)
	require.NoError(t, err)
	require.NotNil(t, decoded.ClientInfo)
	assert.Equal(t, "u", decoded.ClientInfo.UserID)
	require.NotNil(t, decoded.clientInfoToPublication())
	assert.Equal(t, "s", decoded.clientInfoToPublication().SessionID)

	// A pre-PRR-10 record: no ci key at all.
	legacy, err := json.Marshal(&redisMessage{Type: messageTypePublication, Channel: "ch"})
	require.NoError(t, err)
	var legacyMsg redisMessage
	require.NoError(t, json.Unmarshal(legacy, &legacyMsg))
	assert.Nil(t, legacyMsg.ClientInfo, "records without ci decode to nil identity")
	assert.Nil(t, legacyMsg.clientInfoToPublication())

	// The live-envelope mapping keeps the identity for the fan-out.
	pub := messageToPublication("ch", decoded, 7)
	require.NotNil(t, pub.ClientInfo)
	assert.Equal(t, "c", pub.ClientInfo.ClientID)
}

// TestRedisBroker_TransientLiveEnvelopeCarriesIdentity subscribes to the
// live bus, publishes a transient publication with an identity and asserts
// the live envelope delivers both the publish time and the identity.
func TestRedisBroker_TransientLiveEnvelopeCarriesIdentity(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	broker := New(redisCfg).(*redisBroker)
	t.Cleanup(func() { _ = broker.client.Close() })

	ch := "prr10-transient"
	sub := broker.client.Subscribe(context.Background(), broker.opts.PubSubPrefix+ch)
	defer func() { _ = sub.Close() }()
	_, err := sub.Receive(context.Background())
	require.NoError(t, err)

	err = broker.PublishTransient(ch, &stream.Publication{
		Payload:    []byte("tick"),
		Kind:       stream.PayloadKindText,
		ClientInfo: &stream.ClientInfo{UserID: "u-t", ClientID: "c-t", SessionID: "s-t"},
	})
	require.NoError(t, err)

	live, err := sub.ReceiveTimeout(context.Background(), 2*time.Second)
	require.NoError(t, err)
	redisLive, ok := live.(*redis.Message)
	require.True(t, ok, "the live bus must deliver a redis pub/sub message")
	redisMsg, err := deserializeMessage([]byte(redisLive.Payload))
	require.NoError(t, err)
	require.NotNil(t, redisMsg.ClientInfo, "the transient live envelope carries the identity")
	assert.Equal(t, "u-t", redisMsg.ClientInfo.UserID)
	assert.Equal(t, "s-t", redisMsg.ClientInfo.SessionID)
	assert.NotZero(t, redisMsg.Time)
}
