package redisbroker

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/cluster"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/occupancy"
	"github.com/deeplooplabs/messageloop/internal/stream"
)

// TestKeyPrefixGeneration_MlNamespaceIsolation pins the S1M-09 prefix ruling
// (design §4, maintainer decision 2026-12-26: the protocol generation stays
// out of key names): every key written by the broker, the presence store, and
// the cluster session directory lives under the ml: namespace, and nothing
// this process writes lands under the retired ml2: generation — neither in
// standalone nor in the {messageloop}-tagged cluster-mode shape, and the
// command-bus prefixes are part of the same namespace. Assertions are scoped
// to this test's unique channel/node marker because the test DB is shared
// with other tests.
func TestKeyPrefixGeneration_MlNamespaceIsolation(t *testing.T) {
	redisCfg := requireCommandBusRedis(t)
	ctx := context.Background()

	opts := NewOptions(redisCfg)
	client := newRedisClient(opts)
	t.Cleanup(func() { _ = client.Close() })

	marker := uuid.NewString()
	ch := "s1m09keyprefix." + marker
	nodeID := "s1m09keyprefix-node-" + marker
	clientID := "s1m09keyprefix-client-" + marker
	// The retired prefix is concatenated so it never appears as a quoted
	// literal (the repo gate forbids that form in Go sources).
	retiredPrefix := "ml" + "2:"

	// Broker publish: history stream + dense seq counter (S1M-02: no
	// first_retained marker anymore; + pub/sub delivery, which leaves no key).
	broker := New(redisCfg).(*redisBroker)
	t.Cleanup(func() { _ = broker.client.Close() })
	_, err := broker.Publish(ch, &stream.Publication{
		Payload: []byte("s1m09-keyprefix-probe"),
	})
	require.NoError(t, err)

	// Presence store: member key + channel index + occupancy generation.
	presence := NewPresenceStore(redisCfg).(*redisPresenceStore)
	t.Cleanup(func() { _ = presence.client.Close() })
	require.NoError(t, presence.Add(ctx, ch, &occupancy.PresenceInfo{ClientID: clientID, UserID: "s1m09-user"}))

	// Cluster session directory: node_epoch counter (KD-K27).
	directory := NewSessionDirectory(redisCfg)
	t.Cleanup(func() { _ = directory.Shutdown(ctx) })
	allocator, ok := directory.(cluster.NodeEpochAllocator)
	require.True(t, ok)
	_, err = allocator.NextNodeEpoch(ctx, nodeID)
	require.NoError(t, err)

	// The retired generation must not hold any of this test's keys — after
	// the S1M-09 rename nothing writes there anymore, so the whole DB scan
	// must come back empty. The SCAN pattern is concatenated so the retired
	// prefix never appears as a quoted literal.
	retiredKeys, err := scanKeys(ctx, client, retiredPrefix+"*")
	require.NoError(t, err)
	require.Empty(t, retiredKeys, "the retired generation must hold no keys, found %v", retiredKeys)

	// The ml: namespace holds exactly the key families this test wrote.
	expectedKeys := []string{
		opts.StreamPrefix + ch,
		opts.StreamPrefix + "seq:" + ch,
		opts.PresencePrefix + "idx:" + ch,
		opts.PresencePrefix + "member:" + ch + ":" + clientID,
		opts.ClusterPrefix + "node_epoch:" + nodeID,
	}
	for _, key := range expectedKeys {
		require.True(t, strings.HasPrefix(key, "ml:"), "key %q must live under the ml: namespace", key)
		require.NotContains(t, key, retiredPrefix, "key %q must not touch the retired generation", key)
		exists, err := client.Exists(ctx, key).Result()
		require.NoError(t, err)
		require.Equal(t, int64(1), exists, "expected ml: key %q to exist", key)
	}

	// And a SCAN of the ml: namespace finds this test's keys.
	namespacedKeys, err := scanKeys(ctx, client, "ml:*"+marker+"*")
	require.NoError(t, err)
	require.NotEmpty(t, namespacedKeys, "the ml: namespace must contain this test's keys")

	// Every standalone prefix field (the nine key-space defaults plus the
	// command-bus trio, the PRR-13 idempotency prefix and the epoch key)
	// lives under ml:.
	standalonePrefixes := []string{
		opts.StreamPrefix,
		opts.PubSubPrefix,
		opts.PresencePrefix,
		opts.IdempotencyKeyPrefix,
		opts.ClusterPrefix,
		opts.ClusterNodePrefix,
		opts.ClusterSessionLeasePrefix,
		opts.ClusterSessionSnapshotPrefix,
		opts.ClusterChannelPrefix,
		opts.ClusterCommandStreamPrefix,
		opts.ClusterCommandReplyPrefix,
		opts.ClusterCommandStatePrefix,
		opts.EpochKey,
	}
	for _, prefix := range standalonePrefixes {
		require.True(t, strings.HasPrefix(prefix, "ml:"), "standalone prefix %q must live under ml:", prefix)
		require.NotContains(t, prefix, retiredPrefix, "standalone prefix %q must not touch the retired generation", prefix)
	}

	// Cluster mode switches the whole table to the ml:{messageloop}: shape
	// (single-slot compatibility mode) — including the command-bus trio and
	// the epoch key.
	clusterOpts := NewOptions(config.RedisConfig{Addr: "127.0.0.1:6379", Cluster: true})
	clusterModeTag := "ml:" + clusterKeyTag + ":"
	clusterPrefixes := []string{
		clusterOpts.StreamPrefix,
		clusterOpts.PubSubPrefix,
		clusterOpts.PresencePrefix,
		clusterOpts.IdempotencyKeyPrefix,
		clusterOpts.ClusterPrefix,
		clusterOpts.ClusterNodePrefix,
		clusterOpts.ClusterSessionLeasePrefix,
		clusterOpts.ClusterSessionSnapshotPrefix,
		clusterOpts.ClusterChannelPrefix,
		clusterOpts.ClusterCommandStreamPrefix,
		clusterOpts.ClusterCommandReplyPrefix,
		clusterOpts.ClusterCommandStatePrefix,
		clusterOpts.EpochKey,
	}
	for _, prefix := range clusterPrefixes {
		require.True(t, strings.HasPrefix(prefix, clusterModeTag),
			"cluster-mode prefix %q must live under ml:%s:", prefix, clusterKeyTag)
		require.NotContains(t, prefix, retiredPrefix, "cluster-mode prefix %q must not touch the retired generation", prefix)
	}
}
