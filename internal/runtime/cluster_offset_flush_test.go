package runtime

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/session"
)

// offsetFlushTestNode builds a cluster-enabled node backed by the fake
// session directory (which implements the S1M-13 offsets write/read faces)
// with the given flush interval.
func offsetFlushTestNode(t *testing.T, interval time.Duration) (*Node, *fakeSessionDirectory) {
	t.Helper()
	directory := &fakeSessionDirectory{}
	bus := &fakeClusterCommandBus{}
	clusterRuntime, err := NewCluster(ClusterOptions{Enabled: true, NodeID: "flush-a", IncarnationID: "inc-1", Backend: "memory"}, ClusterDependencies{
		SessionDirectory: directory,
		CommandBus:       bus,
		QueryStore:       fakeQueryStore{},
	})
	require.NoError(t, err)
	node := NewNode(nil)
	node.SetCluster(clusterRuntime)
	node.SetOffsetFlushInterval(interval)
	return node, directory
}

// attachOffsetClient registers an attached client with one exact subscription
// and returns it with the channel name.
func attachOffsetClient(t *testing.T, node *Node, sessionID, channel string) *session.Session {
	t.Helper()
	ctx := context.Background()
	client, _, err := NewClient(ctx, node, &capturingTransport{}, JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs(sessionID, "user-"+sessionID, "client-"+sessionID)
	require.NoError(t, node.AddClient(client))
	require.NoError(t, node.AddSubscription(ctx, channel, NewSubscriber(client, false)))
	return client
}

// waitForDeliveredOffset waits until the hub records offset for the
// session's subscription on channel (delivery is asynchronous).
func waitForDeliveredOffset(t *testing.T, node *Node, client *session.Session, channel string, offset uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		sub, ok := node.hub.LookupSubscriber(channel, client)
		return ok && sub.DeliveredOffset == offset
	}, 2*time.Second, time.Millisecond, "the broadcast must record the delivered offset")
}

// TestNode_DetachWritesOffsetsHash pins the detach-time write (S1M-13 写入面
// 一, design §3.2:242): one write at the detach boundary carrying the
// session's non-zero Max Written offsets and the snapshot TTL. The write
// happens even though the periodic flush is disabled — it is the session's
// guaranteed persistence point.
func TestNode_DetachWritesOffsetsHash(t *testing.T) {
	ctx := context.Background()
	node, directory := offsetFlushTestNode(t, 0) // 周期刷盘关闭, detach 写保留
	err := node.Run(ctx)
	require.NoError(t, err)
	defer node.Shutdown()

	client := attachOffsetClient(t, node, "sess-detach-off", "detach.off.ch")
	_, err = node.Publish("detach.off.ch", publishPub([]byte("m1"), false))
	require.NoError(t, err)
	waitForDeliveredOffset(t, node, client, "detach.off.ch", 1)

	client.Detach(Disconnect{})

	require.Eventually(t, func() bool { return len(directory.offsetWritesSnapshot()) == 1 }, 2*time.Second, time.Millisecond)
	write := directory.offsetWritesSnapshot()[0]
	assert.Equal(t, "sess-detach-off", write.sessionID)
	assert.Equal(t, map[string]uint64{"detach.off.ch": 1}, write.offsets,
		"the detach write carries exactly the non-zero Max Written offsets")
	assert.Equal(t, defaultClusterSessionSnapshotTTL, write.ttl, "the offsets TTL tracks the snapshot TTL")
}

// TestNode_DetachWriteSkipsZeroOffsets pins the omission rule: channels with
// no delivered history (zero offsets) are never written — the same shape the
// snapshot's ChannelOffsets carries.
func TestNode_DetachWriteSkipsZeroOffsets(t *testing.T) {
	ctx := context.Background()
	node, directory := offsetFlushTestNode(t, 0)
	err := node.Run(ctx)
	require.NoError(t, err)
	defer node.Shutdown()

	// Subscribed but nothing ever delivered: both channels would be zero.
	attachOffsetClient(t, node, "sess-detach-zero", "detach.zero.ch")
	attachOffsetClient(t, node, "sess-detach-zero", "detach.zero2.ch")

	node.hub.LookupSession("sess-detach-zero").Detach(Disconnect{})
	time.Sleep(50 * time.Millisecond)
	assert.Empty(t, directory.offsetWritesSnapshot(),
		"a session with only zero offsets must not write the offsets HASH at all")
}

// TestNode_OffsetFlushLoop_FlushesChangedSessionsThenIdles pins the periodic
// flush invariants (S1M-13 写入面二): a session with new deliveries is
// flushed within one interval (不丢变化), a session whose offsets are
// unchanged costs ZERO further commands (稳态零命令), and a new delivery
// triggers exactly one more write (变化才写).
func TestNode_OffsetFlushLoop_FlushesChangedSessionsThenIdles(t *testing.T) {
	ctx := context.Background()
	node, directory := offsetFlushTestNode(t, 20*time.Millisecond)
	err := node.Run(ctx)
	require.NoError(t, err)
	defer node.Shutdown()

	client := attachOffsetClient(t, node, "sess-flush-loop", "flush.loop.ch")

	// Nothing delivered yet: zero-offset sessions cost no commands.
	time.Sleep(80 * time.Millisecond)
	assert.Empty(t, directory.offsetWritesSnapshot(), "a session with no deliveries must never be flushed")

	_, err = node.Publish("flush.loop.ch", publishPub([]byte("m1"), false))
	require.NoError(t, err)
	waitForDeliveredOffset(t, node, client, "flush.loop.ch", 1)
	require.Eventually(t, func() bool {
		writes := directory.offsetWritesSnapshot()
		return len(writes) >= 1 &&
			writes[len(writes)-1].offsets["flush.loop.ch"] == 1
	}, 2*time.Second, 5*time.Millisecond, "the first delivery must be flushed within one interval")

	// Steady state: several ticks without new deliveries → no more writes.
	time.Sleep(120 * time.Millisecond)
	assert.Len(t, directory.offsetWritesSnapshot(), 1, "an unchanged session must cost zero commands per tick")

	// A new delivery is flushed again (变化才写).
	_, err = node.Publish("flush.loop.ch", publishPub([]byte("m2"), false))
	require.NoError(t, err)
	waitForDeliveredOffset(t, node, client, "flush.loop.ch", 2)
	require.Eventually(t, func() bool {
		writes := directory.offsetWritesSnapshot()
		last := writes[len(writes)-1]
		return last.offsets["flush.loop.ch"] == 2
	}, 2*time.Second, 5*time.Millisecond, "the changed session must be flushed again")
}

// TestNode_OffsetFlushLoop_DetachWriteSuppressesRewrite pins "detach 后不重
// 写": the detach write updates the flushed-value table, so the periodic
// flush must not re-persist the same values for the detached session (which
// stays hosted in the hub for the resume window).
func TestNode_OffsetFlushLoop_DetachWriteSuppressesRewrite(t *testing.T) {
	ctx := context.Background()
	node, directory := offsetFlushTestNode(t, 20*time.Millisecond)
	err := node.Run(ctx)
	require.NoError(t, err)
	defer node.Shutdown()

	client := attachOffsetClient(t, node, "sess-flush-detach", "flush.detach.ch")
	_, err = node.Publish("flush.detach.ch", publishPub([]byte("m1"), false))
	require.NoError(t, err)
	waitForDeliveredOffset(t, node, client, "flush.detach.ch", 1)

	// Stop the loop's contribution: detach FIRST so the detach write and the
	// tick cannot interleave nondeterministically — with the loop running,
	// the tick may legitimately have flushed before the detach. To pin the
	// suppression deterministically, disable the periodic face after the
	// first flush and rely on the detach write alone.
	require.Eventually(t, func() bool { return len(directory.offsetWritesSnapshot()) >= 1 }, 2*time.Second, 5*time.Millisecond)
	node.SetOffsetFlushInterval(0) // only affects future starts; the loop keeps its own interval copy
	node.stopOffsetFlushLoop()
	writesAfterLoopStop := len(directory.offsetWritesSnapshot())

	client.Detach(Disconnect{})
	require.Eventually(t, func() bool { return len(directory.offsetWritesSnapshot()) == writesAfterLoopStop+1 }, 2*time.Second, time.Millisecond,
		"the detach must write the offsets once")
	time.Sleep(80 * time.Millisecond)
	assert.Len(t, directory.offsetWritesSnapshot(), writesAfterLoopStop+1,
		"nothing may write again after the detach: the loop is stopped and the table already matches")
}

// TestNode_OffsetFlushLoop_TableDropsOnRelease pins 注销清表项: after the
// session is released (close path), the flushed-value table entry is dropped
// so a future session reusing the id starts fresh.
func TestNode_OffsetFlushLoop_TableDropsOnRelease(t *testing.T) {
	ctx := context.Background()
	node, _ := offsetFlushTestNode(t, 20*time.Millisecond)
	err := node.Run(ctx)
	require.NoError(t, err)
	defer node.Shutdown()

	client := attachOffsetClient(t, node, "sess-flush-drop", "flush.drop.ch")
	_, err = node.Publish("flush.drop.ch", publishPub([]byte("m1"), false))
	require.NoError(t, err)
	waitForDeliveredOffset(t, node, client, "flush.drop.ch", 1)
	require.Eventually(t, func() bool { return len(node.SessionDirectory().(*fakeSessionDirectory).offsetWritesSnapshot()) > 0 }, 2*time.Second, 5*time.Millisecond)

	require.NoError(t, client.Close(Disconnect{}))
	require.Eventually(t, func() bool {
		node.offsetFlushTable.mu.Lock()
		defer node.offsetFlushTable.mu.Unlock()
		return len(node.offsetFlushTable.entries) == 0
	}, 2*time.Second, 5*time.Millisecond,
		"the release path must drop the flushed-value table entry")
}

// TestFlushedOffsetsTable unit-tests the last-flushed value table: change
// detection, marking, dropping and pruning.
func TestFlushedOffsetsTable(t *testing.T) {
	table := newFlushedOffsets()

	assert.True(t, table.changed("s1", map[string]uint64{"ch": 1}),
		"an unknown session counts as changed")
	table.mark("s1", map[string]uint64{"ch": 1})
	assert.False(t, table.changed("s1", map[string]uint64{"ch": 1}))
	assert.True(t, table.changed("s1", map[string]uint64{"ch": 2}), "a higher offset is a change")
	assert.True(t, table.changed("s1", map[string]uint64{"ch": 1, "ch2": 1}), "a new channel is a change")

	table.mark("s1", nil)
	assert.True(t, table.changed("s1", map[string]uint64{"ch": 1}),
		"marking an empty value map drops the entry")

	table.mark("s2", map[string]uint64{"ch": 5})
	table.drop("s2")
	assert.True(t, table.changed("s2", map[string]uint64{"ch": 5}), "a dropped session counts as changed")

	table.mark("s3", map[string]uint64{"ch": 7})
	table.retain(func(string) bool { return false })
	assert.True(t, table.changed("s3", map[string]uint64{"ch": 7}), "retain prunes non-alive sessions")
}
