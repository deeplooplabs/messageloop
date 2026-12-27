package main

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	messageloopgo "github.com/deeplooplabs/messageloop/sdks/go"
)

// Fake event streams through the presence counters (spec §4: presence
// counting and the self-event filter, no real server).

func presenceEv(channel, action, session string) messageloopgo.PresenceEvent {
	return messageloopgo.PresenceEvent{
		Channel: channel,
		Action:  action,
		Info:    messageloopgo.PresenceInfo{SessionID: session},
	}
}

func TestPresenceStatsCounting(t *testing.T) {
	assert := assert.New(t)
	p := newPresenceStats()

	// A room of three: two others and one own event.
	p.Observe(presenceEv("dev:loadgen.room.0", "join", "sess-a"), "sess-own")
	p.Observe(presenceEv("dev:loadgen.room.0", "join", "sess-b"), "sess-own")
	p.Observe(presenceEv("dev:loadgen.room.0", "join", "sess-own"), "sess-own") // self-join defect

	rep := p.snapshot(true)
	assert.Equal(uint64(3), rep.Joins)
	assert.Equal(uint64(0), rep.Leaves)
	assert.Equal(uint64(1), rep.SelfJoin)
	assert.Equal(uint64(0), rep.SelfLeave)
	assert.Equal(uint64(1), rep.Channels)
	assert.Equal(uint64(3), rep.MaxChannelJoin)
	assert.Equal("dev:loadgen.room.0", rep.MaxJoinChannel)
	assert.Equal(map[string]int64{"dev:loadgen.room.0": 3}, rep.JoinLeaveDelta)

	// Everyone leaves; the delta returns to zero (no orphaned presence).
	p.Observe(presenceEv("dev:loadgen.room.0", "leave", "sess-a"), "sess-own")
	p.Observe(presenceEv("dev:loadgen.room.0", "leave", "sess-b"), "sess-own")
	p.Observe(presenceEv("dev:loadgen.room.0", "leave", "sess-own"), "sess-own") // self-leave defect

	rep = p.snapshot(true)
	assert.Equal(uint64(3), rep.Leaves)
	assert.Equal(uint64(1), rep.SelfLeave)
	assert.Empty(rep.JoinLeaveDelta, "fully joined and left rooms must show no join-leave delta")
}

func TestPresenceStatsPerChannelDeltaAndUnknown(t *testing.T) {
	assert := assert.New(t)
	p := newPresenceStats()

	// Room 0 balances, room 1 loses a leave (the orphan face), one unknown
	// action lands.
	p.Observe(presenceEv("dev:loadgen.room.0", "join", "s1"), "")
	p.Observe(presenceEv("dev:loadgen.room.0", "leave", "s1"), "")
	p.Observe(presenceEv("dev:loadgen.room.1", "join", "s2"), "")
	p.Observe(presenceEv("dev:loadgen.room.1", "join", "s3"), "")
	p.Observe(presenceEv("dev:loadgen.room.1", "leave", "s2"), "")
	p.Observe(presenceEv("dev:loadgen.room.2", "flap", "s4"), "")

	rep := p.snapshot(true)
	assert.Equal(uint64(0), rep.SelfJoin, "no self events in this stream")
	assert.Equal(uint64(3), rep.Joins)
	assert.Equal(uint64(2), rep.Leaves)
	assert.Equal(uint64(1), rep.UnknownAction)
	assert.Equal(uint64(3), rep.Channels)
	assert.Equal(map[string]int64{
		"dev:loadgen.room.1": 1,
	}, rep.JoinLeaveDelta, "room 0 balanced out; room 2's unknown action moves neither joins nor leaves")
}

func TestPresenceStatsSnapshotWithoutDelta(t *testing.T) {
	p := newPresenceStats()
	p.Observe(presenceEv("dev:loadgen.room.0", "join", "s1"), "")
	rep := p.snapshot(false)
	assert.Nil(t, rep.JoinLeaveDelta, "checkpoint face omits the per-channel map")
}

func TestPresenceReportJSONRoundTrip(t *testing.T) {
	p := newPresenceStats()
	p.Observe(presenceEv("dev:loadgen.room.0", "join", "s1"), "own")
	p.Observe(presenceEv("dev:loadgen.room.0", "join", "own"), "own")
	rep := p.snapshot(true)
	data, err := json.Marshal(rep)
	require.NoError(t, err)
	var got presenceReport
	require.NoError(t, json.Unmarshal(data, &got))
	assert.Equal(t, rep, got)
}
