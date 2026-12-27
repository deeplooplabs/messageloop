package main

import (
	"sync"

	messageloopgo "github.com/deeplooplabs/messageloop/sdks/go"
)

// The presence observation surface (design §7 join-storm assertions). The
// SDK's OnPresence delivers one event at a time — presence_batch frames are
// unpacked by the SDK into per-event callbacks in batch order (S1M-22 keeps
// in-frame gen order, so callback order inherits it) — which makes three of
// the four client-side assertions pure counters here:
//
//   - 本人不收自己的 join/leave: every event whose Info.SessionID equals the
//     receiving connection's own SessionID() is a server defect and counted
//     separately (the design promises the actor is excluded from its own
//     join/leave fan-out).
//   - 批内 gen 序: the wire PresenceEvent carries OccupancyGen, but the SDK's
//     public PresenceEvent type does not expose it (sdks/go is read-only for
//     this PR), so gen monotonicity is NOT assertable from loadgen. The
//     client-side substitute is the per-channel join/leave counter symmetry
//     below (a lost or duplicated event inside a batch breaks the balance of
//     a room whose members all joined and left within the run); the
//     in-frame gen order itself stays pinned by the S1M-22 unit tests and is
//     registered as a deviation in the campaign report.
//   - 涌入后 presence 集合无孤儿: joins - leaves per channel must return to
//     zero once every member joined and left inside the observation window
//     (a positive delta means the server lost leave events — orphaned
//     presence entries).
//
// Memory face (long-run leak review): per-channel map entries are bounded by
// the room count R = ceil(conns/room_size); there is no per-session state.
type presenceChannelStats struct {
	joins  uint64
	leaves uint64
}

// presenceStats accumulates the presence observation counters.
type presenceStats struct {
	mu sync.Mutex
	// perChannel holds one entry per channel that delivered at least one
	// presence event during the run.
	perChannel map[string]*presenceChannelStats
	joins      uint64
	leaves     uint64
	// selfJoin / selfLeave count events whose session id equals the
	// receiving connection's own session id — receiving one means the
	// server fanned the actor's own event back to it.
	selfJoin   uint64
	selfLeave  uint64
	unknown    uint64 // action is neither JOIN nor LEAVE (UPDATE counts here)
	maxJoinsCh string
	maxJoins   uint64
}

func newPresenceStats() *presenceStats {
	return &presenceStats{perChannel: make(map[string]*presenceChannelStats)}
}

// Observe folds one delivered presence event into the counters. ownSession is
// the receiving connection's current session id (read at delivery time — the
// SDK re-connects keep the same slot, and a churn kick between Connect and
// the event only changes the id for events delivered after the re-Connect).
func (p *presenceStats) Observe(ev messageloopgo.PresenceEvent, ownSession string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ch, ok := p.perChannel[ev.Channel]
	if !ok {
		ch = &presenceChannelStats{}
		p.perChannel[ev.Channel] = ch
	}
	switch ev.Action {
	case messageloopgo.PresenceActionJoin:
		p.joins++
		ch.joins++
		if ch.joins > p.maxJoins {
			p.maxJoins = ch.joins
			p.maxJoinsCh = ev.Channel
		}
	case messageloopgo.PresenceActionLeave:
		p.leaves++
		ch.leaves++
	default:
		p.unknown++
	}
	if ownSession != "" && ev.Info.SessionID == ownSession {
		switch ev.Action {
		case messageloopgo.PresenceActionJoin:
			p.selfJoin++
		case messageloopgo.PresenceActionLeave:
			p.selfLeave++
		}
	}
}

// presenceReport is the JSON/text face of the presence observation.
type presenceReport struct {
	Joins          uint64 `json:"joins"`
	Leaves         uint64 `json:"leaves"`
	SelfJoin       uint64 `json:"self_join_events"`
	SelfLeave      uint64 `json:"self_leave_events"`
	UnknownAction  uint64 `json:"unknown_action_events"`
	Channels       uint64 `json:"channels_observed"`
	MaxChannelJoin uint64 `json:"max_channel_joins"`
	MaxJoinChannel string `json:"max_join_channel"`
	// JoinLeaveDelta maps every observed channel to joins-leaves (only
	// channels with a non-zero delta are listed; an empty map on a fleet
	// that fully joined and left means no orphaned presence).
	JoinLeaveDelta map[string]int64 `json:"join_leave_delta"`
}

// snapshot renders the aggregate. withDelta embeds the per-channel
// joins-leaves map (small: one entry per room).
func (p *presenceStats) snapshot(withDelta bool) presenceReport {
	p.mu.Lock()
	defer p.mu.Unlock()
	rep := presenceReport{
		Joins:          p.joins,
		Leaves:         p.leaves,
		SelfJoin:       p.selfJoin,
		SelfLeave:      p.selfLeave,
		UnknownAction:  p.unknown,
		Channels:       uint64(len(p.perChannel)),
		MaxChannelJoin: p.maxJoins,
		MaxJoinChannel: p.maxJoinsCh,
	}
	if withDelta {
		rep.JoinLeaveDelta = make(map[string]int64, len(p.perChannel))
		for ch, s := range p.perChannel {
			delta := int64(s.joins) - int64(s.leaves)
			if delta != 0 {
				rep.JoinLeaveDelta[ch] = delta
			}
		}
	}
	return rep
}
