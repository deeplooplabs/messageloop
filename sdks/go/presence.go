package messageloopgo

import (
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// PresenceAction is the action of one presence event (PRR-09): the wire
// enum's values. On the JSON wire the action renders as the enum name
// ("JOIN", "LEAVE", "UPDATE").
type PresenceAction = clientpb.PresenceAction

const (
	// PresenceActionJoin reports a member joining a channel.
	PresenceActionJoin = clientpb.PresenceAction_JOIN
	// PresenceActionLeave reports a member leaving a channel.
	PresenceActionLeave = clientpb.PresenceAction_LEAVE
	// PresenceActionUpdate reports a member whose data changed while staying
	// present (PRR-09).
	PresenceActionUpdate = clientpb.PresenceAction_UPDATE
)

// PresenceInfo describes a single presence entry on a channel.
type PresenceInfo struct {
	// SessionID is the session ID of the present client.
	SessionID string
	// UserID is the authenticated user ID, empty when the server did not
	// resolve one.
	UserID string
	// ClientID is the Connect client_id (device/app instance), not the
	// session ID.
	ClientID string
	// ConnectedAt is the Unix millisecond timestamp of the client's connect.
	ConnectedAt int64
	// Data is the member's self-reported custom state (PRR-09), set through
	// UpdatePresence; nil/empty means the member never set one.
	Data map[string]string
}

// PresenceEvent is a join/leave/update notification for a channel.
type PresenceEvent struct {
	// Channel is always the exact channel the event belongs to.
	Channel string
	// Action is one of the PresenceAction values. Unknown numeric values are
	// still delivered.
	Action PresenceAction
	// Info carries the presence entry of the affected client; for UPDATE it
	// carries the new data.
	Info PresenceInfo
}

// PresenceSnapshot is a point-in-time presence view of a channel.
type PresenceSnapshot struct {
	// Channel is the exact channel the snapshot belongs to.
	Channel string
	// Clients lists the present clients, capped by the server policy; when
	// the cap was hit, Truncated is true and Occupancy still counts everyone.
	Clients []PresenceInfo
	// Truncated reports whether the clients list was capped.
	Truncated bool
	// Occupancy is the full member count of the channel.
	Occupancy int32
}

// presenceInfoFromPB converts a protocol PresenceInfo to the SDK type. The
// data map is copied, so the SDK type never aliases the wire message.
func presenceInfoFromPB(info *sharedpb.PresenceInfo) PresenceInfo {
	if info == nil {
		return PresenceInfo{}
	}
	var data map[string]string
	if raw := info.GetData(); raw != nil {
		data = make(map[string]string, len(raw))
		for k, v := range raw {
			data[k] = v
		}
	}
	return PresenceInfo{
		SessionID:   info.GetSessionId(),
		UserID:      info.GetUserId(),
		ClientID:    info.GetClientId(),
		ConnectedAt: info.GetConnectedAt(),
		Data:        data,
	}
}

// presenceEventFromPB converts a protocol PresenceEvent to the SDK type.
func presenceEventFromPB(ev *clientpb.PresenceEvent) PresenceEvent {
	out := PresenceEvent{
		Channel: ev.GetChannel(),
		Action:  ev.GetAction(),
	}
	if ev.GetInfo() != nil {
		out.Info = presenceInfoFromPB(ev.GetInfo())
	}
	return out
}

// presenceSnapshotFromPB converts a protocol PresenceSnapshot to the SDK type.
func presenceSnapshotFromPB(snap *clientpb.PresenceSnapshot) PresenceSnapshot {
	out := PresenceSnapshot{
		Channel:   snap.GetChannel(),
		Truncated: snap.GetTruncated(),
		Occupancy: snap.GetOccupancy(),
		Clients:   make([]PresenceInfo, 0, len(snap.GetClients())),
	}
	for _, c := range snap.GetClients() {
		out.Clients = append(out.Clients, presenceInfoFromPB(c))
	}
	return out
}
