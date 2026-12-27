package occupancy

import (
	"encoding/json"
	"time"
)

// Presence action constants shared by the occupancy live path.
const (
	PresenceActionJoin  = "join"
	PresenceActionLeave = "leave"
)

// PresenceEvent is the beta-period JSON envelope of the removed companion
// presence channel (PRR-05 deleted the channel; the shape is kept as a
// self-contained record of that wire format). Occupancy on the exact
// business channel uses clientpb.PresenceEvent and never carries an
// "ml_type" marker (B2): the live bus distinguishes occupancy by message
// type, not by publication metadata.
type PresenceEvent struct {
	Type      string `json:"__type"`
	Action    string `json:"action"`
	Channel   string `json:"channel"`
	ClientID  string `json:"client_id"`
	UserID    string `json:"user_id"`
	Timestamp int64  `json:"timestamp"`
}

// NewPresenceEvent builds a presence envelope.
// Exported in PR-KA-D11 (was newPresenceEvent) so the root package can keep
// calling it through its transition wrapper in aliases.go.
func NewPresenceEvent(action, channel, clientID, userID string) *PresenceEvent {
	return &PresenceEvent{
		Type:      "presence",
		Action:    action,
		Channel:   channel,
		ClientID:  clientID,
		UserID:    userID,
		Timestamp: time.Now().UnixMilli(),
	}
}

// MarshalPresenceEvent encodes the presence envelope as JSON.
// Exported in PR-KA-D11 (was marshalPresenceEvent) so the root package can
// keep calling it through its transition wrapper in aliases.go.
func MarshalPresenceEvent(e *PresenceEvent) ([]byte, error) {
	return json.Marshal(e)
}
