package redisbroker

import (
	"encoding/json"
	"errors"
	"fmt"

	"google.golang.org/protobuf/encoding/protojson"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"

	"github.com/deeplooplabs/messageloop/internal/occupancy"
	"github.com/deeplooplabs/messageloop/internal/stream"
)

const (
	messageTypePublication = "pub"
	// messageTypeOccupancy is the live-only message type for occupancy
	// events (B2): it never lands in a Stream, so catch-up never replays it.
	messageTypeOccupancy = "occupancy"
)

// redisClientInfo mirrors the server-stamped publisher identity (PRR-10,
// stream.ClientInfo) inside the redisMessage JSON envelope. Entries written
// before PRR-10 lack the "ci" field and decode to nil — the protobuf-default
// "absent means empty" semantics, no dual read and no migration.
type redisClientInfo struct {
	UserID    string `json:"uid,omitempty"`
	ClientID  string `json:"cid,omitempty"`
	SessionID string `json:"sid,omitempty"`
}

// redisMessage is the envelope format for publication messages stored in Redis.
// Kind mirrors stream.PayloadKind; older entries without a kind field
// are inferred from IsText during deserialization (rolling-upgrade safe).
// Seq mirrors Offset: both are backfilled after the stream append and only
// travel in the live pub/sub payload — the stream's data JSON carries
// neither (the dense seq lives in the entry's "s" field instead).
//
// Sid is the raw Redis Stream ID ("ts-seq") carried by live payloads built
// inside the atomic publish script (P0-2). The packed offset (ts<<20|seq)
// needs 61 bits and Lua numbers cannot hold it exactly, so the script
// appends the raw ID and the consumer derives the offset via
// parseStreamOffset. Envelopes produced before the script carried a numeric
// "off" instead; both shapes parse.
type redisMessage struct {
	Type        string             `json:"t"`
	Channel     string             `json:"ch"`
	Payload     []byte             `json:"p"`
	IsText      bool               `json:"isText,omitempty"`
	Kind        stream.PayloadKind `json:"kind,omitempty"`
	ContentType string             `json:"ct,omitempty"`
	Id          string             `json:"id,omitempty"`
	Metadata    map[string]string  `json:"md,omitempty"`
	Time        int64              `json:"ts,omitempty"`
	Offset      uint64             `json:"off,omitempty"`
	Sid         string             `json:"sid,omitempty"`
	Seq         uint64             `json:"seq,omitempty"`
	Epoch       string             `json:"epoch,omitempty"`
	ClientInfo  *redisClientInfo   `json:"ci,omitempty"`
	// ExcludeSelf is the PRR-13 fan-out instruction (P2-13): the delivering
	// hub skips the publishing session's own subscriber entry. It rides the
	// stream entry and the live envelope because the entry JSON is the live
	// payload's source (the publish script appends seq/sid to it). Recovery
	// replay does not consult it — replay is checkpoint-driven, and the
	// publisher's checkpoint advances past excluded offsets at fan-out time.
	ExcludeSelf bool `json:"es,omitempty"`
}

// clientInfoFromPublication maps the stream-level publisher identity into
// the redisMessage JSON face. Nil stays nil.
func clientInfoFromPublication(ci *stream.ClientInfo) *redisClientInfo {
	if ci == nil {
		return nil
	}
	return &redisClientInfo{
		UserID:    ci.UserID,
		ClientID:  ci.ClientID,
		SessionID: ci.SessionID,
	}
}

// publication maps the redisMessage JSON face back into the stream-level
// publisher identity. Nil stays nil.
func (m *redisMessage) clientInfoToPublication() *stream.ClientInfo {
	if m.ClientInfo == nil {
		return nil
	}
	return &stream.ClientInfo{
		UserID:    m.ClientInfo.UserID,
		ClientID:  m.ClientInfo.ClientID,
		SessionID: m.ClientInfo.SessionID,
	}
}

func serializeMessage(msg *redisMessage) ([]byte, error) {
	return json.Marshal(msg)
}

func deserializeMessage(data []byte) (*redisMessage, error) {
	var msg redisMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, err
	}
	if msg.Type == messageTypePublication && msg.Kind == 0 {
		// Backward compatibility: entries written before the kind field
		// existed encode text vs binary via isText only. Binary is the zero
		// value, so re-assigning it is a no-op; only the text fallback is
		// observable.
		if msg.IsText {
			msg.Kind = stream.PayloadKindText
		} else {
			msg.Kind = stream.PayloadKindBinary
		}
	}
	if msg.Type == messageTypePublication && msg.Offset == 0 && msg.Sid != "" {
		// Atomic-script live payload (P0-2): the offset travels as the raw
		// stream ID because Lua numbers cannot hold the packed 61-bit value.
		msg.Offset = parseStreamOffset(msg.Sid)
	}
	return &msg, nil
}

// redisOccupancy is the live-bus envelope for occupancy events (B2). It is
// deliberately separate from redisMessage: occupancy has no stream offset,
// payload or history kind, and must never be deliverOnce'd.
type redisOccupancy struct {
	Type    string          `json:"t"`
	Channel string          `json:"ch"`
	Gen     uint64          `json:"gen"`
	Event   json.RawMessage `json:"evt"` // protojson(clientpb.PresenceEvent)
}

func serializeOccupancy(evt occupancy.OccupancyEvent) ([]byte, error) {
	if evt.Event == nil {
		return nil, errors.New("occupancy event has nil presence event")
	}
	raw, err := protojson.Marshal(evt.Event)
	if err != nil {
		return nil, fmt.Errorf("marshal occupancy presence event: %w", err)
	}
	return json.Marshal(&redisOccupancy{
		Type:    messageTypeOccupancy,
		Channel: evt.Event.GetChannel(),
		Gen:     evt.Gen,
		Event:   raw,
	})
}

func deserializeOccupancy(data []byte) (*occupancy.OccupancyEvent, error) {
	var m redisOccupancy
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	if m.Type != messageTypeOccupancy || m.Gen == 0 || len(m.Event) == 0 {
		return nil, errors.New("malformed occupancy envelope")
	}
	evt := &clientpb.PresenceEvent{}
	if err := protojson.Unmarshal(m.Event, evt); err != nil {
		return nil, fmt.Errorf("decode occupancy presence event: %w", err)
	}
	if m.Channel != "" && evt.Channel == "" {
		evt.Channel = m.Channel
	}
	return &occupancy.OccupancyEvent{Event: evt, Gen: m.Gen}, nil
}
