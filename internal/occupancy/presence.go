package occupancy

import (
	"context"
	"sync"
)

// PresenceInfo holds the state of a client's presence in a channel.
//
// ClientID is the session ID in v1.0: SetPresenceForSession stores
// c.SessionID() under ClientID, and PresenceStore method signatures keep
// using it as the record key. SessionID is the formal name of the same
// value; ConnectClientID is the client-supplied Connect.client_id.
// NodeID/IncarnationID identify the owning node incarnation (S1M-12,
// design §3.2:140) so presence reads can filter members whose owner died.
// Every new field is JSON-omittable so legacy Redis keys without them still
// decode; a record without owner fields is never owner-filtered.
type PresenceInfo struct {
	ClientID        string `json:"client_id"`
	UserID          string `json:"user_id"`
	ConnectedAt     int64  `json:"connected_at"`
	SessionID       string `json:"session_id,omitempty"`
	ConnectClientID string `json:"connect_client_id,omitempty"`
	NodeID          string `json:"node_id,omitempty"`
	IncarnationID   string `json:"incarnation_id,omitempty"`
}

// PresenceStore tracks which clients are currently present in which channels.
// It is separate from Broker so that presence and message routing can be
// implemented and replaced independently.
type PresenceStore interface {
	// Add records that client is present in ch. The record is TTL-less
	// (S1M-12): presence liveness derives from the owner incarnation's node
	// lease, not from a key expiry, so re-Add (subscribe, recover, heartbeat
	// style refresh) is a plain rewrite — there is no TTL to renew.
	// Called on subscribe and on cluster subscription restore.
	Add(ctx context.Context, ch string, info *PresenceInfo) error

	// Remove records that client has left ch.
	// Called on unsubscribe, on disconnect, and by the death-cleanup's phase 2
	// sweep — the single explicit removal path.
	Remove(ctx context.Context, ch, clientID string) error

	// Get returns all clients currently present in ch. Implementations that
	// carry owner fields filter members whose owner incarnation is dead:
	// view-said-dead is confirmed by a conclusive point read before the
	// member is read-repaired away (removed + synthetic leave) — an owner
	// the confirmation finds alive is always returned (S1M-12).
	// Returns an empty map (not an error) when no presence data exists.
	Get(ctx context.Context, ch string) (map[string]*PresenceInfo, error)
}

// OwnerLiveness is the read-repair gate of the TTL-less presence model
// (S1M-12, design §3.2:226-232). Presence records carry their owner
// incarnation; reads consult the gate to decide whether a member's owner is
// gone. The gate is two-stage: the cached membership view answers cheaply
// and may lag, so a view miss must be confirmed conclusively before any
// member is pruned. The invariant: a member is only read-repaired after
// "view says dead AND confirmation says dead" — a live owner is never
// pruned. Records without owner fields never reach the gate.
type OwnerLiveness interface {
	// OwnerAlive reports the cached view: whether the node-lease SCAN's
	// alive set contains the incarnation. May lag reality by up to one
	// membership beat.
	OwnerAlive(nodeID, incarnationID string) bool
	// ConfirmOwnerAlive performs the conclusive point read (GET the node
	// lease). true = alive (the view was stale; the member must stay),
	// false = the incarnation is authoritatively gone (read repair
	// authorized). Backend errors keep the member alive: a wrong prune
	// costs more than a delayed one.
	ConfirmOwnerAlive(ctx context.Context, nodeID, incarnationID string) bool
}

// OwnerLivenessSetter is implemented by PresenceStore implementations that
// owner-filter their reads (Redis). The node wires the gate during Run,
// before the store serves concurrent reads.
type OwnerLivenessSetter interface {
	// SetOwnerLiveness registers the gate; nil disables owner filtering
	// (standalone: owner fields are empty anyway).
	SetOwnerLiveness(liveness OwnerLiveness)
}

// memoryPresenceStore is the in-process PresenceStore implementation.
type memoryPresenceStore struct {
	mu   sync.RWMutex
	data map[string]map[string]*PresenceInfo // ch -> clientID -> info
	gens map[string]uint64                   // ch -> occupancy gen counter (B2 §4)
}

// NewMemoryPresenceStore returns an in-process PresenceStore.
func NewMemoryPresenceStore() PresenceStore {
	return &memoryPresenceStore{
		data: make(map[string]map[string]*PresenceInfo),
		gens: make(map[string]uint64),
	}
}

func (s *memoryPresenceStore) Add(_ context.Context, ch string, info *PresenceInfo) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.data[ch]; !ok {
		s.data[ch] = make(map[string]*PresenceInfo)
	}
	cp := *info
	s.data[ch][info.ClientID] = &cp
	return nil
}

func (s *memoryPresenceStore) Remove(_ context.Context, ch, clientID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if clients, ok := s.data[ch]; ok {
		delete(clients, clientID)
		if len(clients) == 0 {
			delete(s.data, ch)
		}
	}
	return nil
}

func (s *memoryPresenceStore) Get(_ context.Context, ch string) (map[string]*PresenceInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	clients, ok := s.data[ch]
	if !ok {
		return map[string]*PresenceInfo{}, nil
	}
	result := make(map[string]*PresenceInfo, len(clients))
	for id, info := range clients {
		cp := *info
		result[id] = &cp
	}
	return result, nil
}

var _ PresenceStore = (*memoryPresenceStore)(nil)
var _ OccupancyGenSource = (*memoryPresenceStore)(nil)

// NextOccupancyGen returns the next strictly-increasing per-channel
// generation for this process (B2 §4: memory = in-process uint64 per
// channel; Join/Leave/synthetic leave each take a new value).
func (s *memoryPresenceStore) NextOccupancyGen(_ context.Context, ch string) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gens == nil {
		s.gens = make(map[string]uint64)
	}
	s.gens[ch]++
	return s.gens[ch], nil
}
