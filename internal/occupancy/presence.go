package occupancy

import (
	"context"
	"errors"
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
// Data is the member's self-reported custom state (PRR-09): it is stored
// whole (never merged), omitted for records that never set it, and copied
// in and out so callers can never share the map with the store.
type PresenceInfo struct {
	ClientID        string            `json:"client_id"`
	UserID          string            `json:"user_id"`
	ConnectedAt     int64             `json:"connected_at"`
	SessionID       string            `json:"session_id,omitempty"`
	ConnectClientID string            `json:"connect_client_id,omitempty"`
	NodeID          string            `json:"node_id,omitempty"`
	IncarnationID   string            `json:"incarnation_id,omitempty"`
	Data            map[string]string `json:"data,omitempty"`
}

// cloneData deep-copies a member data map (PRR-09); nil stays nil.
func cloneData(data map[string]string) map[string]string {
	if data == nil {
		return nil
	}
	cp := make(map[string]string, len(data))
	for k, v := range data {
		cp[k] = v
	}
	return cp
}

// clonePresenceInfo deep-copies a record including the data map (PRR-09:
// records are copied in and out, so a caller-side mutation can never reach
// the stored record or another reader's copy).
func clonePresenceInfo(info *PresenceInfo) *PresenceInfo {
	if info == nil {
		return nil
	}
	cp := *info
	cp.Data = cloneData(info.Data)
	return &cp
}

// PresenceStore tracks which clients are currently present in which channels.
// It is separate from Broker so that presence and message routing can be
// implemented and replaced independently.
type PresenceStore interface {
	// Add records that client is present in ch. The record is TTL-less
	// (S1M-12): presence liveness derives from the owner incarnation's node
	// lease, not from a key expiry, so re-Add (subscribe, recover, heartbeat
	// style refresh) is a plain rewrite — there is no TTL to renew.
	// A rewrite that finds an existing record carries its Data forward when
	// the incoming record carries none (PRR-09): re-Add comes from the
	// subscribe refresh and the cluster restore paths, and a resume must not
	// silently drop the member's data. Only an explicit UpdateData replaces
	// it. Called on subscribe and on cluster subscription restore.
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

	// UpdateData replaces the member data of one present client with a fresh
	// copy (PRR-09): the whole map is replaced, never merged. Returns
	// ErrNotPresent when the client is not present in ch.
	UpdateData(ctx context.Context, ch, clientID string, data map[string]string) error
}

// ErrNotPresent is returned by UpdateData when the target member has no
// presence record in the channel.
var ErrNotPresent = errors.New("presence member not found")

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
	// Copy-in, deep: the store never shares a caller's data map. A rewrite of
	// an existing record carries the stored data forward when the incoming
	// record carries none (PRR-09: subscribe refresh / cluster restore must
	// not drop the member's data; a fresh join after Remove finds no record).
	cp := clonePresenceInfo(info)
	if info.Data == nil {
		if existing, ok := s.data[ch][info.ClientID]; ok {
			cp.Data = cloneData(existing.Data)
		}
	}
	s.data[ch][info.ClientID] = cp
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
		result[id] = clonePresenceInfo(info)
	}
	return result, nil
}

// UpdateData replaces one present member's data whole (PRR-09). The map is
// stored deep-copied, so later caller-side mutations never reach the record.
func (s *memoryPresenceStore) UpdateData(_ context.Context, ch, clientID string, data map[string]string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	clients, ok := s.data[ch]
	if !ok {
		return ErrNotPresent
	}
	info, ok := clients[clientID]
	if !ok {
		return ErrNotPresent
	}
	if data == nil {
		info.Data = nil
		return nil
	}
	info.Data = make(map[string]string, len(data))
	for k, v := range data {
		info.Data[k] = v
	}
	return nil
}

var _ PresenceStore = (*memoryPresenceStore)(nil)
var _ OccupancyGenSource = (*memoryPresenceStore)(nil)

// NextOccupancyGen returns the next strictly-increasing per-channel
// generation for this process (B2 §4: memory = in-process uint64 per
// channel; Join/Leave/Update/synthetic leave each take a new value).
func (s *memoryPresenceStore) NextOccupancyGen(_ context.Context, ch string) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gens == nil {
		s.gens = make(map[string]uint64)
	}
	s.gens[ch]++
	return s.gens[ch], nil
}
