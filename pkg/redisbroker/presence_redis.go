package redisbroker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/deeplooplabs/messageloop/internal/config"

	"github.com/deeplooplabs/messageloop/internal/log"
	"github.com/deeplooplabs/messageloop/internal/occupancy"
)

// redisPresenceStore implements occupancy.PresenceStore using one TTL-less
// key per (channel, client) membership plus a Redis set index per channel
// (S1M-12, design §3.2:226-232): membership liveness derives from the owner
// incarnation's node lease — reads filter members whose owner died and
// read-repair them away (remove + synthetic leave).
type redisPresenceStore struct {
	client redis.UniversalClient
	opts   *Options
	// synLeaveHook is invoked for every member removed by a read repair
	// (owner confirmed dead, S1M-12; formerly the TTL-evaporation ghost path,
	// B2 §5.3). Set via SetSyntheticLeaveHook before the store is used
	// concurrently; the pruned client ID is the membership key (session ID in
	// v1.0).
	synLeaveHook func(ctx context.Context, ch, clientID string)
	// liveness is the read-repair gate (occupancy.OwnerLiveness): the
	// membership view plus the conclusive node-lease GET. Nil (standalone or
	// not yet wired) disables owner filtering — records without owner fields
	// never filter anyway. Set via SetOwnerLiveness before concurrent use.
	liveness occupancy.OwnerLiveness
}

// NewPresenceStore returns a Redis-backed PresenceStore.
func NewPresenceStore(cfg config.RedisConfig) occupancy.PresenceStore {
	opts := NewOptions(cfg)
	return &redisPresenceStore{
		client: newRedisClient(opts),
		opts:   opts,
	}
}

func (s *redisPresenceStore) indexKey(ch string) string {
	return fmt.Sprintf("%sidx:%s", s.opts.PresencePrefix, ch)
}

func (s *redisPresenceStore) memberKey(ch, clientID string) string {
	return fmt.Sprintf("%smember:%s:%s", s.opts.PresencePrefix, ch, clientID)
}

// occupancyGenKey is the cluster-wide per-channel occupancy generation
// counter (B2 §4: Redis = INCR, no random UUIDs).
func (s *redisPresenceStore) occupancyGenKey(ch string) string {
	return fmt.Sprintf("%socc:gen:%s", s.opts.PresencePrefix, ch)
}

// SetSyntheticLeaveHook registers the callback invoked for every member a
// read repair removes (owner incarnation confirmed dead, S1M-12; formerly
// the TTL-evaporation ghost path, B2 §5.3). The memory store has no owner
// model and never reports.
func (s *redisPresenceStore) SetSyntheticLeaveHook(hook func(ctx context.Context, ch, clientID string)) {
	s.synLeaveHook = hook
}

// SetOwnerLiveness registers the read-repair gate (occupancy.OwnerLiveness):
// the membership view plus the conclusive node-lease point read that together
// authorize pruning a dead owner's members. Nil disables owner filtering.
// Must be called before the store is used concurrently.
func (s *redisPresenceStore) SetOwnerLiveness(liveness occupancy.OwnerLiveness) {
	s.liveness = liveness
}

// NextOccupancyGen returns a cluster-wide strictly-increasing generation per
// channel via INCR (B2 §4). The counter is not bounded and not expired: an
// old comparison can never alias a fresh generation.
func (s *redisPresenceStore) NextOccupancyGen(ctx context.Context, ch string) (uint64, error) {
	gen, err := s.client.Incr(ctx, s.occupancyGenKey(ch)).Result()
	if err != nil {
		return 0, err
	}
	if gen <= 0 {
		return 0, fmt.Errorf("occupancy gen for %q overflowed", ch)
	}
	return uint64(gen), nil
}

// presenceRemoveScript atomically removes a member and prunes an index left
// empty. The DEL-member / SREM / SCARD / DEL-index decision must be one
// atomic script: the previous read-then-delete sequence (SCard followed by
// DEL) had a window where a concurrent Add could land between SREM and DEL,
// producing a member that is "online but invisible" in the index.
var presenceRemoveScript = redis.NewScript(`
local index = KEYS[1]
local member = KEYS[2]
local client_id = ARGV[1]
redis.call('DEL', member)
redis.call('SREM', index, client_id)
if redis.call('SCARD', index) == 0 then
  redis.call('DEL', index)
  return 1
end
return 0
`)

// Add records the client's presence. The member key and the channel index
// are both TTL-less (S1M-12, design §3.2:226-232): membership is derived
// from the owner incarnation's node liveness and removed explicitly by
// presenceRemoveScript (unsubscribe / disconnect / death-cleanup phase 2 /
// read repair) — the index cannot outlive its members because every removal
// prunes it, so there is no TTL to write and nothing to renew. The JSON
// record carries the owner incarnation (NodeID/IncarnationID, omitempty) so
// reads can filter a dead owner's members.
func (s *redisPresenceStore) Add(ctx context.Context, ch string, info *occupancy.PresenceInfo) error {
	// PRR-09: a rewrite of an existing record carries the stored data forward
	// when the incoming record carries none (the subscribe-refresh / restore
	// shape must not drop the member's data). The map is only read for the
	// marshal below, so sharing it here is safe; the memory store deep-copies
	// because it retains records in place.
	rec := *info
	if info.Data == nil {
		if raw, err := s.client.Get(ctx, s.memberKey(ch, info.ClientID)).Result(); err == nil {
			var existing occupancy.PresenceInfo
			if json.Unmarshal([]byte(raw), &existing) == nil {
				rec.Data = existing.Data
			}
		}
	}
	data, err := json.Marshal(&rec)
	if err != nil {
		return err
	}
	pipe := s.client.Pipeline()
	pipe.Set(ctx, s.memberKey(ch, info.ClientID), data, 0)
	pipe.SAdd(ctx, s.indexKey(ch), info.ClientID)
	_, err = pipe.Exec(ctx)
	return err
}

// Remove deletes a client's membership entry and channel index reference
// atomically (see presenceRemoveScript). An index left empty is removed
// entirely.
func (s *redisPresenceStore) Remove(ctx context.Context, ch, clientID string) error {
	return presenceRemoveScript.Run(
		ctx,
		s.client,
		[]string{s.indexKey(ch), s.memberKey(ch, clientID)},
		clientID,
	).Err()
}

// Get returns all currently present clients in ch. Members whose owner
// incarnation is dead per the liveness gate are read-repaired away: the
// cached membership view flags them, a conclusive node-lease GET confirms
// the death (a live owner vetoes the view and the member stays — the
// "review vetoes the view" invariant), and only a doubly-dead verdict
// removes the member (presenceRemoveScript) and synthesizes the leave via
// the hook. Records without owner fields (standalone writes, legacy keys)
// are never filtered.
func (s *redisPresenceStore) Get(ctx context.Context, ch string) (map[string]*occupancy.PresenceInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	clientIDs, err := s.client.SMembers(ctx, s.indexKey(ch)).Result()
	if err != nil {
		return nil, err
	}
	result := make(map[string]*occupancy.PresenceInfo, len(clientIDs))
	if len(clientIDs) == 0 {
		return result, nil
	}

	pipe := s.client.Pipeline()
	cmds := make(map[string]*redis.StringCmd, len(clientIDs))
	for _, clientID := range clientIDs {
		cmds[clientID] = pipe.Get(ctx, s.memberKey(ch, clientID))
	}
	_, err = pipe.Exec(ctx)
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}

	// racedClientIDs: members the SMembers snapshot still listed but whose
	// key is already gone. With TTL-less members (S1M-12) this can only be a
	// Remove that committed between the snapshot and the GETs —
	// presenceRemoveScript already SREM'd the index, so this SREM is an
	// idempotent backstop only. No synthetic leave fires: the Remove emitted
	// its own, and the TTL-evaporation ghost path (B2 §5.3) is retired with
	// the member TTL. An undecodable blob (shape drift) is skipped for the
	// same reason: removal is owner-death's exclusive decision, and an
	// unknown owner must never synthesize a leave for a possibly-live
	// session.
	racedClientIDs := make([]string, 0)
	repairClientIDs := make([]string, 0)
	for clientID, cmd := range cmds {
		data, cmdErr := cmd.Result()
		if errors.Is(cmdErr, redis.Nil) {
			racedClientIDs = append(racedClientIDs, clientID)
			continue
		}
		if cmdErr != nil {
			return nil, cmdErr
		}
		var info occupancy.PresenceInfo
		if err := json.Unmarshal([]byte(data), &info); err != nil {
			continue
		}
		if !s.ownerAlive(ctx, &info) {
			repairClientIDs = append(repairClientIDs, clientID)
			continue
		}
		result[clientID] = &info
	}

	if len(racedClientIDs) > 0 {
		_ = s.client.SRem(ctx, s.indexKey(ch), racedClientIDs).Err()
	}

	// Read repair (S1M-12): the owner is doubly dead (view + conclusive GET),
	// so each member goes through the same presenceRemoveScript every
	// explicit removal uses, and the covered subscribers learn the session
	// vanished via the synthetic leave — the fan-out path is unchanged, only
	// the trigger moved from TTL evaporation to owner death.
	for _, clientID := range repairClientIDs {
		if err := s.Remove(ctx, ch, clientID); err != nil {
			log.WarnContext(ctx, "presence read repair failed; keeping the member for the next read",
				"error", err, "channel", ch, "client", clientID)
			continue
		}
		if s.synLeaveHook != nil {
			s.synLeaveHook(ctx, ch, clientID)
		}
	}

	return result, nil
}

// UpdateData replaces one present member's data whole (PRR-09): the JSON
// record is read, its data field replaced, and the record written back —
// the same serialization shape as Add, so old records without a data field
// decode with empty data and any record shape Add writes, UpdateData
// preserves. The read-modify-write is deliberately not scripted: presence
// writes are best-effort (a concurrent join rewrite racing one update can
// drop that update), and the gen- and snapshot-based self-healing covers a
// lost update the same way it covers a lost event. A member key that is
// already gone returns occupancy.ErrNotPresent.
func (s *redisPresenceStore) UpdateData(ctx context.Context, ch, clientID string, data map[string]string) error {
	key := s.memberKey(ch, clientID)
	raw, err := s.client.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return occupancy.ErrNotPresent
	}
	if err != nil {
		return err
	}
	var info occupancy.PresenceInfo
	if err := json.Unmarshal([]byte(raw), &info); err != nil {
		return fmt.Errorf("decode presence record for update: %w", err)
	}
	info.Data = data
	encoded, err := json.Marshal(&info)
	if err != nil {
		return err
	}
	return s.client.Set(ctx, key, encoded, 0).Err()
}

// ownerAlive applies the two-stage read-repair gate (occupancy.OwnerLiveness).
// No gate (standalone / not wired) or a record without owner fields: no
// filtering. View alive: keep. View dead: confirm with the conclusive
// point read — alive vetoes the view, dead authorizes the repair, and a
// backend error keeps the member (a wrong prune costs more than a delayed
// one).
func (s *redisPresenceStore) ownerAlive(ctx context.Context, info *occupancy.PresenceInfo) bool {
	if s.liveness == nil || info.NodeID == "" || info.IncarnationID == "" {
		return true
	}
	if s.liveness.OwnerAlive(info.NodeID, info.IncarnationID) {
		return true
	}
	return s.liveness.ConfirmOwnerAlive(ctx, info.NodeID, info.IncarnationID)
}

var _ occupancy.PresenceStore = (*redisPresenceStore)(nil)
