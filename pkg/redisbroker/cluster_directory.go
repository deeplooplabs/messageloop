package redisbroker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lynxland/x/log"
	"github.com/redis/go-redis/v9"

	"github.com/deeplooplabs/messageloop/internal/cluster"
	"github.com/deeplooplabs/messageloop/internal/config"
)

type redisSessionDirectory struct {
	client redis.UniversalClient
	opts   *Options
	// errors is the stable-window error tracker (S1M-11); it records the wall
	// time of every network/timeout-class error the client observes. It is
	// only nil on struct-literal constructions in tests, where
	// LastRedisErrorAt reports "no error observed".
	errors *redisErrorTracker
	// executorToken is the fallback cleanup-executor identity (SessionStateCleaner
	// lock holder) for callers that pass no context identity.
	executorMu    sync.Mutex
	executorToken string
}

// NewSessionDirectory returns a Redis-backed SessionDirectory. The client is
// instrumented with the stable-window error hook (RedisErrorObserver,
// S1M-11): every directory operation's failure age feeds the OnLeave cleanup
// gate.
func NewSessionDirectory(cfg config.RedisConfig) cluster.SessionDirectory {
	opts := NewOptions(cfg)
	tracker := &redisErrorTracker{}
	client := newRedisClient(opts)
	client.AddHook(redisErrorHook{tracker: tracker})
	return &redisSessionDirectory{
		client: client,
		opts:   opts,
		errors: tracker,
	}
}

// redisErrorTracker records the most recent backend error time (S1M-11
// stable window, design §3.3:281). redis.Nil is a missing-key reply, not a
// failure signal, and never records.
type redisErrorTracker struct {
	mu    sync.Mutex
	last  time.Time
	known bool
}

// benignRedisError reports backend replies that are not failure signals:
// redis.Nil (a missing key) and capability-negotiation rejections (e.g.
// go-redis's CLIENT MAINT_NOTIFICATIONS probe against servers without the
// subcommand — the client falls back, nothing failed). Everything else —
// network, timeout, readonly-during-failover — feeds the stable window.
func benignRedisError(err error) bool {
	if err == nil || errors.Is(err, redis.Nil) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "unknown command") ||
		strings.Contains(msg, "unknown subcommand")
}

func (t *redisErrorTracker) record(err error) {
	if benignRedisError(err) {
		return
	}
	t.mu.Lock()
	t.last = time.Now()
	t.known = true
	t.mu.Unlock()
}

// LastRedisErrorAt implements RedisErrorObserver (S1M-11 stable window).
func (d *redisSessionDirectory) LastRedisErrorAt() (time.Time, bool) {
	if d.errors == nil {
		return time.Time{}, false
	}
	d.errors.mu.Lock()
	defer d.errors.mu.Unlock()
	return d.errors.last, d.errors.known
}

// redisErrorHook pipes every client command outcome into the tracker.
type redisErrorHook struct {
	tracker *redisErrorTracker
}

func (h redisErrorHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := next(ctx, network, addr)
		h.tracker.record(err)
		return conn, err
	}
}

func (h redisErrorHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		h.tracker.record(err)
		return err
	}
}

func (h redisErrorHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		err := next(ctx, cmds)
		h.tracker.record(err)
		return err
	}
}

func (d *redisSessionDirectory) Start(ctx context.Context) error {
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return d.client.Ping(pingCtx).Err()
}

func (d *redisSessionDirectory) Shutdown(context.Context) error {
	return d.client.Close()
}

func (d *redisSessionDirectory) nodeLeaseKey(nodeID, incarnationID string) string {
	return fmt.Sprintf("%s%s:%s", d.opts.ClusterNodePrefix, nodeID, incarnationID)
}

// nodeEpochKey is the monotone counter key for a node's process generations
// (KD-K27). It deliberately sits at ml:cluster:node_epoch:{nodeID}, NOT
// under the ml:cluster:node: prefix, so the ListNodeLeases SCAN never picks
// it up.
func (d *redisSessionDirectory) nodeEpochKey(nodeID string) string {
	return d.opts.ClusterPrefix + "node_epoch:" + nodeID
}

// NextNodeEpoch allocates the node's next process generation with a single
// INCR; the first issue for a nodeID is 1. The decimal rendering of the
// returned epoch (cluster.FormatNodeEpoch) is the IncarnationID.
func (d *redisSessionDirectory) NextNodeEpoch(ctx context.Context, nodeID string) (uint64, error) {
	if nodeID == "" {
		return 0, errors.New("node_epoch: node_id is required")
	}
	epoch, err := d.client.Incr(ctx, d.nodeEpochKey(nodeID)).Uint64()
	if err != nil {
		return 0, fmt.Errorf("node_epoch INCR for node %s: %w", nodeID, err)
	}
	return epoch, nil
}

// NextSessionEpoch reserves one persistent ownership epoch for sessionID.
// Normal lease transitions allocate atomically inside the CAS script; this
// explicit allocator is exposed for migration/tests and also never reuses a
// value after lease deletion or expiry.
func (d *redisSessionDirectory) NextSessionEpoch(ctx context.Context, sessionID string) (uint64, error) {
	if sessionID == "" {
		return 0, errors.New("session_epoch: session_id is required")
	}
	epoch, err := d.client.Incr(ctx, d.sessionEpochKey(sessionID)).Uint64()
	if err != nil {
		return 0, fmt.Errorf("session_epoch INCR for session %s: %w", sessionID, err)
	}
	return epoch, nil
}

func (d *redisSessionDirectory) sessionLeaseKey(sessionID string) string {
	return d.opts.ClusterSessionLeasePrefix + sessionID
}

func (d *redisSessionDirectory) sessionSnapshotKey(sessionID string) string {
	return d.opts.ClusterSessionSnapshotPrefix + sessionID
}

// sessionEpochKey is the persistent monotonic ownership epoch counter for one
// session. It deliberately carries no TTL and sits outside both the lease and
// snapshot scan prefixes: deleting or expiring a lease must never make a
// previously issued fencing token reusable.
func (d *redisSessionDirectory) sessionEpochKey(sessionID string) string {
	return d.opts.ClusterPrefix + "session_epoch:" + sessionID
}

// userMemberKey is the per-session member key of the (namespace, user)
// →sessions index. It carries the same TTL as the session lease so the member
// expires together with the lease; the set index (userSessionsKey) is trimmed
// by RemoveUserSession and rebuilt by the periodic repair.
func (d *redisSessionDirectory) userMemberKey(namespace, userID, sessionID string) string {
	return fmt.Sprintf("%suser:member:%s:%s:%s", d.opts.ClusterPrefix, namespace, userID, sessionID)
}

// userSessionsKey is the set of session IDs currently indexed for a
// (namespace, user) identity.
func (d *redisSessionDirectory) userSessionsKey(namespace, userID string) string {
	return fmt.Sprintf("%suser:sessions:%s:%s", d.opts.ClusterPrefix, namespace, userID)
}

// ownerSessionsKey is the per-node-incarnation set of session IDs whose
// cluster state this incarnation owns (S1M-09, design §3.2: TTL 24h,
// refreshed by every successful claim/CAS and — from S1M-11 — by the node
// lease renewal). The "owner:" segment deliberately sits OUTSIDE the
// ClusterNodePrefix ("cluster:node:") so the node-lease SCAN
// (ListNodeLeases) never picks these keys up — the same trick as the node
// epoch counter and the command-bus inbox streams (design §3.2:142).
func (d *redisSessionDirectory) ownerSessionsKey(nodeID, incarnationID string) string {
	return fmt.Sprintf("%sowner:%s:%s:sessions", d.opts.ClusterPrefix, nodeID, incarnationID)
}

// sessionOffsetsKey is the per-session HASH of channel → max written offset
// (S1M-09). S1M-13 lands the write/read faces: the release script DELs it
// (KEYS[3]), WriteSessionOffsets HSETs non-zero entries, and
// GetSessionResumeState reads it in the fused resume pipeline. Its TTL
// tracks the snapshot TTL (defaultClusterSessionSnapshotTTL on the callers).
func (d *redisSessionDirectory) sessionOffsetsKey(sessionID string) string {
	return d.opts.ClusterPrefix + "session:offsets:" + sessionID
}

// cleanupStateKey is the three-phase death cleanup's state record of one dead
// node incarnation (S1M-11, design §3.2:202): a HASH of detected_at (unix
// milliseconds) and phase. The executor's relay resumes from the recorded
// phase after the previous executor died with its lock.
func (d *redisSessionDirectory) cleanupStateKey(nodeID, incarnationID string) string {
	return fmt.Sprintf("%scleanup:%s:%s", d.opts.ClusterPrefix, nodeID, incarnationID)
}

// cleanupLockKey is the cleanup's execution lock (SET NX PX 300000): exactly
// one member of the cluster executes a dead incarnation's cleanup at a time.
func (d *redisSessionDirectory) cleanupLockKey(nodeID, incarnationID string) string {
	return d.cleanupStateKey(nodeID, incarnationID) + ":lock"
}

// cleanupLockTTL mirrors the design's execution lock (SET NX PX 300000): an
// executor that dies mid-segment releases its claim after five minutes, and
// the next member resumes from the recorded phase.
const cleanupLockTTL = 300 * time.Second

func (d *redisSessionDirectory) PutNodeLease(ctx context.Context, lease *cluster.ClusterNodeLease, ttl time.Duration) error {
	if lease == nil || lease.NodeID == "" || lease.IncarnationID == "" {
		return nil
	}
	return d.setJSON(ctx, d.nodeLeaseKey(lease.NodeID, lease.IncarnationID), lease, ttl)
}

func (d *redisSessionDirectory) GetNodeLease(ctx context.Context, nodeID, incarnationID string) (*cluster.ClusterNodeLease, error) {
	if nodeID == "" || incarnationID == "" {
		return nil, nil
	}
	lease := &cluster.ClusterNodeLease{}
	found, err := d.getJSON(ctx, d.nodeLeaseKey(nodeID, incarnationID), lease)
	if err != nil || !found {
		return nil, err
	}
	return lease, nil
}

func (d *redisSessionDirectory) CompareAndSwapSessionLease(ctx context.Context, expected, desired *cluster.ClusterSessionLease, ttl time.Duration) (bool, error) {
	if desired == nil || desired.SessionID == "" {
		return false, nil
	}

	expectedJSON := ""
	if expected != nil {
		payload, err := json.Marshal(expected)
		if err != nil {
			return false, err
		}
		expectedJSON = string(payload)
	}
	desiredJSON, err := json.Marshal(desired)
	if err != nil {
		return false, err
	}

	raw, err := compareAndSwapSessionLeaseScript.Run(ctx, d.client,
		[]string{
			d.sessionLeaseKey(desired.SessionID),
			d.sessionEpochKey(desired.SessionID),
			d.ownerSessionsKey(desired.NodeID, desired.IncarnationID),
			d.expectedOwnerSessionsKey(expected, desired),
		},
		expectedJSON, string(desiredJSON), ttlMilliseconds(ttl),
		ttlMilliseconds(defaultClusterOwnerSessionsTTL)).Result()
	if err != nil {
		return false, err
	}
	values, ok := raw.([]interface{})
	if !ok || len(values) != 2 {
		return false, fmt.Errorf("unexpected session lease CAS result %T %v", raw, raw)
	}
	okValue, ok := values[0].(int64)
	if !ok || okValue != 1 {
		return false, nil
	}
	if epoch, ok := values[1].(int64); ok && epoch > 0 {
		desired.LeaseVersion = uint64(epoch)
	}
	return true, d.syncUserIndex(ctx, expected, desired, ttl)
}

// expectedOwnerSessionsKey resolves the KEYS slot holding the expected
// owner's session set. With no expected lease (first registration) there is
// no previous owner set to leave, so the script skips the SREM; the slot
// then repeats the desired owner's key to keep the KEYS layout fixed.
func (d *redisSessionDirectory) expectedOwnerSessionsKey(expected, desired *cluster.ClusterSessionLease) string {
	if expected == nil {
		return d.ownerSessionsKey(desired.NodeID, desired.IncarnationID)
	}
	return d.ownerSessionsKey(expected.NodeID, expected.IncarnationID)
}

// defaultClusterOwnerSessionsTTL is the TTL of the per-node owner session
// sets (design §3.2: 24h). It is a constant, not a parameter: the claim/CAS
// signatures have no owner-set TTL slot, every successful ownership write
// already refreshes the TTL, and the per-node-lease-renewal refresh belongs
// to S1M-11.
const defaultClusterOwnerSessionsTTL = 24 * time.Hour

// compareAndSwapSessionScriptBody renders the section shared VERBATIM by the
// lease-only and the lease+snapshot CAS scripts (S1M-09: both are lease
// ownership write points — takeover and the subscribe saga — so their
// compare predicate, epoch allocation and owner-set bookkeeping must never
// drift apart; extending only one would leave the owner sets and the lease
// ownership out of sync). The placeholders are the KEYS/ARGV indices that
// differ between the two layouts:
//
//	lease-only:  epoch KEYS[2], self-owner KEYS[3], expected-owner KEYS[4], owner TTL ARGV[4]
//	lease+snap:  epoch KEYS[3], self-owner KEYS[4], expected-owner KEYS[5], owner TTL ARGV[6]
//
// S1M-09 semantics carried by the body:
//   - the four-field compare predicate (session_id/node_id/incarnation_id/
//     lease_version) is unchanged;
//   - the persistent epoch allocation (never reuse a version across
//     rollback/expiry/deletion/recreation) is unchanged;
//   - a won CAS joins the desired owner's session set; when an expected
//     owner is named and differs from the desired one, the session leaves
//     the expected owner's set first (no SREM when expected is empty — there
//     is nothing to leave). A same-fence refresh SADDs idempotently, and the
//     owner-set TTL is refreshed on every success.
func compareAndSwapSessionScriptBody(epochKey, selfOwnerKey, prevOwnerKey, ownerTTLArg string) string {
	return fmt.Sprintf(`
local current = redis.call('GET', KEYS[1])
local cur = nil
local exp = nil
if ARGV[1] == '' then
  if current then return {0, 0} end
else
  if not current then return {0, 0} end
  cur = cjson.decode(current)
  exp = cjson.decode(ARGV[1])
  if cur['session_id'] ~= exp['session_id']
     or cur['node_id'] ~= exp['node_id']
     or cur['incarnation_id'] ~= exp['incarnation_id']
     or cur['lease_version'] ~= exp['lease_version'] then
    return {0, 0}
  end
end

local desired = cjson.decode(ARGV[2])
local same_fence_refresh = false
if exp then
  local exp_version = tonumber(exp['lease_version']) or 0
  local desired_version = tonumber(desired['lease_version']) or 0
  if exp['node_id'] == desired['node_id']
     and exp['incarnation_id'] == desired['incarnation_id']
     and desired_version == exp_version then
    same_fence_refresh = true
  end
end

local allocated = 0
if not same_fence_refresh then
  local floor = tonumber(desired['lease_version']) or 0
  if floor < 1 then floor = 1 end
  if cur then
    local current_version = tonumber(cur['lease_version']) or 0
    if current_version + 1 > floor then floor = current_version + 1 end
  end
  allocated = tonumber(redis.call('INCR', %s))
  if allocated < floor then
    allocated = floor
    redis.call('SET', %s, allocated)
  end
  desired['lease_version'] = allocated
end

local session_id = desired['session_id']
if exp and (exp['node_id'] ~= desired['node_id']
   or exp['incarnation_id'] ~= desired['incarnation_id']) then
  redis.call('SREM', %s, session_id)
end
redis.call('SADD', %s, session_id)
redis.call('PEXPIRE', %s, %s)
`, epochKey, epochKey, prevOwnerKey, selfOwnerKey, selfOwnerKey, ownerTTLArg)
}

// compareAndSwapSessionLeaseScript performs the session lease CAS, the
// monotonic epoch allocation and the owner-session-set bookkeeping in one
// atomic step. The counter is persistent and carries no TTL; rollback,
// expiry, deletion and recreation therefore all receive a strictly larger
// fencing epoch.
//
// KEYS[1] = session lease key, KEYS[2] = persistent session epoch counter,
// KEYS[3] = owner_sessions(desired owner), KEYS[4] = owner_sessions(expected
// owner).
// ARGV[1] = expected lease JSON (empty requires the lease key to be absent),
// ARGV[2] = desired lease JSON, ARGV[3] = lease TTL in milliseconds —
// accepted for signature compatibility but IGNORED since S1M-09 (session
// leases are written without a PX: liveness derives from the owning node
// incarnation, not the lease), ARGV[4] = owner-set TTL in milliseconds.
// Returns {1, allocated_epoch} on success, {0, 0} on compare mismatch.
//
// Key layout: standalone keeps the existing un-tagged keys. Cluster mode
// resolves all prefixes under the shared {messageloop} hash tag so the CAS,
// epoch allocation and owner-set update stay atomic in one slot; never split
// this into a separate check and write.
var compareAndSwapSessionLeaseScript = redis.NewScript(
	compareAndSwapSessionScriptBody("KEYS[2]", "KEYS[3]", "KEYS[4]", "ARGV[4]") + `
redis.call('SET', KEYS[1], cjson.encode(desired))
return {1, allocated}
`)

// compareAndSwapSessionStateScript performs the session lease CAS, persistent
// epoch allocation, owner-session-set bookkeeping and snapshot write in one
// atomic step (PR-KA-D10 §1.2; owner sets added by S1M-09). It is the
// lease-only CAS script's body (shared verbatim — see
// compareAndSwapSessionScriptBody) plus the snapshot write, so takeover and
// the subscribe saga move the owner sets in lockstep.
//
// KEYS[1] = session lease key, KEYS[2] = session snapshot key, KEYS[3] =
// persistent session epoch counter, KEYS[4] = owner_sessions(desired owner),
// KEYS[5] = owner_sessions(expected owner).
// ARGV[1] = expected lease JSON (empty requires the lease key to be absent),
// ARGV[2] = desired lease JSON, ARGV[3] = snapshot JSON (empty skips the
// snapshot write), ARGV[4] = lease TTL in milliseconds — accepted for
// signature compatibility but IGNORED since S1M-09 (session leases are
// written without a PX), ARGV[5] = snapshot TTL in milliseconds, ARGV[6] =
// owner-set TTL in milliseconds.
//
// The compare predicate is exactly the production four-field one
// (session_id/node_id/incarnation_id/lease_version — the same fields the
// lease-only CAS script compares); it is NOT a full-blob comparison, so a
// concurrent same-fence refresh that only moved LastActivityAt/TTL still
// matches. Serialization is pinned: the lease value written here is the same
// json.Marshal(ClusterSessionLease) shape the lease-only Lua CAS stores, and
// the snapshot value is the same
// json.Marshal(ClusterSessionSnapshot) blob PutSessionSnapshot writes — key
// names, value shapes and every reader are unchanged. lease_version compares
// as a Lua number, which is exact far beyond any realistic version.
// As with the lease-only CAS, standalone keeps these keys un-tagged while
// Cluster mode resolves all of them through the shared {messageloop} hash
// tag, preserving single-slot atomic execution.
var compareAndSwapSessionStateScript = redis.NewScript(
	compareAndSwapSessionScriptBody("KEYS[3]", "KEYS[4]", "KEYS[5]", "ARGV[6]") + `
redis.call('SET', KEYS[1], cjson.encode(desired))
if ARGV[3] ~= '' then
  redis.call('SET', KEYS[2], ARGV[3], 'PX', ARGV[5])
end
return {1, allocated}
`)

// CompareAndSwapSessionState atomically CASes the session lease, moves the
// owner-session sets and writes the session snapshot
// (SessionStateCompareAndSwapper): the four-field compare, the lease SET and
// the snapshot SET run inside one Lua script, so a failed compare writes
// neither key and a won compare never leaves a stale snapshot behind.
// Since S1M-09 the lease SET carries no PX (TTL-less lease, node-scoped
// ownership); the snapshot keeps its PX. leaseTTL is accepted but ignored —
// see the SessionStateCompareAndSwapper contract.
func (d *redisSessionDirectory) CompareAndSwapSessionState(ctx context.Context, expected, desired *cluster.ClusterSessionLease, snapshot *cluster.ClusterSessionSnapshot, leaseTTL, snapshotTTL time.Duration) (bool, error) {
	if desired == nil || desired.SessionID == "" {
		return false, nil
	}

	expectedJSON := ""
	if expected != nil {
		payload, err := json.Marshal(expected)
		if err != nil {
			return false, err
		}
		expectedJSON = string(payload)
	}
	desiredJSON, err := json.Marshal(desired)
	if err != nil {
		return false, err
	}
	snapshotJSON := ""
	if snapshot != nil && snapshot.SessionID != "" {
		payload, err := json.Marshal(snapshot)
		if err != nil {
			return false, err
		}
		snapshotJSON = string(payload)
	}

	result, err := compareAndSwapSessionStateScript.Run(ctx, d.client,
		[]string{
			d.sessionLeaseKey(desired.SessionID),
			d.sessionSnapshotKey(desired.SessionID),
			d.sessionEpochKey(desired.SessionID),
			d.ownerSessionsKey(desired.NodeID, desired.IncarnationID),
			d.expectedOwnerSessionsKey(expected, desired),
		},
		expectedJSON, string(desiredJSON), snapshotJSON,
		ttlMilliseconds(leaseTTL), ttlMilliseconds(snapshotTTL),
		ttlMilliseconds(defaultClusterOwnerSessionsTTL)).Result()
	if err != nil {
		return false, err
	}
	values, ok := result.([]interface{})
	if !ok || len(values) != 2 {
		return false, fmt.Errorf("unexpected session state CAS result %T %v", result, result)
	}
	okValue, ok := values[0].(int64)
	if !ok || okValue != 1 {
		return false, nil
	}
	if epoch, ok := values[1].(int64); ok && epoch > 0 {
		desired.LeaseVersion = uint64(epoch)
	}
	return true, d.syncUserIndex(ctx, expected, desired, leaseTTL)
}

func ttlMilliseconds(d time.Duration) int64 {
	if ms := d.Milliseconds(); ms > 0 {
		return ms
	}
	return 1
}

// claimSessionStateScript registers or re-enters one session's cluster state
// in one atomic step (S1M-09, design §3.2 注册):
//
// KEYS[1] = session lease key, KEYS[2] = session snapshot key, KEYS[3] =
// persistent session epoch counter, KEYS[4] = owner_sessions(self).
// ARGV[1] = desired lease JSON, ARGV[2] = snapshot JSON (empty skips the
// snapshot write), ARGV[3] = snapshot TTL in milliseconds, ARGV[4] =
// owner-set TTL in milliseconds.
//
// Branches (design §3.2 注册, §7 predicate matrix):
//   - lease absent → allocate the epoch from the persistent counter (never
//     reused across release/re-claim, SessionLeaseVersionAllocator
//     semantics), write the lease WITHOUT a PX (liveness derives from the
//     owning node incarnation), write the snapshot with its PX, join the
//     owner set and refresh its TTL; return {1, allocated}.
//   - lease owned by (self, self) at exactly the locally adopted version →
//     same-fence re-entry: refresh the snapshot only, idempotent SADD, owner
//     set TTL refresh; return {1, adopted version}.
//   - anything else → return {0, 0} without touching a single key.
//
// Like the CAS scripts, standalone keeps these keys un-tagged while Cluster
// mode resolves all of them through the shared {messageloop} hash tag.
var claimSessionStateScript = redis.NewScript(`
local current = redis.call('GET', KEYS[1])
if current then
  local cur = cjson.decode(current)
  local desired = cjson.decode(ARGV[1])
  if cur['session_id'] ~= desired['session_id']
     or cur['node_id'] ~= desired['node_id']
     or cur['incarnation_id'] ~= desired['incarnation_id']
     or cur['lease_version'] ~= desired['lease_version'] then
    return {0, 0}
  end
  if ARGV[2] ~= '' then
    redis.call('SET', KEYS[2], ARGV[2], 'PX', ARGV[3])
  end
  redis.call('SADD', KEYS[4], desired['session_id'])
  redis.call('PEXPIRE', KEYS[4], ARGV[4])
  return {1, cur['lease_version']}
end

local desired = cjson.decode(ARGV[1])
local floor = tonumber(desired['lease_version']) or 0
if floor < 1 then floor = 1 end
local allocated = tonumber(redis.call('INCR', KEYS[3]))
if allocated < floor then
  allocated = floor
  redis.call('SET', KEYS[3], allocated)
end
desired['lease_version'] = allocated
redis.call('SET', KEYS[1], cjson.encode(desired))
if ARGV[2] ~= '' then
  redis.call('SET', KEYS[2], ARGV[2], 'PX', ARGV[3])
end
redis.call('SADD', KEYS[4], desired['session_id'])
redis.call('PEXPIRE', KEYS[4], ARGV[4])
return {1, allocated}
`)

// ClaimSessionState registers or re-enters a session's cluster state in one
// round trip (SessionStateClaimer, S1M-09). The script above is the atomic
// core; the user-index entry rides the SAME TxPipeline (design §3.2 注册
// "同一 pipeline 里跟上"), so the connect path pays exactly one round trip.
// Until S1M-12 retires the per-session member keys the entry writes the
// member key plus the set SADD — otherwise the read-time trim of
// ListUserSessions would immediately drop the fresh membership — with the
// member TTL following the snapshot lifetime this claim commits.
func (d *redisSessionDirectory) ClaimSessionState(ctx context.Context, lease *cluster.ClusterSessionLease, snapshot *cluster.ClusterSessionSnapshot, snapshotTTL time.Duration) (bool, uint64, error) {
	if lease == nil || lease.SessionID == "" {
		return false, 0, nil
	}
	desiredJSON, err := json.Marshal(lease)
	if err != nil {
		return false, 0, err
	}
	snapshotJSON := ""
	if snapshot != nil && snapshot.SessionID != "" {
		payload, marshalErr := json.Marshal(snapshot)
		if marshalErr != nil {
			return false, 0, marshalErr
		}
		snapshotJSON = string(payload)
	}

	keys := []string{
		d.sessionLeaseKey(lease.SessionID),
		d.sessionSnapshotKey(lease.SessionID),
		d.sessionEpochKey(lease.SessionID),
		d.ownerSessionsKey(lease.NodeID, lease.IncarnationID),
	}
	// Script.Eval (not Run) inside the pipeline: Run's EVALSHA-then-fallback
	// dance cannot observe a NOSCRIPT reply from a queued command before Exec,
	// and a first-use failure would poison the one round trip this method
	// exists to provide. Eval always sends the full source.
	memberTTL := snapshotTTL
	if memberTTL <= 0 {
		memberTTL = defaultClusterOwnerSessionsTTL
	}
	pipe := d.client.TxPipeline()
	result := claimSessionStateScript.Eval(ctx, pipe, keys,
		string(desiredJSON), snapshotJSON,
		ttlMilliseconds(snapshotTTL), ttlMilliseconds(defaultClusterOwnerSessionsTTL))
	if lease.UserID != "" {
		pipe.Set(ctx, d.userMemberKey(lease.Namespace, lease.UserID, lease.SessionID), "1", memberTTL)
		pipe.SAdd(ctx, d.userSessionsKey(lease.Namespace, lease.UserID), lease.SessionID)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return false, 0, err
	}
	values, ok := result.Val().([]interface{})
	if !ok || len(values) != 2 {
		return false, 0, fmt.Errorf("unexpected session state claim result %T %v", result.Val(), result.Val())
	}
	claimedValue, ok := values[0].(int64)
	if !ok || claimedValue != 1 {
		return false, 0, nil
	}
	leaseVersion := uint64(0)
	if epoch, ok := values[1].(int64); ok && epoch > 0 {
		leaseVersion = uint64(epoch)
		lease.LeaseVersion = leaseVersion
	}
	return true, leaseVersion, nil
}

// releaseSessionStateScript performs the owner-exact cleanup of one session's
// cluster state in one atomic step (S1M-09, design §3.2 注销):
//
// KEYS[1] = session lease key, KEYS[2] = session snapshot key, KEYS[3] =
// session offsets HASH, KEYS[4] = owner_sessions(owner), KEYS[5] =
// user_sessions(namespace, user).
// ARGV[1] = node_id, ARGV[2] = incarnation_id, ARGV[3] = session_id.
//
// The owner-exact compare follows deleteSessionLeaseIfOwnerScript: the lease
// must be absent or name (ARGV[1], ARGV[2]) — a lease re-owned by a
// concurrent takeover is never deleted. On a match everything goes in one
// step (lease, snapshot, offsets, owner-set member, user-set member) and the
// script returns 1; on a mismatch it returns 0 without touching a key. The
// persistent epoch counter is deliberately NOT deleted: it is a TTL-less
// orphan by ruling (design §4:488 — harmless, cleaned up after the fact) so
// a released session can never re-claim a previously issued epoch.
var releaseSessionStateScript = redis.NewScript(`
local current = redis.call('GET', KEYS[1])
if current then
  local cur = cjson.decode(current)
  if cur['node_id'] ~= ARGV[1]
     or cur['incarnation_id'] ~= ARGV[2] then
    return 0
  end
end
redis.call('DEL', KEYS[1], KEYS[2], KEYS[3])
redis.call('SREM', KEYS[4], ARGV[3])
redis.call('SREM', KEYS[5], ARGV[3])
return 1
`)

// ReleaseSessionState performs the owner-exact cleanup of one session's
// cluster state in one round trip (SessionStateReleaser, S1M-09). A session
// without an authenticated user passes the owner set key as KEYS[5] (design
// §3.2 注销: SREM is idempotent and the member must go regardless). The
// user-index member key (userMemberKey) is left to its TTL — the script's
// KEYS layout is fixed at five keys and the read-time trim tolerates the
// orphan until S1M-12 retires the member keys.
func (d *redisSessionDirectory) ReleaseSessionState(ctx context.Context, sessionID string, expectedOwner cluster.ClusterNodeProjection, namespace, userID string) (bool, error) {
	if sessionID == "" || expectedOwner.NodeID == "" || expectedOwner.IncarnationID == "" {
		return false, nil
	}
	ownerSetKey := d.ownerSessionsKey(expectedOwner.NodeID, expectedOwner.IncarnationID)
	userSetKey := ownerSetKey
	if userID != "" {
		userSetKey = d.userSessionsKey(namespace, userID)
	}
	released, err := releaseSessionStateScript.Run(ctx, d.client,
		[]string{
			d.sessionLeaseKey(sessionID),
			d.sessionSnapshotKey(sessionID),
			d.sessionOffsetsKey(sessionID),
			ownerSetKey,
			userSetKey,
		},
		expectedOwner.NodeID, expectedOwner.IncarnationID, sessionID).Int()
	if err != nil {
		return false, err
	}
	return released == 1, nil
}

func (d *redisSessionDirectory) GetSessionLease(ctx context.Context, sessionID string) (*cluster.ClusterSessionLease, error) {
	if sessionID == "" {
		return nil, nil
	}
	lease := &cluster.ClusterSessionLease{}
	found, err := d.getJSON(ctx, d.sessionLeaseKey(sessionID), lease)
	if err != nil || !found {
		return nil, err
	}
	return lease, nil
}

// GetSessionLeases resolves many session leases with one MGET round trip
// (SessionLeaseBatchGetter, S1M-03): a user-index expansion of 10k sessions
// costs one round trip instead of 10k GETs. The result is positionally
// aligned with sessionIDs and absent leases are nil. Like ListSessionLeases,
// a blob that no longer parses (shape drift) is skipped as missing rather
// than failing the batch.
func (d *redisSessionDirectory) GetSessionLeases(ctx context.Context, sessionIDs []string) ([]*cluster.ClusterSessionLease, error) {
	leases := make([]*cluster.ClusterSessionLease, len(sessionIDs))
	if len(sessionIDs) == 0 {
		return leases, nil
	}
	keys := make([]string, len(sessionIDs))
	for i, sessionID := range sessionIDs {
		if sessionID == "" {
			continue
		}
		keys[i] = d.sessionLeaseKey(sessionID)
	}
	raws, err := d.client.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}
	for i, raw := range raws {
		if keys[i] == "" || raw == nil {
			continue
		}
		blob, ok := raw.(string)
		if !ok {
			continue
		}
		lease := &cluster.ClusterSessionLease{}
		if json.Unmarshal([]byte(blob), lease) != nil {
			continue
		}
		leases[i] = lease
	}
	return leases, nil
}

func (d *redisSessionDirectory) DeleteSessionLease(ctx context.Context, sessionID string) error {
	if sessionID == "" {
		return nil
	}
	// Read the user before deleting the lease so the user index membership
	// can be removed together with the lease.
	lease, err := d.GetSessionLease(ctx, sessionID)
	if err != nil {
		return err
	}
	if err := d.client.Del(ctx, d.sessionLeaseKey(sessionID)).Err(); err != nil {
		return err
	}
	return d.syncUserIndex(ctx, lease, nil, 0)
}

// deleteSessionLeaseIfOwnerScript performs the compare-and-delete of a
// session lease in one atomic step (review 2026-09-14 #14), closing the
// GET-then-DEL window of DeleteSessionLease where a close-path reader could
// delete a lease after another node's resume CAS re-owned it.
//
// KEYS[1] = session lease key, ARGV[1] = expected node_id, ARGV[2] =
// expected incarnation_id.
//
// The structure mirrors compareAndSwapSessionStateScript: GET the lease
// value, cjson-decode it and compare the fields by their exact
// ClusterSessionLease json tag names (node_id / incarnation_id — the same
// bracket accessors the CAS script uses for session_id/node_id/...), then act
// only on a full match. Ownership transfer always changes (node_id,
// incarnation_id) — that pair is the fence, so lease_version does not
// participate. Return convention: a match DELs the key and returns the
// deleted lease JSON (the caller parses it to sync the user index, exactly
// like DeleteSessionLease does); an absent key or an owner mismatch returns
// Lua false (go-redis surfaces it as redis.Nil) and writes nothing.
var deleteSessionLeaseIfOwnerScript = redis.NewScript(`
local current = redis.call('GET', KEYS[1])
if not current then return false end
local cur = cjson.decode(current)
if cur['node_id'] ~= ARGV[1]
   or cur['incarnation_id'] ~= ARGV[2] then
  return false
end
redis.call('DEL', KEYS[1])
return current
`)

// DeleteSessionLeaseIfOwner atomically deletes the session lease only while
// it still names (nodeID, incarnationID) (SessionLeaseOwnerDeleter). The
// compare and the DEL run inside one Lua script, so a lease re-owned between
// a caller's stale read and this call is never deleted. On success the
// deleted lease blob drives the same best-effort user index sync the plain
// DeleteSessionLease performs.
func (d *redisSessionDirectory) DeleteSessionLeaseIfOwner(ctx context.Context, sessionID, nodeID, incarnationID string) (bool, error) {
	if sessionID == "" || nodeID == "" || incarnationID == "" {
		return false, nil
	}
	raw, err := deleteSessionLeaseIfOwnerScript.Run(ctx, d.client,
		[]string{d.sessionLeaseKey(sessionID)}, nodeID, incarnationID).Text()
	if errors.Is(err, redis.Nil) {
		// Lua false: the lease is absent or names another owner.
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var lease cluster.ClusterSessionLease
	if unmarshalErr := json.Unmarshal([]byte(raw), &lease); unmarshalErr == nil {
		return true, d.syncUserIndex(ctx, &lease, nil, 0)
	}
	return true, nil
}

func (d *redisSessionDirectory) PutSessionSnapshot(ctx context.Context, snapshot *cluster.ClusterSessionSnapshot, ttl time.Duration) error {
	if snapshot == nil || snapshot.SessionID == "" {
		return nil
	}
	return d.setJSON(ctx, d.sessionSnapshotKey(snapshot.SessionID), snapshot, ttl)
}

// WriteSessionOffsets writes one session's offsets HASH in one TxPipeline
// round trip (SessionOffsetWriter, S1M-13, design §3.2 快照与偏移): every
// non-zero entry is HSET into ml:cluster:session:offsets:{sid} and the key's
// TTL is (re)set to ttl — the same lifetime the snapshot carries, refreshed
// by every write. Empty-channel and zero-valued entries are skipped (the
// same omission rule as ClusterSessionSnapshot.ChannelOffsets); a session
// with no non-zero offsets writes nothing, so a session that never delivered
// history leaves no key at all.
func (d *redisSessionDirectory) WriteSessionOffsets(ctx context.Context, sessionID string, offsets map[string]uint64, ttl time.Duration) error {
	if sessionID == "" || len(offsets) == 0 {
		return nil
	}
	fields := make([]any, 0, len(offsets)*2)
	for channel, offset := range offsets {
		if channel == "" || offset == 0 {
			continue
		}
		fields = append(fields, channel, offset)
	}
	if len(fields) == 0 {
		return nil
	}
	key := d.sessionOffsetsKey(sessionID)
	pipe := d.client.TxPipeline()
	pipe.HSet(ctx, key, fields...)
	if ttl > 0 {
		pipe.Expire(ctx, key, ttl)
	}
	_, err := pipe.Exec(ctx)
	return err
}

// GetSessionResumeState reads the session lease, the snapshot and the offsets
// HASH in ONE pipeline round trip (SessionResumeStateGetter, S1M-13, design
// §3.2 resume 检查点): the cross-node resume path collapses its two serial
// GETs plus the new HGETALL into one RT. The per-value nil semantics mirror
// the standalone reads exactly — an absent lease or snapshot is a nil
// pointer (redis.Nil inside the pipeline is a missing key, not a failure),
// an absent offsets HASH is a nil map, and a blob that no longer parses
// fails the whole read (getJSON's behavior). Offsets with a zero or
// unparsable value are dropped, never surfaced as 0.
func (d *redisSessionDirectory) GetSessionResumeState(ctx context.Context, sessionID string) (*cluster.ClusterSessionLease, *cluster.ClusterSessionSnapshot, map[string]uint64, error) {
	if sessionID == "" {
		return nil, nil, nil, nil
	}
	pipe := d.client.TxPipeline()
	leaseCmd := pipe.Get(ctx, d.sessionLeaseKey(sessionID))
	snapshotCmd := pipe.Get(ctx, d.sessionSnapshotKey(sessionID))
	offsetsCmd := pipe.HGetAll(ctx, d.sessionOffsetsKey(sessionID))
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, nil, nil, err
	}

	var lease *cluster.ClusterSessionLease
	if raw, err := leaseCmd.Result(); err == nil {
		lease = &cluster.ClusterSessionLease{}
		if err := json.Unmarshal([]byte(raw), lease); err != nil {
			return nil, nil, nil, err
		}
	} else if !errors.Is(err, redis.Nil) {
		return nil, nil, nil, err
	}

	var snapshot *cluster.ClusterSessionSnapshot
	if raw, err := snapshotCmd.Result(); err == nil {
		snapshot = &cluster.ClusterSessionSnapshot{}
		if err := json.Unmarshal([]byte(raw), snapshot); err != nil {
			return nil, nil, nil, err
		}
	} else if !errors.Is(err, redis.Nil) {
		return nil, nil, nil, err
	}

	var offsets map[string]uint64
	if raw, err := offsetsCmd.Result(); err == nil {
		for channel, value := range raw {
			offset, parseErr := strconv.ParseUint(value, 10, 64)
			if parseErr != nil || offset == 0 {
				continue
			}
			if offsets == nil {
				offsets = make(map[string]uint64, len(raw))
			}
			offsets[channel] = offset
		}
	} else if !errors.Is(err, redis.Nil) {
		return nil, nil, nil, err
	}
	return lease, snapshot, offsets, nil
}

func (d *redisSessionDirectory) GetSessionSnapshot(ctx context.Context, sessionID string) (*cluster.ClusterSessionSnapshot, error) {
	if sessionID == "" {
		return nil, nil
	}
	snapshot := &cluster.ClusterSessionSnapshot{}
	found, err := d.getJSON(ctx, d.sessionSnapshotKey(sessionID), snapshot)
	if err != nil || !found {
		return nil, err
	}
	return snapshot, nil
}

func (d *redisSessionDirectory) DeleteSessionSnapshot(ctx context.Context, sessionID string) error {
	if sessionID == "" {
		return nil
	}
	return d.client.Del(ctx, d.sessionSnapshotKey(sessionID)).Err()
}

func (d *redisSessionDirectory) setJSON(ctx context.Context, key string, value any, ttl time.Duration) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return d.client.Set(ctx, key, payload, ttl).Err()
}

func (d *redisSessionDirectory) getJSON(ctx context.Context, key string, target any) (bool, error) {
	data, err := d.client.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := json.Unmarshal([]byte(data), target); err != nil {
		return false, err
	}
	return true, nil
}

// AddUserSession records a session's membership in a (namespace, user) index:
// a per-session member key with the session lease TTL plus a set member. The
// set itself has no TTL; stale members expire with their member keys and are
// filtered at expansion time.
func (d *redisSessionDirectory) AddUserSession(ctx context.Context, namespace, userID, sessionID string, ttl time.Duration) error {
	if userID == "" || sessionID == "" {
		return nil
	}
	if ttl <= 0 {
		ttl = time.Second
	}
	pipe := d.client.TxPipeline()
	pipe.Set(ctx, d.userMemberKey(namespace, userID, sessionID), "1", ttl)
	pipe.SAdd(ctx, d.userSessionsKey(namespace, userID), sessionID)
	_, err := pipe.Exec(ctx)
	return err
}

func (d *redisSessionDirectory) RemoveUserSession(ctx context.Context, namespace, userID, sessionID string) error {
	if userID == "" || sessionID == "" {
		return nil
	}
	pipe := d.client.TxPipeline()
	pipe.Del(ctx, d.userMemberKey(namespace, userID, sessionID))
	pipe.SRem(ctx, d.userSessionsKey(namespace, userID), sessionID)
	_, err := pipe.Exec(ctx)
	return err
}

func (d *redisSessionDirectory) ListUserSessions(ctx context.Context, namespace, userID string) ([]string, error) {
	if userID == "" {
		return nil, nil
	}
	setKey := d.userSessionsKey(namespace, userID)
	members, err := d.client.SMembers(ctx, setKey).Result()
	if err != nil {
		return nil, err
	}
	// Read-time差集清理 (P1-18): the set itself has no TTL and the repairer
	// only adds, so members whose per-session member key expired through
	// lease TTL (node restart beyond the lease, long partitions) accumulated
	// forever — unbounded growth plus a rising SMembers/expansion cost.
	// MGET the member keys and SREM the ones that are gone, so the set
	// converges to the live sessions without any extra repair pass.
	if len(members) == 0 {
		return members, nil
	}
	memberKeys := make([]string, 0, len(members))
	for _, sid := range members {
		memberKeys = append(memberKeys, d.userMemberKey(namespace, userID, sid))
	}
	exists, err := d.client.MGet(ctx, memberKeys...).Result()
	if err != nil {
		// Best effort: on error return the unfiltered set (the expansion
		// path already tolerates stale members).
		return members, nil
	}
	stale := make([]interface{}, 0, len(members))
	live := make([]string, 0, len(members))
	for i, sid := range members {
		if exists[i] == nil {
			stale = append(stale, sid)
		} else {
			live = append(live, sid)
		}
	}
	if len(stale) > 0 {
		if err := d.client.SRem(ctx, setKey, stale...).Err(); err != nil {
			log.WarnContext(ctx, "failed to trim expired user-session index members",
				"namespace", namespace, "stale", len(stale), "error", err)
		}
	}
	return live, nil
}

// ListSessionLeases enumerates every stored session lease (SCAN
// ml:cluster:session:lease:*). It feeds the periodic user-index repair and
// the membership OnLeave invalidation; a lease that vanished between the
// scan and the read is skipped.
func (d *redisSessionDirectory) ListSessionLeases(ctx context.Context) ([]*cluster.ClusterSessionLease, error) {
	blobs, err := d.listLeaseJSON(ctx, d.opts.ClusterSessionLeasePrefix)
	if err != nil {
		return nil, err
	}
	leases := make([]*cluster.ClusterSessionLease, 0, len(blobs))
	for _, raw := range blobs {
		lease := &cluster.ClusterSessionLease{}
		if unmarshalErr := json.Unmarshal(raw, lease); unmarshalErr != nil {
			continue
		}
		leases = append(leases, lease)
	}
	return leases, nil
}

// ListNodeLeases enumerates every stored node lease (SCAN
// ml:cluster:node:*). It feeds the membership repair loop that drives
// OnLeave; a lease that vanished between the scan and the read is skipped.
func (d *redisSessionDirectory) ListNodeLeases(ctx context.Context) ([]*cluster.ClusterNodeLease, error) {
	blobs, err := d.listLeaseJSON(ctx, d.opts.ClusterNodePrefix)
	if err != nil {
		return nil, err
	}
	leases := make([]*cluster.ClusterNodeLease, 0, len(blobs))
	for _, raw := range blobs {
		lease := &cluster.ClusterNodeLease{}
		if unmarshalErr := json.Unmarshal(raw, lease); unmarshalErr != nil {
			continue
		}
		leases = append(leases, lease)
	}
	return leases, nil
}

// listLeaseJSON SCANs a lease prefix and pipeline-reads every key, returning
// the raw JSON blobs of the keys that still exist.
func (d *redisSessionDirectory) listLeaseJSON(ctx context.Context, prefix string) ([][]byte, error) {
	keys, err := scanKeys(ctx, d.client, prefix+"*")
	if err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, nil
	}

	pipe := d.client.Pipeline()
	cmds := make(map[string]*redis.StringCmd, len(keys))
	for _, key := range keys {
		cmds[key] = pipe.Get(ctx, key)
	}
	_, err = pipe.Exec(ctx)
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}

	blobs := make([][]byte, 0, len(keys))
	for _, key := range keys {
		cmd, ok := cmds[key]
		if !ok {
			continue
		}
		raw, cmdErr := cmd.Result()
		if cmdErr != nil {
			continue
		}
		blobs = append(blobs, []byte(raw))
	}
	return blobs, nil
}

// tryBeginSessionCleanupScript claims the executor role of one dead
// incarnation's three-phase cleanup in one atomic step (S1M-11, design
// §3.2:202-210):
//
// KEYS[1] = cleanup state record (HASH), KEYS[2] = execution lock,
// KEYS[3] = owner_sessions(dead incarnation).
// ARGV[1] = now in unix milliseconds, ARGV[2] = lock TTL in milliseconds,
// ARGV[3] = executor identity (CleanupExecutorID).
//
// A lock held by another executor refuses with {0, 0, -2} (CleanupPhaseBusy);
// the holder's own re-claim refreshes the lock and proceeds. The winner then
// re-reads an existing record ({1, detected_at, phase}) — the relay path —
// or, record-first (T0), creates one at phase 0 when the dead incarnation
// still owns an owner set ({1, now, 0}); with neither record nor owner set
// there is nothing to clean ({0, 0, -1}, CleanupPhaseDone, lock released).
// Like every multi-key script, standalone keeps the keys un-tagged while
// Cluster mode resolves them through the shared {messageloop} slot.
var tryBeginSessionCleanupScript = redis.NewScript(`
local lock = redis.call('GET', KEYS[2])
if lock then
  if lock ~= ARGV[3] then
    return {0, 0, -2}
  end
  redis.call('PEXPIRE', KEYS[2], ARGV[2])
else
  redis.call('SET', KEYS[2], ARGV[3], 'PX', ARGV[2])
end
local detected = redis.call('HGET', KEYS[1], 'detected_at')
if detected then
  local phase = tonumber(redis.call('HGET', KEYS[1], 'phase')) or 0
  return {1, tonumber(detected), phase}
end
if redis.call('EXISTS', KEYS[3]) == 0 then
  redis.call('DEL', KEYS[2])
  return {0, 0, -1}
end
redis.call('HSET', KEYS[1], 'detected_at', ARGV[1], 'phase', 0)
return {1, tonumber(ARGV[1]), 0}
`)

// advanceSessionCleanupScript commits one completed cleanup segment in one
// atomic step (S1M-11): the detected_at compare is the cross-executor
// concurrency token — a mismatch means another executor restarted the
// cleanup, nothing is written and the record's own state is returned. On a
// match the phase moves forward (monotonic) and the lock is renewed; reaching
// the release phase with an empty owner set finalizes inside the same step
// (owner set, record and lock all deleted; {-1, 0} = CleanupPhaseDone).
//
// KEYS[1] = cleanup state record, KEYS[2] = execution lock, KEYS[3] =
// owner_sessions(dead incarnation).
// ARGV[1] = the record's detected_at (unix ms, the CAS token), ARGV[2] = the
// completed phase, ARGV[3] = lock TTL in milliseconds.
var advanceSessionCleanupScript = redis.NewScript(`
local detected = redis.call('HGET', KEYS[1], 'detected_at')
if not detected then
  return {-1, 0}
end
if detected ~= ARGV[1] then
  local phase = tonumber(redis.call('HGET', KEYS[1], 'phase')) or 0
  return {phase, redis.call('SCARD', KEYS[3])}
end
local remaining = redis.call('SCARD', KEYS[3])
local phase = tonumber(ARGV[2])
if phase >= 2 and remaining == 0 then
  redis.call('DEL', KEYS[3], KEYS[1], KEYS[2])
  return {-1, 0}
end
local current = tonumber(redis.call('HGET', KEYS[1], 'phase')) or 0
if phase > current then
  redis.call('HSET', KEYS[1], 'phase', phase)
  current = phase
end
if redis.call('EXISTS', KEYS[2]) == 1 then
  redis.call('PEXPIRE', KEYS[2], ARGV[3])
end
return {current, remaining}
`)

// cleanupScriptResult decodes the {flag, detected_at, phase} / {next,
// remaining} reply shape of the cleanup scripts.
func cleanupScriptResult(raw any, length int) ([]int64, error) {
	values, ok := raw.([]interface{})
	if !ok || len(values) != length {
		return nil, fmt.Errorf("unexpected cleanup script result %T %v", raw, raw)
	}
	out := make([]int64, len(values))
	for i, value := range values {
		number, ok := value.(int64)
		if !ok {
			return nil, fmt.Errorf("unexpected cleanup script result element %d: %T %v", i, value, value)
		}
		out[i] = number
	}
	return out, nil
}

// cleanupDetectedAt converts the record's unix-millisecond timestamp.
func cleanupDetectedAt(millis int64) time.Time {
	if millis <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(millis)
}

// TryBeginSessionCleanup claims the executor role of a dead incarnation's
// cleanup (SessionStateCleaner, S1M-11). See tryBeginSessionCleanupScript for
// the atomic core: a held lock reports CleanupPhaseBusy, a finished cleanup
// (no record, no owner set) reports CleanupPhaseDone, and the winner receives
// the recorded (or freshly written, record-first) state.
func (d *redisSessionDirectory) TryBeginSessionCleanup(ctx context.Context, nodeID, incarnationID string) (bool, time.Time, int, error) {
	if nodeID == "" || incarnationID == "" {
		return false, time.Time{}, cluster.CleanupPhaseBusy, nil
	}
	executorID := cluster.CleanupExecutorID(ctx)
	if executorID == "" {
		// No context identity (tests calling the directory directly): the
		// instance token keeps the lock holder-aware.
		d.executorMu.Lock()
		if d.executorToken == "" {
			d.executorToken = strconv.FormatInt(time.Now().UnixNano(), 36)
		}
		executorID = d.executorToken
		d.executorMu.Unlock()
	}
	raw, err := tryBeginSessionCleanupScript.Run(ctx, d.client,
		[]string{
			d.cleanupStateKey(nodeID, incarnationID),
			d.cleanupLockKey(nodeID, incarnationID),
			d.ownerSessionsKey(nodeID, incarnationID),
		},
		strconv.FormatInt(time.Now().UnixMilli(), 10),
		strconv.FormatInt(cleanupLockTTL.Milliseconds(), 10),
		executorID,
	).Result()
	if err != nil {
		return false, time.Time{}, 0, err
	}
	values, err := cleanupScriptResult(raw, 3)
	if err != nil {
		return false, time.Time{}, 0, err
	}
	if values[0] != 1 {
		return false, time.Time{}, int(values[2]), nil
	}
	return true, cleanupDetectedAt(values[1]), int(values[2]), nil
}

// AdvanceSessionCleanup commits one completed cleanup segment
// (SessionStateCleaner, S1M-11). See advanceSessionCleanupScript for the
// atomic core: the detected_at CAS protects against a restarted record, and
// the finalize (owner set + record + lock deleted) happens inside the same
// step when the release phase lands on an empty owner set.
func (d *redisSessionDirectory) AdvanceSessionCleanup(ctx context.Context, nodeID, incarnationID string, detectedAt time.Time, phase int) (int, int, error) {
	if nodeID == "" || incarnationID == "" {
		return cluster.CleanupPhaseDone, 0, nil
	}
	detectedMillis := int64(0)
	if !detectedAt.IsZero() {
		detectedMillis = detectedAt.UnixMilli()
	}
	raw, err := advanceSessionCleanupScript.Run(ctx, d.client,
		[]string{
			d.cleanupStateKey(nodeID, incarnationID),
			d.cleanupLockKey(nodeID, incarnationID),
			d.ownerSessionsKey(nodeID, incarnationID),
		},
		strconv.FormatInt(detectedMillis, 10),
		strconv.Itoa(phase),
		strconv.FormatInt(cleanupLockTTL.Milliseconds(), 10),
	).Result()
	if err != nil {
		return 0, 0, err
	}
	values, err := cleanupScriptResult(raw, 2)
	if err != nil {
		return 0, 0, err
	}
	return int(values[0]), int(values[1]), nil
}

// ListOwnerSessions enumerates one owner session set with SSCAN
// (OwnerSessionLister, S1M-11): the death cleanup and the node self-audit
// traverse exactly their subject incarnation's set — never the whole lease
// keyspace (design §7:738's zero-full-SCAN rule).
func (d *redisSessionDirectory) ListOwnerSessions(ctx context.Context, nodeID, incarnationID string) ([]string, error) {
	if nodeID == "" || incarnationID == "" {
		return nil, nil
	}
	key := d.ownerSessionsKey(nodeID, incarnationID)
	members := make([]string, 0)
	var cursor uint64
	for {
		batch, next, err := d.client.SScan(ctx, key, cursor, "", ownerSessionsScanBatch).Result()
		if err != nil {
			return nil, err
		}
		members = append(members, batch...)
		cursor = next
		if cursor == 0 {
			break
		}
	}
	return members, nil
}

// ownerSessionsScanBatch is the SSCAN COUNT of the owner-set enumeration
// (design §3.2:207: SSCAN 1000/批).
const ownerSessionsScanBatch = 1000

// releaseSessionStatesBatch is the pipeline batch of the phase-3 release
// sweep (design §3.2:208: pipeline 100).
const releaseSessionStatesBatch = 100

// ReleaseSessionStates releases many sessions' cluster state in pipeline
// batches of 100 (SessionStateBatchReleaser, S1M-11): each entry runs the
// same owner-exact releaseSessionStateScript as ReleaseSessionState, so the
// compare and the delete stay atomic per session while the round trips drop
// to sessions/100.
func (d *redisSessionDirectory) ReleaseSessionStates(ctx context.Context, leases []*cluster.ClusterSessionLease, expectedOwner cluster.ClusterNodeProjection) ([]bool, error) {
	results := make([]bool, len(leases))
	if expectedOwner.NodeID == "" || expectedOwner.IncarnationID == "" {
		return results, nil
	}
	for start := 0; start < len(leases); start += releaseSessionStatesBatch {
		end := start + releaseSessionStatesBatch
		if end > len(leases) {
			end = len(leases)
		}
		chunk := leases[start:end]
		// Script.Eval (not Run) inside the pipeline, same reasoning as the
		// claim path: Run's EVALSHA-then-fallback dance cannot observe a
		// NOSCRIPT reply from a queued command before Exec.
		pipe := d.client.TxPipeline()
		cmds := make([]*redis.Cmd, len(chunk))
		for i, lease := range chunk {
			sessionID := ""
			userID := ""
			if lease != nil {
				sessionID, userID = lease.SessionID, lease.UserID
			}
			ownerSetKey := d.ownerSessionsKey(expectedOwner.NodeID, expectedOwner.IncarnationID)
			userSetKey := ownerSetKey
			if userID != "" {
				userSetKey = d.userSessionsKey(lease.Namespace, userID)
			}
			cmds[i] = releaseSessionStateScript.Eval(ctx, pipe,
				[]string{
					d.sessionLeaseKey(sessionID),
					d.sessionSnapshotKey(sessionID),
					d.sessionOffsetsKey(sessionID),
					ownerSetKey,
					userSetKey,
				},
				expectedOwner.NodeID, expectedOwner.IncarnationID, sessionID)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return nil, err
		}
		for i, cmd := range cmds {
			if released, err := cmd.Int(); err == nil && released == 1 {
				results[start+i] = true
			}
		}
	}
	return results, nil
}

// TouchOwnerSessions refreshes the TTL of one owner session set
// (OwnerSessionSetRefresher, S1M-11): the node lease renewal keeps the
// cleanup-failure backstop horizon (24h) aligned with the renewal liveness
// instead of the last ownership write. A missing set is a no-op (Redis EXPIRE
// returns false without error).
func (d *redisSessionDirectory) TouchOwnerSessions(ctx context.Context, nodeID, incarnationID string, ttl time.Duration) error {
	if nodeID == "" || incarnationID == "" {
		return nil
	}
	if ttl <= 0 {
		ttl = defaultClusterOwnerSessionsTTL
	}
	return d.client.Expire(ctx, d.ownerSessionsKey(nodeID, incarnationID), ttl).Err()
}

// syncUserIndex maintains the user→sessions index for one lease write. The
// lease itself has already been written or deleted; index maintenance is
// best-effort — a failure only warns, because the index is a hint (never
// authoritative) and the periodic repair converges stale entries.
func (d *redisSessionDirectory) syncUserIndex(ctx context.Context, oldLease, newLease *cluster.ClusterSessionLease, ttl time.Duration) error {
	if err := cluster.SyncUserIndex(ctx, d, oldLease, newLease, ttl); err != nil {
		log.WarnContext(ctx, "failed to sync user session index", err, "session_id", leaseSessionID(oldLease, newLease))
		return nil
	}
	return nil
}

func leaseSessionID(oldLease, newLease *cluster.ClusterSessionLease) string {
	if newLease != nil {
		return newLease.SessionID
	}
	if oldLease != nil {
		return oldLease.SessionID
	}
	return ""
}

var _ cluster.SessionDirectory = (*redisSessionDirectory)(nil)
var _ cluster.SessionLeaseBatchGetter = (*redisSessionDirectory)(nil)
var _ cluster.SessionStateCompareAndSwapper = (*redisSessionDirectory)(nil)
var _ cluster.SessionLeaseOwnerDeleter = (*redisSessionDirectory)(nil)
var _ cluster.ClusterSessionLeaseLister = (*redisSessionDirectory)(nil)
var _ cluster.ClusterNodeLeaseLister = (*redisSessionDirectory)(nil)
var _ cluster.NodeEpochAllocator = (*redisSessionDirectory)(nil)
var _ cluster.SessionLeaseVersionAllocator = (*redisSessionDirectory)(nil)
var _ cluster.SessionStateClaimer = (*redisSessionDirectory)(nil)
var _ cluster.SessionStateReleaser = (*redisSessionDirectory)(nil)
var _ cluster.SessionStateCleaner = (*redisSessionDirectory)(nil)
var _ cluster.OwnerSessionLister = (*redisSessionDirectory)(nil)
var _ cluster.SessionStateBatchReleaser = (*redisSessionDirectory)(nil)
var _ cluster.OwnerSessionSetRefresher = (*redisSessionDirectory)(nil)
var _ cluster.SessionOffsetWriter = (*redisSessionDirectory)(nil)
var _ cluster.SessionResumeStateGetter = (*redisSessionDirectory)(nil)
var _ cluster.RedisErrorObserver = (*redisSessionDirectory)(nil)
