package session

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/deeplooplabs/messageloop/internal/log"
	"github.com/deeplooplabs/messageloop/internal/stream"
	"github.com/deeplooplabs/messageloop/pkg/topics"
	"github.com/deeplooplabs/messageloop/protocol"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

const (
	numHubShards = 64
	// drainAllWorkers bounds DrainAll's concurrency (S1M-04): a million-
	// connection node must not spawn one goroutine per session just to
	// deliver disconnects.
	drainAllWorkers = 256
)

// publicationID builds the stable, globally unique message ID for a
// publication: channel + offset. Realtime delivery and connect-time history
// recovery use the same rule so clients can deduplicate by ID.
func publicationID(channel string, offset uint64) string {
	return fmt.Sprintf("%s-%d", channel, offset)
}

// publicationClientInfo maps a Publication's server-stamped publisher
// identity (PRR-10) into the client Message's client_info. Nil (server-side
// publications: Server API, presence events) maps to nil, which renders as
// an absent field on the wire. The publication's Time becomes the message's
// publish_time at the assembly sites.
func publicationClientInfo(ci *stream.ClientInfo) *clientpb.ClientInfo {
	if ci == nil {
		return nil
	}
	return &clientpb.ClientInfo{
		UserId:    ci.UserID,
		ClientId:  ci.ClientID,
		SessionId: ci.SessionID,
	}
}

// publicationMessageID builds the message ID delivered for a publication.
// Publications with a broker-assigned offset use the stable channel-offset
// rule (realtime and recovery agree). Transient publications (offset 0, e.g.
// presence join/leave events) fall back to a per-event UUID: every transient
// event on a channel would otherwise share the same ID "channel-0" and
// clients could not distinguish them.
func publicationMessageID(channel string, offset uint64) string {
	if offset > 0 {
		return publicationID(channel, offset)
	}
	return uuid.NewString()
}

// Hub is the connection registry. Sessions and subscriptions are sharded to
// reduce lock contention (64 session-index shards, 64 connection shards and
// 64 subscription shards; the node-level subscription saga additionally uses
// its own per-channel locks).
//
// Lock order (S1M-04): session-index shard → connShard. Add and
// RemoveSessionIfMatches complete registration and index updates while
// holding both; LookupSession takes only the session-index shard's read lock,
// so a session it finds is always fully registered — the same visibility the
// former global hub lock provided (design §3.5). PrepareSessionUser never
// touches the session index and takes only connShard locks, always in
// ascending shard order so opposite-direction migrations cannot deadlock.
type Hub struct {
	sessionShards   [numHubShards]*sessionShard
	connShards      [numHubShards]*connShard
	subShards       [numHubShards]*subShard
	maxConnsPerUser int

	// Wildcard subscription support
	matcher  topics.Matcher
	wcSubsMu sync.Mutex
	wcSubs   map[string]*topics.Subscription // key: "sessionID:channel"
}

// sessionShard is one slice of the session-ID index (S1M-04, design §2.1
// #12): the former single `sessions map[string]*Session` behind one global
// hub mutex, split 64 ways by fnv1a(sessionID) % 64 so Add / Remove /
// LookupSession no longer serialize on one lock.
type sessionShard struct {
	mu       sync.RWMutex
	sessions map[string]*Session
}

func newSessionShard() *sessionShard {
	return &sessionShard{sessions: make(map[string]*Session)}
}

// NewHub initializes a Hub. maxTimeLagMilli bounds how far a subscriber's
// queue may lag before it is dropped; maxConnsPerUser limits concurrent
// connections per user (0 means unlimited).
func NewHub(maxTimeLagMilli int64, maxConnsPerUser int) *Hub {
	h := &Hub{
		maxConnsPerUser: maxConnsPerUser,
		matcher:         topics.NewCSTrieMatcher(),
		wcSubs:          make(map[string]*topics.Subscription),
	}
	for i := 0; i < numHubShards; i++ {
		h.sessionShards[i] = newSessionShard()
		h.connShards[i] = newConnShard()
		h.subShards[i] = newSubShard(maxTimeLagMilli)
	}
	return h
}

// AddSub registers a subscriber on a channel. Wildcard patterns go to the
// topic matcher; exact channels are validated and stored in a sub shard.
// It reports whether the subscriber is new to the channel.
func (h *Hub) AddSub(ch string, sub Subscriber) (bool, error) {
	if topics.IsWildcard(ch) {
		return h.addWildcardSub(ch, sub)
	}
	// Exact channels never reach the matcher, so their validity is checked
	// here: channels with explicit empty segments ("a.", ".a", "a..b") and
	// the empty channel are rejected with ErrBadTopic instead of being
	// registered silently (B1).
	if err := topics.ValidateTopic(ch); err != nil {
		return false, err
	}
	return h.subShards[index(ch, numHubShards)].addSub(ch, sub)
}

func (h *Hub) addWildcardSub(ch string, sub Subscriber) (bool, error) {
	h.wcSubsMu.Lock()
	defer h.wcSubsMu.Unlock()

	key := sub.Session.SessionID() + ":" + ch
	if _, exists := h.wcSubs[key]; exists {
		return false, nil
	}
	topicSub, err := h.matcher.Subscribe(ch, sub)
	if err != nil {
		return false, err
	}
	h.wcSubs[key] = topicSub
	return true, nil
}

// removeSub removes connection from clientHub subscriptions registry.
func (h *Hub) RemoveSub(ch string, c *Session) (bool, bool) {
	if topics.IsWildcard(ch) {
		return h.removeWildcardSub(ch, c)
	}
	return h.subShards[index(ch, numHubShards)].removeSub(ch, c)
}

func (h *Hub) removeWildcardSub(ch string, c *Session) (bool, bool) {
	h.wcSubsMu.Lock()
	defer h.wcSubsMu.Unlock()

	key := c.SessionID() + ":" + ch
	topicSub, exists := h.wcSubs[key]
	if !exists {
		return true, false
	}
	h.matcher.Unsubscribe(topicSub)
	delete(h.wcSubs, key)
	return true, true
}

// index chooses bucket number in range [0, numBuckets).
// The FNV-1a hash is inlined: fnv.New64a() returns an interface, so it
// escapes to the heap on every lookup, and this runs on every
// subscribe/unsubscribe/fan-out bucket selection. Same constants as
// hash/fnv.
func index(s string, numBuckets int) int {
	if numBuckets == 1 {
		return 0
	}
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return int(h % uint64(numBuckets))
}

type connShard struct {
	mu sync.RWMutex
	// match client ID with actual client connection.
	clients map[string]*Session
	// registry to hold active client connections grouped by (namespace, user)
	// — see userKey.
	users map[string]map[string]struct{}
}

// userKey builds the connShard users-map key for a (namespace, user) pair.
// Namespacing the key makes every per-user registry namespace-scoped: the
// same user ID under two namespaces never shares connection slots or admin
// fan-out targets, and the NUL separator keeps the pair unambiguous.
func userKey(namespace, userID string) string {
	return namespace + "\x00" + userID
}

// sessionUserKey is userKey for a session's current identity.
func sessionUserKey(c *Session) string {
	return userKey(c.Namespace(), c.UserID())
}

func newConnShard() *connShard {
	return &connShard{
		clients: make(map[string]*Session),
		users:   make(map[string]map[string]struct{}),
	}
}

// addWithLimit adds a connection into the registry, enforcing per-(namespace,
// user) connection limits. Returns DisconnectConnectionLimit if maxPerUser > 0
// and the limit is reached.
func (h *connShard) addWithLimit(c *Session, maxPerUser int) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	uid := c.SessionID()
	user := sessionUserKey(c)

	if maxPerUser > 0 {
		if sessions, ok := h.users[user]; ok && len(sessions) >= maxPerUser {
			return DisconnectConnectionLimit
		}
	}

	h.clients[uid] = c

	if _, ok := h.users[user]; !ok {
		h.users[user] = make(map[string]struct{})
	}
	h.users[user][uid] = struct{}{}
	return nil
}

// remove removes a connection from the registry by session ID.
func (h *connShard) remove(sessionID string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	client, ok := h.clients[sessionID]
	if !ok {
		return
	}
	delete(h.clients, sessionID)

	user := sessionUserKey(client)
	if users, ok := h.users[user]; ok {
		delete(users, sessionID)
		if len(users) == 0 {
			delete(h.users, user)
		}
	}
}

type subShard struct {
	mu sync.RWMutex
	// registry to hold active subscriptions of clients to channels with some additional info.
	subs            map[string]map[string]Subscriber
	maxTimeLagMilli int64
}

func newSubShard(maxTimeLagMilli int64) *subShard {
	return &subShard{
		subs:            make(map[string]map[string]Subscriber),
		maxTimeLagMilli: maxTimeLagMilli,
	}
}

// Subscriber represents a session subscribed to a channel.
type Subscriber struct {
	Session   *Session
	Ephemeral bool
	// DeliveredOffset is the highest offset of a publication successfully
	// delivered to Session on this exact channel. Maintained under the
	// subShard lock through Hub.MergeMaxWrittenOffset (B1 §7.2) — by the
	// session writer's backfill after a confirmed transport write (S1M-17),
	// by the recovery-replay checkpoint merge and by the new-owner resume
	// seed — and read by the cluster snapshot path via LookupSubscriber; it
	// feeds ClusterSessionSnapshot.ChannelOffsets for exact cross-node
	// resume. Zero when nothing was delivered yet (transient publications
	// carry offset 0 and never update it). Wildcard subscriptions never
	// track it.
	//
	// Semantics (B1 §7.1, comment-only clarification — the name stays): this
	// is the Max CONFIRMED TRANSPORT WRITE offset — a frame handed to the
	// transport whose write returned success. It is NOT a client
	// acknowledgment (the v2 protocol carries no delivery ACK), NOT a
	// contiguous cursor (a later frame can confirm past a failed one, so it
	// is a per-channel max), and NOT evidence the application processed the
	// message. It is the value the cluster snapshot (S) and the offsets HASH
	// (H, S1M-13) persist for the max(S,H,C) resume checkpoint.
	DeliveredOffset uint64
}

// NewSubscriber creates a new Subscriber.
func NewSubscriber(session *Session, ephemeral bool) Subscriber {
	return Subscriber{
		Session:   session,
		Ephemeral: ephemeral,
	}
}

// NumSubscribers returns number of current subscribers for a given channel.
func (h *subShard) NumSubscribers(ch string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	clients, ok := h.subs[ch]
	if !ok {
		return 0
	}
	return len(clients)
}

// addSub adds connection into clientHub subscriptions registry.
func (h *subShard) addSub(ch string, sub Subscriber) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	uid := sub.Session.SessionID()

	_, ok := h.subs[ch]
	if !ok {
		h.subs[ch] = make(map[string]Subscriber)
	}
	h.subs[ch][uid] = sub
	if !ok {
		return true, nil
	}
	return false, nil
}

//func pubToProto(pub *Publication) *clientpb.MessageBatch {
//	if pub == nil {
//		return nil
//	}
//	return &clientpb.MessageBatch{
//		Offset: pub.Offset,
//		Data:   pub.Data,
//		Info:   infoToProto(pub.Info),
//		Tags:   pub.Tags,
//	}
//}

// removeSub removes connection from clientHub subscriptions registry.
// Returns true if channel does not have any subscribers left in first return value.
// Returns true if found and really removed from registry in second return value.
func (h *subShard) removeSub(ch string, c *Session) (bool, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()

	uid := c.SessionID()

	// try to find subscription to delete, return early if not found.
	if _, ok := h.subs[ch]; !ok {
		return true, false
	}
	if _, ok := h.subs[ch][uid]; !ok {
		return true, false
	}

	// actually remove subscription from hub.
	delete(h.subs[ch], uid)

	// clean up subs map if it's needed.
	if len(h.subs[ch]) == 0 {
		delete(h.subs, ch)
		return true, true
	}

	return false, true
}

// add adds a connection into the hub, enforcing per-user connection limits.
func (h *Hub) Add(c *Session) error {
	// Lock order (S1M-04): the session-index shard is taken before the
	// connShard lock, matching RemoveSessionIfMatches. addWithLimit checks
	// the per-user limit and registers the connection atomically under the
	// connShard lock; the index update completes under both locks, so a
	// LookupSession on this shard never observes a half-registered session.
	shard := h.sessionShards[index(c.SessionID(), numHubShards)]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	connShard := h.connShards[index(sessionUserKey(c), numHubShards)]
	if err := connShard.addWithLimit(c, h.maxConnsPerUser); err != nil {
		return err
	}
	if c.SessionID() != "" {
		shard.sessions[c.SessionID()] = c
	}
	return nil
}

// NumSubscribers returns number of current subscribers for a given channel.
func (h *Hub) NumSubscribers(ch string) int {
	return h.subShards[index(ch, numHubShards)].NumSubscribers(ch)
}

// BroadcastPublication fans one publication out to every subscriber of ch.
// It is the single-publication form of BroadcastPublications and shares its
// entire delivery machinery.
func (h *Hub) BroadcastPublication(ch string, pub *Publication) error {
	return h.BroadcastPublications(ch, []*Publication{pub})
}

// BroadcastPublications fans a batch of publications for one channel out to
// every subscriber in a single frame per wire encoding: the batch's messages
// ride one Publication envelope (clientpb.MessageBatch.Messages is
// repeated), so the per-subscriber enqueue cost is paid once per batch
// instead of once per message. All publications must belong to ch, arrive in
// offset order,
// and carry an offset > 0 — the batching delivery path (internal/runtime
// publicationBatcher) guarantees all three, and transient (offset 0)
// publications always go through the single form. A one-element slice
// behaves exactly like the pre-batching fan-out.
//
// The fan-out is non-blocking (S1M-17, design §3.4): each subscriber's frame
// is enqueued onto its session's send queue and the call returns without
// waiting for any write confirmation — one slow consumer can no longer hold
// the broadcast (and, on the broker delivery worker, every channel sharing
// it) past its own enqueue. The write result is observed on each session's
// writer goroutine, which backfills the delivered-offset checkpoint
// (MergeMaxWrittenOffset) after a successful transport write; a frame whose
// write fails or that a queue close drops on Detach never backfills, so
// recovery re-sends it (over-delivery deduped by the stable message ID, gaps
// surfaced by C6 GapNotice — never loss). Delivery order is carried by the
// single FIFO queue exactly as before: it never depended on the write
// confirmation.
func (h *Hub) BroadcastPublications(ch string, pubs []*Publication) error {
	if len(pubs) == 0 {
		return nil
	}
	subscribers := h.mergeMatchingSubscribers(ch)
	if len(subscribers) == 0 {
		return nil
	}

	clients := make([]*Session, 0, len(subscribers))
	for _, client := range subscribers {
		clients = append(clients, client)
	}

	// One clientpb.Message per publication, preserving the original payload
	// oneof variant (Binary/Text/JSON). The message position carries the
	// broker StreamEpoch plus the channel offset, and maxOffset rides each
	// queued frame as the writer-backfill checkpoint.
	msgs := make([]*clientpb.Message, len(pubs))
	maxOffset := uint64(0)
	for i, pub := range pubs {
		if pub.Offset > maxOffset {
			maxOffset = pub.Offset
		}
		msgs[i] = &clientpb.Message{
			Channel:     ch,
			Id:          publicationMessageID(ch, pub.Offset),
			Position:    shared.PositionFrom(pub.Epoch, pub.Offset, true),
			Payload:     pub.PayloadProtoV2(),
			PublishTime: pub.Time,
			ClientInfo:  publicationClientInfo(pub.ClientInfo),
			Metadata: func() *sharedv2.Metadata {
				if len(pub.Metadata) == 0 {
					return nil
				}
				return &sharedv2.Metadata{Entries: pub.Metadata}
			}(),
		}
	}
	// realPayloads, the JSON raw-splice detection and the placeholders moved
	// into marshalPublicationFrames below: the exclude_self filtered
	// envelope reuses the same machinery on its kept-message subset.

	// Serialize the publication once per distinct wire encoding: subscribers
	// sharing a marshaler receive the same frame bytes, so the fan-out pays
	// one MarshalAppend (and one heap copy) per encoding instead of per
	// subscriber. clientEncodings[i] is the marshaler of clients[i].
	clientEncodings := make([]Marshaler, len(clients))
	encodings := make(map[Marshaler]struct{}, 2)
	for i, client := range clients {
		m := client.currentMarshaler()
		clientEncodings[i] = m
		encodings[m] = struct{}{}
	}
	distinctEncodings := make([]Marshaler, 0, len(encodings))
	for m := range encodings {
		distinctEncodings = append(distinctEncodings, m)
	}
	frames, marshalErrs, out := marshalPublicationFrames(msgs, pubs, distinctEncodings)
	control := outboundFrameClass(out)

	// PRR-13 exclude_self (P2-13): subscribers that are the publishing
	// session of at least one publication in this batch need their own
	// filtered envelope (their entries dropped, the rest re-framed), built
	// lazily below — a batch without a self-publishing subscriber never pays
	// for it. Fully excluded subscribers skip enqueueing entirely while their
	// checkpoint still advances past every offset in the batch (see the
	// fan-out loop). Filtered envelopes are cached by exclusion-index set:
	// two subscribers excluding different subsets of the same batch each get
	// their own envelope.
	anyExcludeSelf := false
	for _, pub := range pubs {
		if pub.ExcludeSelf && pub.ClientInfo != nil {
			anyExcludeSelf = true
			break
		}
	}
	type filteredEnvelope struct {
		frames map[Marshaler][]byte
		errs   map[Marshaler]error
		out    *clientpb.OutboundMessage
	}
	filtered := make(map[string]*filteredEnvelope)
	ensureFilteredFrames := func(excluded []int) *filteredEnvelope {
		key := excludedIndicesKey(excluded)
		if e, ok := filtered[key]; ok {
			return e
		}
		excl := make(map[int]struct{}, len(excluded))
		for _, i := range excluded {
			excl[i] = struct{}{}
		}
		keptPubs := make([]*Publication, 0, len(pubs)-len(excluded))
		keptMsgs := make([]*clientpb.Message, 0, len(msgs)-len(excluded))
		for i := range pubs {
			if _, drop := excl[i]; drop {
				continue
			}
			keptPubs = append(keptPubs, pubs[i])
			keptMsgs = append(keptMsgs, msgs[i])
		}
		frames2, errs2, out2 := marshalPublicationFrames(keptMsgs, keptPubs, distinctEncodings)
		e := &filteredEnvelope{frames: frames2, errs: errs2, out: out2}
		filtered[key] = e
		return e
	}

	// Non-blocking fan-out (S1M-17): enqueue each subscriber's pre-marshaled
	// frame and return. A marshal failure for one encoding fails all of that
	// encoding's sends with the same error (logged + counted, never Close —
	// as before); a full lane keeps the queue-full policy inside
	// sendFrameAsync (3512); a Detached session fails with
	// ErrSessionNotAttached — its checkpoint is not advanced and resume
	// replay re-covers the frame. Transient publications (offset 0) enqueue
	// frames without backfill fields, so the writer never records them.
	//
	// PRR-13 exclude_self (P2-13): a subscriber entry of the publishing
	// session is filtered per publication. Exclusion is delivery semantics
	// only — the message stays in history and every other subscriber still
	// receives it — so the excluded offsets count as DELIVERED for the
	// publisher: a fully excluded batch merges the batch max offset straight
	// into the delivered checkpoint through the same entry the writer
	// backfill uses (MergeMaxWrittenOffset), and a partially excluded batch
	// keeps backfilling the full batch max offset after its filtered frame
	// is written. Either way resume never replays a message the publisher
	// asked not to receive. Other subscribers' frames are untouched.
	ctx := context.Background()
	for i, client := range clients {
		m := clientEncodings[i]
		frameBytes, mErrs, env := frames, marshalErrs, out
		if anyExcludeSelf {
			excluded := clientExcludedIndices(pubs, client)
			if len(excluded) == len(pubs) {
				// Fully excluded: no frame, no delivery metric — but the
				// batch's offsets are considered delivered for this session
				// (see the comment above). An already-removed (channel,
				// session) pair (unsubscribe/close between the fan-out
				// snapshot and this merge) is a no-op, exactly like the
				// writer backfill path.
				h.MergeMaxWrittenOffset(ch, client, maxOffset)
				continue
			}
			if len(excluded) > 0 {
				fe := ensureFilteredFrames(excluded)
				frameBytes, mErrs, env = fe.frames, fe.errs, fe.out
			}
		}
		err, marshalFailed := mErrs[m]
		if !marshalFailed {
			// A panic in one enqueue must not take down the broker handler —
			// the same guard the former serial/parallel send branches had.
			func() {
				defer func() {
					if r := recover(); r != nil {
						log.ErrorContext(ctx, "panic in send publication", fmt.Errorf("panic: %v, channel: %s", r, ch))
						err = fmt.Errorf("panic: %v", r)
					}
				}()
				// The backfill offset stays the full batch max even for a
				// filtered frame: the excluded entries ride the same
				// checkpoint as the written ones.
				err = client.sendFrameAsync(frameBytes[m], control, m, env, ch, maxOffset)
			}()
		}
		if err != nil {
			log.ErrorContext(ctx, "send publication error", err)
			if client.rt.Metrics() != nil {
				client.rt.Metrics().DeliveryFailures.Inc()
			}
			continue
		}
		// Counted at enqueue acceptance: the non-blocking fan-out no longer
		// observes the write result, so the recipient count moved from the
		// write confirmation to the accept point. Failures (marshal, queue
		// full behind the 3512 close, not attached) still count as delivery
		// failures; successes are counted exactly once per recipient frame.
		if client.rt.Metrics() != nil {
			client.rt.Metrics().MessagesDelivered.Inc()
		}
	}

	return nil
}

// publicationExcludedFor reports whether one publication must be withheld
// from the given session on the live fan-out (PRR-13 exclude_self, P2-13):
// the publication opted in and the session is the publishing session.
// Server-side publications (nil ClientInfo) never exclude anyone.
func publicationExcludedFor(pub *Publication, sessionID string) bool {
	return pub.ExcludeSelf && pub.ClientInfo != nil && pub.ClientInfo.SessionID == sessionID
}

// clientExcludedIndices returns the ascending batch positions excluded for
// this subscriber. Empty means the subscriber receives the shared frame.
func clientExcludedIndices(pubs []*Publication, client *Session) []int {
	id := client.SessionID()
	var excluded []int
	for i, pub := range pubs {
		if publicationExcludedFor(pub, id) {
			excluded = append(excluded, i)
		}
	}
	return excluded
}

// excludedIndicesKey is the cache key of one exclusion set ("3", "1-3-9").
func excludedIndicesKey(excluded []int) string {
	parts := make([]string, len(excluded))
	for i, v := range excluded {
		parts[i] = strconv.Itoa(v)
	}
	return strings.Join(parts, "-")
}

// marshalPublicationFrames marshals one publication envelope (msgs paired
// with framePubs — the publications the messages were built from) once per
// marshaler in the given set, sharing the frame bytes across the subscribers
// of each encoding. It returns the frame bytes per marshaler, per-marshaler
// marshal errors, and the envelope itself (sendFrameAsync re-marshals it when
// a subscriber's encoding changed between fan-out and enqueue). This is the
// extracted serialization block of the fan-out, reused for the whole batch
// and for an exclude_self-filtered subset alike.
func marshalPublicationFrames(msgs []*clientpb.Message, framePubs []*Publication, marshalers []Marshaler) (map[Marshaler][]byte, map[Marshaler]error, *clientpb.OutboundMessage) {
	out := MakeOutboundMessage(nil, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_Publication{Publication: &clientpb.MessageBatch{
			Messages: msgs,
		}}
	})

	// realPayloads keeps each message's constructed payload so the JSON
	// placeholder swap in the marshal loop is a pointer shuffle, not a
	// re-marshal.
	realPayloads := make([]*sharedv2.Payload, len(msgs))
	for i, msg := range msgs {
		realPayloads[i] = msg.Payload
	}

	// jsonRaws carries the original payload bytes when every publication in
	// the batch is a valid JSON object: JSON-encoding subscribers get them
	// spliced into the frame verbatim instead of a
	// json.Unmarshal→structpb→protojson round trip, which loses integer
	// precision beyond 2^53 (float64) and key order. All-or-nothing on
	// purpose: a mixed batch cannot splice per message without paying the
	// round trip for the rest anyway, and the whole-batch protojson path
	// stays correct for every payload kind. Non-object JSON (arrays,
	// scalars) cannot be represented by structpb and would degrade to text
	// regardless.
	var jsonRaws [][]byte
	if len(framePubs) == 1 {
		pub := framePubs[0]
		if pub.Kind == PayloadKindJSON && isJSONObject(pub.Payload) {
			jsonRaws = [][]byte{bytes.TrimSpace(pub.Payload)}
		}
	} else {
		candidates := make([][]byte, len(framePubs))
		for i, pub := range framePubs {
			if pub.Kind != PayloadKindJSON || !isJSONObject(pub.Payload) {
				candidates = nil
				break
			}
			candidates[i] = bytes.TrimSpace(pub.Payload)
		}
		jsonRaws = candidates
	}
	// jsonPlaceholders stand in for the payloads while the JSON frame is
	// marshaled, so protojson emits one empty-Struct splice point per
	// message. Each keeps its publication's ContentType: the spliced raw
	// bytes replace only the data site, the content type renders as-is.
	jsonPlaceholders := make([]*sharedv2.Payload, len(framePubs))
	for i, pub := range framePubs {
		jsonPlaceholders[i] = &sharedv2.Payload{
			ContentType: pub.ContentType,
			Data:        &sharedv2.Payload_Json{Json: &structpb.Struct{}},
		}
	}

	frames := make(map[Marshaler][]byte, len(marshalers))
	marshalErrs := make(map[Marshaler]error, len(marshalers))
	for _, m := range marshalers {
		buf := getBuffer()
		var b []byte
		var err error
		spliced := false
		if jsonRaws != nil && m.IsJSONWire() {
			// Swap in the empty-Struct placeholders so protojson emits the
			// splice points, then graft the raw payload bytes in. The loop
			// is sequential: the swap is restored before the next encoding
			// marshals, and sendFrameAsync's re-marshal fallback always sees the
			// real payloads.
			for i, msg := range msgs {
				msg.Payload = jsonPlaceholders[i]
			}
			b, err = m.MarshalAppend((*buf)[:0], out)
			for i, msg := range msgs {
				msg.Payload = realPayloads[i]
			}
			if err == nil {
				var ok bool
				b, ok = spliceRawJSONPayloads(b, jsonRaws)
				if ok {
					// spliceRawJSONPayloads returns a fresh slice, so the
					// pooled buffer needs no copy below.
					spliced = true
				} else {
					// Defensive: a placeholder did not render (a protojson
					// behavior change would be the only cause). Re-marshal
					// with the real payloads and take the copying path —
					// the placeholder frame carries empty objects and must
					// not reach subscribers, and its bytes alias the pooled
					// buffer.
					b, err = m.MarshalAppend((*buf)[:0], out)
				}
			}
		} else {
			b, err = m.MarshalAppend((*buf)[:0], out)
		}
		if err != nil {
			putBuffer(buf)
			marshalErrs[m] = err
			continue
		}
		// The frame bytes are written asynchronously by each session's writer
		// goroutine, so they must outlive the pooled buffer: copy once per
		// encoding, then share the copy across that encoding's subscribers.
		if spliced {
			frames[m] = b
		} else {
			frames[m] = append([]byte(nil), b...)
		}
		putBuffer(buf)
	}
	return frames, marshalErrs, out
}

// isJSONObject reports whether data holds a valid JSON object. It decides
// whether a JSON-kind payload may pass through to JSON frames verbatim:
// protojson renders the Payload json oneof (a structpb.Struct) as a JSON
// object, so only objects can be spliced without changing the wire shape.
func isJSONObject(data []byte) bool {
	trimmed := bytes.TrimSpace(data)
	return len(trimmed) > 0 && trimmed[0] == '{' && json.Valid(trimmed)
}

// jsonPayloadSplicePoint is the exact protojson rendering of an empty Struct
// in the Payload json oneof field. protojson escapes quotes inside string
// values, so this byte sequence can only occur at the payload site.
const jsonPayloadSplicePoint = `"json":{}`

// spliceRawJSONPayload replaces the empty-Struct placeholder in frame with
// the raw payload bytes, returning a fresh slice. ok is false when the
// placeholder is missing (defensive): the caller must then re-marshal with
// the real payload instead of using the returned frame, whose bytes alias
// the caller's buffer and carry an empty object at the payload site.
func spliceRawJSONPayload(frame, raw []byte) ([]byte, bool) {
	return spliceRawJSONPayloads(frame, [][]byte{raw})
}

// spliceRawJSONPayloads replaces each empty-Struct placeholder in frame with
// the corresponding raw payload bytes, in message order, returning a fresh
// slice. ok is false when any placeholder is missing — the frame must then
// be re-marshaled with the real payloads (defensive; a protojson behavior
// change would be the only cause). Each search resumes after the previously
// inserted raw bytes: a spliced JSON object may itself contain the literal
// splice-point sequence (a nested "json" key), which must never be
// mistaken for the next placeholder.
func spliceRawJSONPayloads(frame []byte, raws [][]byte) ([]byte, bool) {
	point := []byte(jsonPayloadSplicePoint)
	out := frame
	pos := 0
	for _, raw := range raws {
		i := bytes.Index(out[pos:], point)
		if i < 0 {
			return nil, false
		}
		i += pos
		// `"json":` is kept from the placeholder; only the `{}` is replaced.
		next := make([]byte, 0, len(out)+len(raw)-2)
		next = append(next, out[:i+len(point)-2]...)
		next = append(next, raw...)
		next = append(next, out[i+len(point):]...)
		out = next
		pos = i + len(point) - 2 + len(raw)
	}
	return out, true
}

// MergeMaxWrittenOffset advances the recorded Max Written checkpoint of one
// exact (channel, session) subscription to offset when offset is higher than
// the current value (B1 §7.2). It is the single hub-projection entry shared
// by the session writer's backfill (S1M-17: after a confirmed transport
// write), the recovery-replay checkpoint merge and the new-owner resume
// seed. The guards keep it a pure projection update: only exact channels
// (wildcard patterns are not channels and never carry per-channel
// checkpoints), only positive offsets (transient publications carry 0),
// max-guarded so concurrent deliveries can never regress the record, and it
// never creates a subscription — an already-removed (channel, session) pair
// is a no-op. It sends nothing and never touches wildcard subscriptions.
func (h *Hub) MergeMaxWrittenOffset(ch string, c *Session, offset uint64) {
	if c == nil || offset == 0 || topics.IsWildcard(ch) {
		return
	}
	shard := h.subShards[index(ch, numHubShards)]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	subs, ok := shard.subs[ch]
	if !ok {
		return
	}
	uid := c.SessionID()
	sub, ok := subs[uid]
	if !ok {
		// The subscription was removed between the write and this merge
		// (unsubscribe/close): nothing to record, nothing to create.
		return
	}
	if sub.DeliveredOffset < offset {
		sub.DeliveredOffset = offset
		subs[uid] = sub
	}
}

// RemoveSession removes a session from the sessions map and connShards.
func (h *Hub) RemoveSession(sessionID string) {
	h.RemoveSessionIfMatches(sessionID, nil)
}

// RemoveSessionIfMatches removes a session from the session index and
// connShards only when the registered client is the given client (nil matches
// any client). On close this prevents a failed or stale connection from
// evicting a session that a newer client has taken over or is resuming. It
// returns true when the session was removed.
func (h *Hub) RemoveSessionIfMatches(sessionID string, c *Session) bool {
	// Lock order (S1M-04): index shard first, then the connShard — mirrors
	// Add, so registration and removal are atomic against LookupSession.
	shard := h.sessionShards[index(sessionID, numHubShards)]
	shard.mu.Lock()
	defer shard.mu.Unlock()

	// Get the client session to find the user ID before deleting
	session, ok := shard.sessions[sessionID]
	if !ok {
		return false
	}
	if c != nil && session != c {
		return false
	}
	delete(shard.sessions, sessionID)

	// Also remove from connShards
	userKey := sessionUserKey(session)
	h.connShards[index(userKey, numHubShards)].remove(sessionID)
	return true
}

// GetSubscribers returns a copy of all subscribers for a given channel.
func (h *Hub) GetSubscribers(ch string) []*Session {
	shard := h.subShards[index(ch, numHubShards)]
	shard.mu.RLock()
	defer shard.mu.RUnlock()

	subscribers, ok := shard.subs[ch]
	if !ok {
		return nil
	}

	result := make([]*Session, 0, len(subscribers))
	for _, sub := range subscribers {
		result = append(result, sub.Session)
	}
	return result
}

// mergeMatchingSubscribers collects the sessions covered by ch — subscribed
// exactly (the channel's subShard) or via a matching wildcard pattern
// (matcher lookup) — deduplicated by session ID: a client subscribed both
// ways must receive the publication only once, with a single message ID.
func (h *Hub) mergeMatchingSubscribers(ch string) map[string]*Session {
	matched := make(map[string]*Session)
	for _, client := range h.GetSubscribers(ch) {
		matched[client.SessionID()] = client
	}
	for _, candidate := range h.matcher.Lookup(ch) {
		sub, ok := candidate.(Subscriber)
		if !ok || sub.Session == nil {
			continue
		}
		matched[sub.Session.SessionID()] = sub.Session
	}
	return matched
}

// NumMatchingSubscribers counts the sessions a publication on ch would reach:
// exact subscribers plus matching wildcard subscribers, deduplicated (the
// real fan-out set). NumSubscribers only reads the exact map — the batching
// threshold checked against it kept wildcard-heavy large channels permanently
// below the threshold and forever unbatched (P1-6③).
func (h *Hub) NumMatchingSubscribers(ch string) int {
	return len(h.mergeMatchingSubscribers(ch))
}

// hasWildcardSubs reports whether any wildcard pattern subscription is
// currently registered. The O(1) batching-threshold gate consults it on
// every call: wildcard subscriptions come and go at runtime, so the choice
// of counting path must be dynamic, never fixed at construction.
func (h *Hub) hasWildcardSubs() bool {
	h.wcSubsMu.Lock()
	defer h.wcSubsMu.Unlock()
	return len(h.wcSubs) > 0
}

// NumSubscribersForBatching returns the subscriber count the batching
// threshold (BatchingSettings.MinSubscribers) is compared against on every
// persistent publication (S1M-17, design §3.4). While the hub holds no
// wildcard subscription, no pattern can cover ch, so the exact-map count
// (NumSubscribers, O(1)) is identical to the real fan-out set and the
// per-delivery check skips the exact-map sweep plus matcher lookup of
// NumMatchingSubscribers. With any wildcard subscription present it falls
// back to NumMatchingSubscribers so the count keeps reflecting every session
// the publication would reach (P1-6③). Adding or removing a wildcard
// subscription switches the path on the next call.
func (h *Hub) NumSubscribersForBatching(ch string) int {
	if h.hasWildcardSubs() {
		return h.NumMatchingSubscribers(ch)
	}
	return h.NumSubscribers(ch)
}

// GetMatchingSubscribers returns exact and wildcard subscribers that match the given channel.
func (h *Hub) GetMatchingSubscribers(ch string) []*Session {
	matched := h.mergeMatchingSubscribers(ch)
	result := make([]*Session, 0, len(matched))
	for _, client := range matched {
		result = append(result, client)
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].SessionID() < result[j].SessionID()
	})
	return result
}

// presenceRecipient couples a subscriber client with its subscription's
// ephemeral flag. GetMatchingSubscribers loses the flag, so the presence
// delivery path collects recipients here instead.
type PresenceRecipient struct {
	Client    *Session
	Ephemeral bool
}

// presenceRecipients returns the clients covered by ch — subscribed exactly
// (read from the channel's subShard) or via a matching wildcard pattern
// (matcher lookup) — deduplicated by session ID, together with each
// subscription's ephemeral flag. It deliberately does not use
// mergeMatchingSubscribers: the ephemeral flag must survive the merge (an
// ephemeral exact sub must not hide a tracked wildcard, or the reverse), so
// the accumulation keeps a per-subscription value instead of a session.
func (h *Hub) PresenceRecipients(ch string) []PresenceRecipient {
	recipients := make(map[string]PresenceRecipient)
	add := func(client *Session, ephemeral bool) {
		if client == nil {
			return
		}
		sid := client.SessionID()
		if existing, ok := recipients[sid]; ok {
			// A session covered by any non-ephemeral subscription must
			// receive events. An ephemeral exact sub must not hide a
			// tracked wildcard (or the reverse).
			if existing.Ephemeral && !ephemeral {
				recipients[sid] = PresenceRecipient{Client: client, Ephemeral: false}
			}
			return
		}
		recipients[sid] = PresenceRecipient{Client: client, Ephemeral: ephemeral}
	}

	shard := h.subShards[index(ch, numHubShards)]
	shard.mu.RLock()
	if subs, ok := shard.subs[ch]; ok {
		for _, sub := range subs {
			add(sub.Session, sub.Ephemeral)
		}
	}
	shard.mu.RUnlock()

	for _, candidate := range h.matcher.Lookup(ch) {
		sub, ok := candidate.(Subscriber)
		if !ok {
			continue
		}
		add(sub.Session, sub.Ephemeral)
	}

	result := make([]PresenceRecipient, 0, len(recipients))
	for _, r := range recipients {
		result = append(result, r)
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Client.SessionID() < result[j].Client.SessionID()
	})
	return result
}

// LookupSubscriber returns the current subscriber record for a client/channel pair.
func (h *Hub) LookupSubscriber(ch string, c *Session) (Subscriber, bool) {
	if topics.IsWildcard(ch) {
		h.wcSubsMu.Lock()
		defer h.wcSubsMu.Unlock()
		topicSub, ok := h.wcSubs[c.SessionID()+":"+ch]
		if !ok {
			return Subscriber{}, false
		}
		sub, ok := topicSub.Subscriber.(Subscriber)
		return sub, ok
	}

	shard := h.subShards[index(ch, numHubShards)]
	shard.mu.RLock()
	defer shard.mu.RUnlock()

	subscribers, ok := shard.subs[ch]
	if !ok {
		return Subscriber{}, false
	}
	sub, ok := subscribers[c.SessionID()]
	return sub, ok
}

// LookupSession returns a client session by session ID.
// Returns nil if session not found.
func (h *Hub) LookupSession(sessionID string) *Session {
	shard := h.sessionShards[index(sessionID, numHubShards)]
	shard.mu.RLock()
	defer shard.mu.RUnlock()
	return shard.sessions[sessionID]
}

// SessionsByUser returns a copy of all local client sessions registered under
// (namespace, userID), sorted by session ID. An empty userID always returns an
// empty slice even when the per-user registry contains anonymous connections
// under the empty key: anonymous sessions are never addressable by the
// user-based admin API.
func (h *Hub) SessionsByUser(namespace, userID string) []*Session {
	if userID == "" {
		return nil
	}
	key := userKey(namespace, userID)
	shard := h.connShards[index(key, numHubShards)]
	shard.mu.RLock()
	defer shard.mu.RUnlock()

	sessionIDs, ok := shard.users[key]
	if !ok {
		return nil
	}
	result := make([]*Session, 0, len(sessionIDs))
	for sessionID := range sessionIDs {
		if client, ok := shard.clients[sessionID]; ok {
			result = append(result, client)
		}
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].SessionID() < result[j].SessionID()
	})
	return result
}

// sessionsSnapshot returns every session in the session index, aggregating
// one shard at a time (S1M-04): no global lock exists anymore, and holding
// one shard's read lock never nests inside another shard's.
func (h *Hub) sessionsSnapshot() []*Session {
	sessions := make([]*Session, 0, 64)
	for _, shard := range h.sessionShards {
		shard.mu.RLock()
		for _, c := range shard.sessions {
			sessions = append(sessions, c)
		}
		shard.mu.RUnlock()
	}
	return sessions
}

// Sessions returns a snapshot of hub sessions (ReplaceRules + node_test).
// Moved here from runtime.go with S1M-04: it aggregates over the session
// index shards, so it belongs beside the rest of the index machinery.
func (h *Hub) Sessions() []*Session {
	return h.sessionsSnapshot()
}

// DrainAll sends a disconnect to all connected clients and waits for them to
// close. The per-session closes run on a bounded pool of drainAllWorkers
// goroutines (channel + WaitGroup, S1M-04) instead of one goroutine per
// session; the semantics are unchanged — every session receives the
// disconnect and DrainAll returns only after all closes finished.
func (h *Hub) DrainAll(disconnect Disconnect) {
	sessions := h.sessionsSnapshot()

	var wg sync.WaitGroup
	sem := make(chan struct{}, drainAllWorkers)
	for _, c := range sessions {
		sem <- struct{}{}
		wg.Add(1)
		go func(c *Session) {
			defer func() {
				<-sem
				wg.Done()
			}()
			_ = c.Close(disconnect)
		}(c)
	}
	wg.Wait()
}

// ChannelInfo holds channel name and subscriber count for admin queries.
type ChannelInfo struct {
	Name        string
	Subscribers int
}

// GetActiveChannels returns all channels with at least one subscriber, along
// with subscriber counts. Wildcard patterns are not channels (a subscription
// to "chat.*" subscribes the matcher, not a channel), so they are neither
// listed nor counted; the exact-channel counts are already unique per session
// because each shard keys subscribers by session ID.
func (h *Hub) GetActiveChannels() []ChannelInfo {
	counts := make(map[string]int)
	for i := 0; i < numHubShards; i++ {
		shard := h.subShards[i]
		shard.mu.RLock()
		for ch, subs := range shard.subs {
			if len(subs) > 0 {
				counts[ch] = len(subs)
			}
		}
		shard.mu.RUnlock()
	}

	result := make([]ChannelInfo, 0, len(counts))
	for ch, count := range counts {
		if count <= 0 {
			continue
		}
		result = append(result, ChannelInfo{Name: ch, Subscribers: count})
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Name < result[j].Name
	})
	return result
}

// PrepareSessionUser atomically moves a session's connShard registration to a
// new (namespace, user) identity, enforcing maxConnsPerUser for the target.
// It backs the cross-user local resume: the limit check and the migration run
// under the shard lock(s) (matching addWithLimit) so a concurrent AddClient
// cannot claim the last slot in between (TOCTOU fix). The session index is
// untouched: the session pointer stays stable. A same-key call is a no-op.
// On failure nothing is mutated, so the old session stays fully Attached.
//
// S1M-04: the former global hub mutex is gone, so the two-shard path locks
// both connShards in ascending index order — two concurrent migrations in
// opposite directions then serialize instead of deadlocking, and a concurrent
// Add (which holds an index shard first) cannot close a cycle because this
// path never acquires an index shard.
func (h *Hub) PrepareSessionUser(sessionID string, c *Session, newNamespace, newUser string) error {
	oldUser := sessionUserKey(c)
	newUserKey := userKey(newNamespace, newUser)
	if oldUser == newUserKey {
		return nil
	}
	oldIdx := index(oldUser, numHubShards)
	newIdx := index(newUserKey, numHubShards)
	if oldIdx == newIdx {
		shard := h.connShards[oldIdx]
		shard.mu.Lock()
		defer shard.mu.Unlock()
		if h.maxConnsPerUser > 0 && len(shard.users[newUserKey]) >= h.maxConnsPerUser {
			return DisconnectConnectionLimit
		}
		if users, ok := shard.users[oldUser]; ok {
			delete(users, sessionID)
			if len(users) == 0 {
				delete(shard.users, oldUser)
			}
		}
		shard.clients[sessionID] = c
		if _, ok := shard.users[newUserKey]; !ok {
			shard.users[newUserKey] = make(map[string]struct{})
		}
		shard.users[newUserKey][sessionID] = struct{}{}
		return nil
	}

	// Different shards: lock both in ascending index order, check the target
	// limit, then move the entry — the whole migration stays atomic against
	// concurrent Add / Remove on either shard.
	oldShard := h.connShards[oldIdx]
	newShard := h.connShards[newIdx]
	first, second := oldShard, newShard
	if newIdx < oldIdx {
		first, second = newShard, oldShard
	}
	first.mu.Lock()
	defer first.mu.Unlock()
	second.mu.Lock()
	defer second.mu.Unlock()

	if h.maxConnsPerUser > 0 && len(newShard.users[newUserKey]) >= h.maxConnsPerUser {
		return DisconnectConnectionLimit
	}
	delete(oldShard.clients, sessionID)
	if users, ok := oldShard.users[oldUser]; ok {
		delete(users, sessionID)
		if len(users) == 0 {
			delete(oldShard.users, oldUser)
		}
	}
	newShard.clients[sessionID] = c
	if _, ok := newShard.users[newUserKey]; !ok {
		newShard.users[newUserKey] = make(map[string]struct{})
	}
	newShard.users[newUserKey][sessionID] = struct{}{}
	return nil
}
