package serverapi

import (
	"context"
	"errors"
	"sort"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/deeplooplabs/messageloop/internal/authz"
	"github.com/deeplooplabs/messageloop/internal/log"
	"github.com/deeplooplabs/messageloop/internal/runtime"
	"github.com/deeplooplabs/messageloop/internal/stream"
	"github.com/deeplooplabs/messageloop/internal/survey"
	"github.com/deeplooplabs/messageloop/internal/wire"
	"github.com/deeplooplabs/messageloop/pkg/topics"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	serverv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/server/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

type apiServiceHandler struct {
	serverv2.UnimplementedAPIServiceServer
	node runtime.ServerAPIRuntime
}

func NewAPIServiceHandler(node runtime.ServerAPIRuntime) serverv2.APIServiceServer {
	return &apiServiceHandler{node: node}
}

// Every RPC method body starts with its scope wrapper (internal/serverapi/scope.go,
// design §2.4): capability table + channel grammar gate + namespace matrix
// rewrite. After the wrapper returns nil error the request context carries a
// verified identity and the request holds only in-scope targets — the
// handlers below are scope-free.

// TargetResult failure codes (PRR-07 per-target results). The shared.v2
// Error.code table is the single well-known set, so the mappings reuse it:
// BAD_REQUEST for request data that cannot be used (payload encode failure)
// or a target reference that does not resolve (session not found / erased),
// PERMISSION_DENIED for ACL refusals, NAMESPACE_MISMATCH for a scoped
// identity naming a channel outside its namespace scope, POLICY_DENIED for a
// channel policy refusing add_history, and INTERNAL_ERROR for broker or
// delivery failures on otherwise valid targets. Error messages are fixed
// text (D8): the raw error stays in the server log.
func publishTargetError(code, typ, message string) *sharedv2.Error {
	return &sharedv2.Error{Code: code, Type: typ, Message: message}
}

func (h *apiServiceHandler) Publish(ctx context.Context, req *serverv2.PublishRequest) (*serverv2.PublishResponse, error) {
	scope, err := h.scopePublish(ctx, req)
	if err != nil {
		return nil, err
	}
	log.InfoContext(ctx, "server side API Publish", "request_id", req.RequestId)

	// Empty user IDs inside destination.users are a client error: reject the
	// whole request before any scanning happens (anonymous connections are
	// never addressable by the user-based API). A user expansion also needs a
	// namespace: sessions are scoped per namespace.
	for _, pub := range req.Publications {
		dest := pub.GetDestination()
		for _, userID := range dest.GetUsers() {
			if userID == "" {
				return nil, status.Errorf(codes.InvalidArgument, "destination.users must not contain an empty user_id (publication %q)", pub.GetId())
			}
			if dest.GetNamespace() == "" {
				return nil, status.Errorf(codes.InvalidArgument, "destination.namespace is required when destination.users is set (publication %q)", pub.GetId())
			}
		}
	}

	// PRR-07 (P0-8): the response carries one PublicationResult per request
	// publication (in order) and one TargetResult per attempted target, so
	// partial failure is visible per target. The RPC itself fails only when
	// the request is invalid (scope/argument validation above) — an
	// all-targets-failed publication is reported through results, not by
	// failing the call.
	principal := identityFromScope(ctx).Principal()
	response := &serverv2.PublishResponse{
		Results: make([]*serverv2.PublicationResult, 0, len(req.Publications)),
	}
	for i, pub := range req.Publications {
		result := &serverv2.PublicationResult{Id: pub.GetId()}

		// Scope erasures report first, in original list order: removed
		// channels count as failed deliveries, erased sessions take the
		// not-found shape exactly like an unknown session (design §2.4
		// matrix).
		for _, channel := range scope.removedChannelNames(i) {
			result.Targets = append(result.Targets, &serverv2.TargetResult{
				Target: &serverv2.TargetResult_Channel{Channel: channel},
				Error:  publishTargetError("NAMESPACE_MISMATCH", "acl_error", "channel is outside the caller's namespace scope"),
			})
		}
		for _, sessionID := range scope.erasedSessionIDs(i) {
			result.Targets = append(result.Targets, &serverv2.TargetResult{
				Target: &serverv2.TargetResult_SessionId{SessionId: sessionID},
				Error:  publishTargetError("BAD_REQUEST", "request_error", "session not found"),
			})
		}

		// Extract data from Payload, preserving the original oneof variant.
		brokerPub, err := stream.PublicationFromPayloadV2(pub.Id, pub.GetMetadata().GetEntries(), pub.GetPayload())
		if err != nil {
			log.ErrorContext(ctx, "failed to marshal JSON payload", err, "publication_id", pub.Id)
			// The publication's data cannot be encoded, so nothing can be
			// attempted: every named target reports the same request-data
			// failure (user fan-out is skipped — no expansion side effects
			// for an unencodable publication).
			dest := pub.GetDestination()
			for _, sessionID := range dest.GetSessions() {
				result.Targets = append(result.Targets, &serverv2.TargetResult{
					Target: &serverv2.TargetResult_SessionId{SessionId: sessionID},
					Error:  publishTargetError("BAD_REQUEST", "request_error", "invalid payload"),
				})
			}
			for _, channel := range dest.GetChannels() {
				result.Targets = append(result.Targets, &serverv2.TargetResult{
					Target: &serverv2.TargetResult_Channel{Channel: channel},
					Error:  publishTargetError("BAD_REQUEST", "request_error", "invalid payload"),
				})
			}
			response.Results = append(response.Results, result)
			continue
		}

		// Get destination: sessions, channels, and users may be combined;
		// a destination with only users is valid. An empty destination
		// attempts nothing: the result row carries the echoed id and no
		// targets.
		dest := pub.GetDestination()
		if dest == nil || (len(dest.Sessions) == 0 && len(dest.Channels) == 0 && len(dest.Users) == 0) {
			log.WarnContext(ctx, "publication has no destination", "publication_id", pub.Id)
			response.Results = append(response.Results, result)
			continue
		}

		// Session-based publication: explicit sessions unioned (deduplicated)
		// with every user's expanded sessions.
		for _, sessionID := range h.unionSessions(ctx, dest.Sessions, dest.Users, dest.GetNamespace(), "publish") {
			// The Server API wire payload is already shared.v2 — the same shape
			// the client.v2 session consumes, so it passes through directly.
			// PRR-07 (P1-8): direct deliveries carry the publication metadata;
			// channel stays empty (session-directed messages have no channel
			// position — the two Message shapes are a documented difference).
			// PRR-10: direct deliveries carry the server-stamped publish_time;
			// client_info stays empty (the caller is an API key/admin, not a
			// client session).
			msg := &clientpb.Message{
				Channel:     "", // Session-based, no channel
				Id:          pub.Id,
				Payload:     pub.Payload,
				PublishTime: time.Now().UnixMilli(),
				Metadata:    pub.GetMetadata(),
			}

			row := &serverv2.TargetResult{
				Target: &serverv2.TargetResult_SessionId{SessionId: sessionID},
			}
			ok, err := h.node.PublishToSession(ctx, sessionID, msg)
			switch {
			case err != nil:
				log.ErrorContext(ctx, "failed to send to session", err, "session_id", sessionID)
				row.Error = publishTargetError("INTERNAL_ERROR", "server_error", "delivery failed")
			case !ok:
				log.DebugContext(ctx, "session not found, skipping", "session_id", sessionID)
				row.Error = publishTargetError("BAD_REQUEST", "request_error", "session not found")
			}
			result.Targets = append(result.Targets, row)
		}

		// Channel-based publication. add_history/policy routing is the
		// Node contract (PublishForAPI): history-enabled channels write
		// history and report their offset, the rest go transient (success
		// without a position), and add_history onto a history-disabled
		// channel is ErrAddHistoryDenied — nothing is published and the
		// target reports the policy refusal.
		opts := pub.GetOptions()
		addHistory := opts != nil && opts.AddHistory
		for _, channel := range dest.Channels {
			row := &serverv2.TargetResult{
				Target: &serverv2.TargetResult_Channel{Channel: channel},
			}
			if !h.node.APICanPublish(principal, channel) {
				log.WarnContext(ctx, "server API publish denied by ACL rule", "channel", channel)
				row.Error = publishTargetError("PERMISSION_DENIED", "acl_error", "publish denied by ACL rule")
				result.Targets = append(result.Targets, row)
				continue
			}
			offset, err := h.node.PublishForAPI(channel, brokerPub, addHistory)
			switch {
			case errors.Is(err, runtime.ErrAddHistoryDenied):
				log.WarnContext(ctx, "server API add_history denied by channel policy", "channel", channel)
				row.Error = publishTargetError("POLICY_DENIED", "policy_error", "add_history denied by channel policy")
			case err != nil:
				log.ErrorContext(ctx, "failed to publish to channel", err, "channel", channel)
				row.Error = publishTargetError("INTERNAL_ERROR", "server_error", "publish failed")
			case offset > 0:
				// The publication entered channel history: report its
				// position (P0-8). Transient publications succeed without
				// one — no offset exists.
				pos := offset
				row.Position = &sharedv2.Position{StreamEpoch: h.node.StreamEpoch(), Offset: &pos}
			}
			result.Targets = append(result.Targets, row)
		}
		response.Results = append(response.Results, result)
	}
	return response, nil
}

func (h *apiServiceHandler) Survey(ctx context.Context, req *serverv2.SurveyRequest) (*serverv2.SurveyResponse, error) {
	if err := h.scopeSurvey(ctx, req); err != nil {
		return nil, err
	}
	id := identityFromScope(ctx)
	log.InfoContext(ctx, "server side API Survey", "channel", req.Channel, "request_id", req.RequestId)

	// Without survey.bypass_gate the Server API survey runs through the same
	// gates as a client survey: the Survey decision (Effects.Survey +
	// allow_survey / deny_all) and the population cap (PR-KA-A4 §7). With
	// the bit, today's gate-free behavior is preserved. The bit follows the
	// caller's identity (static tokens/insecure hold the node ceiling; keys
	// carry their own clamped bits).
	if id.Caps&authz.CapSurveyBypassGate == 0 {
		if !h.node.APIDecide(id.Principal(), authz.ActionSurvey, req.Channel).Allow {
			return nil, status.Error(codes.PermissionDenied, "survey denied by ACL rule")
		}
		total, err := h.node.CountMatchingSubscribers(ctx, req.Channel)
		if err != nil {
			// D8: the raw broker/cluster error stays in the server log; the
			// RPC maps to a status code with a fixed message.
			log.WarnContext(ctx, "survey subscriber count failed", "channel", req.Channel, "request_id", req.RequestId, "error", err)
			return nil, status.Error(codes.Internal, "survey subscriber count failed")
		}
		if limit := h.node.ChannelPolicy(req.Channel).MaxSurveySubscribers; limit > 0 && total > limit {
			return nil, status.Error(codes.ResourceExhausted, "survey refused: too many subscribers")
		}
	}

	// Clamp the requested timeout exactly like the client survey path
	// (client.go: policy cap with a 5s default, a 10s hard ceiling, and a
	// 100ms floor) so a Server API request cannot pin survey slots for an
	// unbounded time.
	timeout := survey.ClampTimeout(h.node.ChannelPolicy(req.Channel).MaxSurveyTimeout, int64(req.TimeoutMs))
	payload, err := payloadBytes(req.Payload)
	if err != nil {
		log.WarnContext(ctx, "invalid survey payload", "channel", req.Channel, "request_id", req.RequestId, "error", err)
		return nil, status.Error(codes.InvalidArgument, "invalid payload")
	}
	outcome, err := h.node.Survey(ctx, req.Channel, payload, timeout)
	if err != nil {
		log.WarnContext(ctx, "survey execution failed", "channel", req.Channel, "request_id", req.RequestId, "error", err)
		return nil, status.Error(codes.Internal, "survey execution failed")
	}

	// PRR-07 (P1-15): asked reports how many sessions actually received the
	// survey request (local sends + every reachable cluster node's); nodes
	// whose survey failed contribute 0 and keep their empty-session_id
	// failure rows below.
	response := &serverv2.SurveyResponse{
		RequestId: req.RequestId,
		Results:   make([]*serverv2.SurveyResult, 0, len(outcome.Results)),
		Asked:     int32(outcome.Asked),
	}
	for _, result := range outcome.Results {
		item := &serverv2.SurveyResult{SessionId: result.SessionID}
		if len(result.Payload) > 0 {
			item.Payload = &sharedv2.Payload{Data: &sharedv2.Payload_Binary{Binary: result.Payload}}
		}
		metadata := make(map[string]string)
		if result.NodeID != "" {
			metadata["node_id"] = result.NodeID
		}
		if result.IncarnationID != "" {
			metadata["incarnation_id"] = result.IncarnationID
		}
		if len(metadata) > 0 {
			item.Metadata = &sharedv2.Metadata{Entries: metadata}
		}
		if result.Error != nil {
			item.Error = &sharedv2.Error{Code: "SURVEY_FAILED", Message: result.Error.Error()}
		}
		response.Results = append(response.Results, item)
	}

	return response, nil
}

func (h *apiServiceHandler) Disconnect(ctx context.Context, req *serverv2.DisconnectRequest) (*serverv2.DisconnectResponse, error) {
	if err := h.scopeDisconnect(ctx, req); err != nil {
		return nil, err
	}
	log.InfoContext(ctx, "server side API Disconnect", "sessions", req.Sessions, "users", req.Users, "code", req.Code, "reason", req.Reason)

	// PRR-07 (P1-16): the disconnect code is validated before delivery.
	// Valid values: 0 (unspecified), 3000 (normal closure), 3500-3516 —
	// WebSocket close frames carry the code in 16 bits and the wire table
	// ends at 3516. The fixed message never echoes the rejected value.
	if code := req.GetCode(); code != 0 && code != 3000 && (code < 3500 || code > 3516) {
		return nil, status.Error(codes.InvalidArgument, "disconnect code must be unspecified (0), 3000, or within 3500-3516")
	}

	for _, userID := range req.Users {
		if userID == "" {
			return nil, status.Error(codes.InvalidArgument, "users must not contain an empty user_id")
		}
	}
	if len(req.Users) > 0 && req.Namespace == "" {
		return nil, status.Error(codes.InvalidArgument, "namespace is required when users is set")
	}

	results := make(map[string]bool)

	for _, sessionID := range h.unionSessions(ctx, req.Sessions, req.Users, req.Namespace, "disconnect") {
		// Close the client with disconnect reason
		disconnect := protocol.Disconnect{
			Code:   req.Code,
			Reason: req.Reason,
		}

		ok, err := h.node.DisconnectSession(ctx, sessionID, disconnect)
		if err != nil {
			results[sessionID] = false
			log.ErrorContext(ctx, "failed to disconnect session", err)
		} else {
			results[sessionID] = ok
		}
	}

	return &serverv2.DisconnectResponse{Results: results}, nil
}

func (h *apiServiceHandler) Subscribe(ctx context.Context, req *serverv2.SubscribeRequest) (*serverv2.SubscribeResponse, error) {
	scope, err := h.scopeSubscribe(ctx, req)
	if err != nil {
		return nil, err
	}
	// Scope short-circuit: the only addressing target was erased (invisible
	// session and no user left). Synthesize the not-found response here —
	// falling through would hit the "session_id and user_id must not both
	// be empty" InvalidArgument below, breaking the not-found semantics and
	// leaking that the request was special-cased (design §2.4 matrix).
	if scope.shortCircuit {
		results := make(map[string]bool, len(req.GetChannels())+len(scope.erasedChannels))
		for channel := range scope.erasedChannels {
			results[channel] = false
		}
		for _, channel := range req.GetChannels() {
			results[channel] = false
		}
		return &serverv2.SubscribeResponse{Results: results}, nil
	}
	log.InfoContext(ctx, "server side API Subscribe", "session_id", req.SessionId, "user_id", req.UserId, "channels", req.Channels)

	if req.SessionId == "" && req.UserId == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id and user_id must not both be empty")
	}
	if req.UserId != "" && req.Namespace == "" {
		return nil, status.Error(codes.InvalidArgument, "namespace is required when user_id is set")
	}

	sessions := h.unionSessions(ctx, []string{req.SessionId}, []string{req.UserId}, req.Namespace, "subscribe")
	principal := identityFromScope(ctx).Principal()
	results := make(map[string]bool, len(req.Channels)+len(scope.erasedChannels))

	// Out-of-namespace channels were removed by the scope layer: they report
	// false like any other failed subscribe (design §2.4 matrix).
	for channel := range scope.erasedChannels {
		results[channel] = false
	}
	for _, ch := range req.Channels {
		// With multiple sessions (user fan-out), any successful session wins
		// the channel's result: false only when every session failed.
		ok := false
		for _, sessionID := range sessions {
			subscribed, err := h.node.SubscribeSession(ctx, principal, sessionID, ch)
			if err != nil {
				log.ErrorContext(ctx, "failed to subscribe to channel", err, "channel", ch, "session_id", sessionID)
				continue
			}
			if subscribed {
				ok = true
				break
			}
		}
		results[ch] = ok
	}

	return &serverv2.SubscribeResponse{Results: results}, nil
}

func (h *apiServiceHandler) Unsubscribe(ctx context.Context, req *serverv2.UnsubscribeRequest) (*serverv2.UnsubscribeResponse, error) {
	scope, err := h.scopeUnsubscribe(ctx, req)
	if err != nil {
		return nil, err
	}
	// Scope short-circuit, mirroring Subscribe (see there).
	if scope.shortCircuit {
		results := make(map[string]bool, len(req.GetChannels())+len(scope.erasedChannels))
		for channel := range scope.erasedChannels {
			results[channel] = false
		}
		for _, channel := range req.GetChannels() {
			results[channel] = false
		}
		return &serverv2.UnsubscribeResponse{Results: results}, nil
	}
	log.InfoContext(ctx, "server side API Unsubscribe", "session_id", req.SessionId, "user_id", req.UserId, "channels", req.Channels)

	if req.SessionId == "" && req.UserId == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id and user_id must not both be empty")
	}
	if req.UserId != "" && req.Namespace == "" {
		return nil, status.Error(codes.InvalidArgument, "namespace is required when user_id is set")
	}

	sessions := h.unionSessions(ctx, []string{req.SessionId}, []string{req.UserId}, req.Namespace, "unsubscribe")
	principal := identityFromScope(ctx).Principal()
	results := make(map[string]bool, len(req.Channels)+len(scope.erasedChannels))

	for channel := range scope.erasedChannels {
		results[channel] = false
	}
	for _, ch := range req.Channels {
		// With multiple sessions (user fan-out), any successful session wins
		// the channel's result: false only when every session failed.
		ok := false
		for _, sessionID := range sessions {
			unsubscribed, err := h.node.UnsubscribeSession(ctx, principal, sessionID, ch)
			if err != nil {
				log.ErrorContext(ctx, "failed to unsubscribe from channel", err, "channel", ch, "session_id", sessionID)
				continue
			}
			if unsubscribed {
				ok = true
				break
			}
		}
		results[ch] = ok
	}

	return &serverv2.UnsubscribeResponse{Results: results}, nil
}

// unionSessions expands the users list into session IDs for the given
// namespace (via the node's user index plus the local hub) and unions them
// with the explicit session list, deduplicated and sorted for deterministic
// execution order. Empty user IDs must have been rejected by the caller. The
// per-user fan-out metric is observed with the given op label.
func (h *apiServiceHandler) unionSessions(ctx context.Context, explicit []string, users []string, namespace, op string) []string {
	seen := make(map[string]struct{}, len(explicit)+len(users))
	for _, sessionID := range explicit {
		if sessionID == "" {
			continue
		}
		seen[sessionID] = struct{}{}
	}
	for _, userID := range users {
		expanded := h.node.ExpandUserSessions(ctx, namespace, userID)
		h.node.ObserveAPIUserFanout(op, len(expanded))
		for _, sessionID := range expanded {
			seen[sessionID] = struct{}{}
		}
	}
	result := make([]string, 0, len(seen))
	for sessionID := range seen {
		result = append(result, sessionID)
	}
	sort.Strings(result)
	return result
}

func (h *apiServiceHandler) GetPresence(ctx context.Context, req *serverv2.GetPresenceRequest) (*serverv2.GetPresenceResponse, error) {
	if err := h.scopeGetPresence(ctx, req); err != nil {
		return nil, err
	}
	id := identityFromScope(ctx)
	log.InfoContext(ctx, "server side API GetPresence", "channel", req.Channel)

	// The channel must be allowed for the caller's principal (presence.read
	// is already enforced by the scope layer's capability table).
	if !h.node.APIDecide(id.Principal(), authz.ActionPresence, req.Channel).Allow {
		return nil, status.Error(codes.PermissionDenied, "presence denied by ACL rule")
	}

	presenceMap, err := h.node.Presence(ctx, req.Channel)
	if err != nil {
		log.WarnContext(ctx, "presence query failed", "channel", req.Channel, "error", err)
		return nil, status.Error(codes.Internal, "presence query failed")
	}

	clients := make(map[string]*sharedv2.PresenceInfo, len(presenceMap))
	for id, info := range presenceMap {
		clients[id] = &sharedv2.PresenceInfo{
			// SessionId falls back to the legacy client_id key so old
			// Redis records without the new field still report it.
			SessionId: firstNonEmpty(info.SessionID, info.ClientID),
			UserId:    info.UserID,
			// ClientId is the Connect.client_id (device endpoint), not the
			// session ID (D6 semantic fix).
			ClientId:    info.ConnectClientID,
			ConnectedAt: info.ConnectedAt,
			// Data is the member's self-reported custom state (PRR-09);
			// records that never set it carry none.
			Data: info.Data,
		}
	}

	// Occupancy is the channel's total occupancy before any truncation: the
	// truncated-away clients still count (PRR-07, P1-14 — same shape as the
	// client snapshot).
	occupancy := int32(len(clients))
	truncated := false

	// Without presence.large_snapshot the Server API snapshot is truncated to the
	// channel policy cap like the client path; with the bit it stays full
	// (PR-KA-A4 §7). The bit follows the caller's identity. Truncation is
	// reported truthfully through truncated.
	if id.Caps&authz.CapPresenceLargeSnapshot == 0 {
		limit := h.node.PresenceSnapshotLimit(req.Channel)
		if len(clients) > limit {
			keys := make([]string, 0, len(clients))
			for id := range clients {
				keys = append(keys, id)
			}
			sort.Strings(keys)
			for _, id := range keys[limit:] {
				delete(clients, id)
			}
			truncated = true
		}
	}

	return &serverv2.GetPresenceResponse{Clients: clients, Occupancy: occupancy, Truncated: truncated}, nil
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func (h *apiServiceHandler) GetHistory(ctx context.Context, req *serverv2.GetHistoryRequest) (*serverv2.GetHistoryResponse, error) {
	if err := h.scopeGetHistory(ctx, req); err != nil {
		return nil, err
	}
	id := identityFromScope(ctx)
	log.InfoContext(ctx, "server side API GetHistory", "channel", req.Channel, "since", req.Since, "limit", req.Limit, "latest", req.GetLatest())

	// The channel must allow Recover for the caller's principal (history.read
	// is already enforced by the scope layer's capability table): deny_all
	// and transient channels are rejected before the broker is touched.
	if !h.node.APIDecide(id.Principal(), authz.ActionRecover, req.Channel).Allow {
		return nil, status.Error(codes.PermissionDenied, "history denied by ACL rule")
	}

	// PRR-07 §2.2 read modes: latest ignores since entirely (the retained
	// tail window is served as-is, so there is no cursor to epoch-validate);
	// since mode is the resume read below.
	var page *stream.HistoryPage
	var err error
	if req.GetLatest() {
		page, err = h.node.Broker().HistoryLatest(req.Channel, int(req.GetLimit()))
	} else {
		// since is the resume position: nil reads from the head (within limit);
		// an offset-only position resumes from that offset. A non-empty
		// stream_epoch must match the broker's current epoch — a mismatch means
		// the caller's cursor belongs to a previous log generation.
		var sinceOffset uint64
		if since := req.Since; since != nil {
			if epoch := since.GetStreamEpoch(); epoch != "" {
				if current := h.node.StreamEpoch(); current != epoch {
					return nil, status.Error(codes.FailedPrecondition, "stream epoch mismatch: history belongs to a previous log generation")
				}
			}
			sinceOffset = since.GetOffset()
		}
		page, err = h.node.Broker().History(req.Channel, sinceOffset, int(req.GetLimit()))
	}
	if err != nil {
		log.WarnContext(ctx, "history read failed", "channel", req.Channel, "error", err)
		return nil, status.Error(codes.Internal, "history read failed")
	}
	pubs := page.Pubs()

	// HistoryPublication has no id field: Publication.id is the caller's
	// correlation key, echoed in PublicationResult — it never enters the
	// history read surface (D14).
	result := make([]*serverv2.HistoryPublication, 0, len(pubs))
	for _, pub := range pubs {
		var metadata *sharedv2.Metadata
		if len(pub.Metadata) > 0 {
			metadata = &sharedv2.Metadata{Entries: pub.Metadata}
		}
		result = append(result, &serverv2.HistoryPublication{
			Position: &sharedv2.Position{StreamEpoch: pub.Epoch, Offset: &pub.Offset},
			Payload:  pub.PayloadProtoV2(),
			Time:     pub.Time,
			Metadata: metadata,
		})
	}

	resp := &serverv2.GetHistoryResponse{
		Publications: result,
		HasMore:      page.HasMore,
		Gap:          page.Gap,
		GapReason:    gapReasonProto(page.GapReason),
	}
	if !req.GetLatest() {
		// since mode always carries the exact next cursor: the last returned
		// offset + 1, or the requested offset for an empty page (PRR-07
		// §2.2). latest mode leaves it unset — to keep reading forward from
		// a latest page, pass its oldest publication's offset + 1 as since.
		next := page.NextSince
		resp.NextSince = &sharedv2.Position{StreamEpoch: h.node.StreamEpoch(), Offset: &next}
	}
	return resp, nil
}

// gapReasonProto maps the internal HistoryGapReason to the shared.v2
// GapReason for the GetHistory gap fields (same table as the recover path).
func gapReasonProto(reason stream.HistoryGapReason) sharedv2.GapReason {
	switch reason {
	case stream.HistoryGapHeadTrimmed:
		return sharedv2.GapReason_GAP_REASON_HEAD_TRIMMED
	case stream.HistoryGapEmptyExpired:
		return sharedv2.GapReason_GAP_REASON_EMPTY_EXPIRED
	case stream.HistoryGapMiddle:
		return sharedv2.GapReason_GAP_REASON_MIDDLE
	}
	return sharedv2.GapReason_GAP_REASON_NONE
}

func (h *apiServiceHandler) GetChannels(ctx context.Context, req *serverv2.GetChannelsRequest) (*serverv2.GetChannelsResponse, error) {
	if err := h.scopeGetChannels(ctx, req); err != nil {
		return nil, err
	}
	id := identityFromScope(ctx)
	log.InfoContext(ctx, "server side API GetChannels")

	activeChannels, err := h.node.Channels(ctx)
	if err != nil {
		// D8: the raw error stays in the server log; the RPC maps to a fixed
		// status message (PRR-07: the last bare-error leak on this plane).
		log.WarnContext(ctx, "channel listing failed", "error", err)
		return nil, status.Error(codes.Internal, "channel listing failed")
	}
	// Scoped identities only see channels inside their namespace scope;
	// channels that do not parse under the ns:topic grammar are hidden from
	// them too (fail-closed). Global identities see everything.
	filtered := identityIsGlobal(id)
	channels := make([]*serverv2.ChannelInfo, 0, len(activeChannels))
	for _, ch := range activeChannels {
		if !filtered {
			ns, err := topics.NamespaceOf(ch.Name)
			if err != nil || !id.AllowsNamespace(ns) {
				continue
			}
		}
		channels = append(channels, &serverv2.ChannelInfo{
			Name:        ch.Name,
			Subscribers: int32(ch.Subscribers),
		})
	}

	return &serverv2.GetChannelsResponse{Channels: channels}, nil
}

func payloadBytes(payload *sharedv2.Payload) ([]byte, error) {
	pub, err := stream.PublicationFromPayloadV2("", nil, payload)
	if err != nil {
		return nil, err
	}
	return pub.Payload, nil
}
