package session

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/deeplooplabs/messageloop/internal/config"
	"github.com/deeplooplabs/messageloop/internal/log"
	"github.com/deeplooplabs/messageloop/internal/proxy"
	"github.com/deeplooplabs/messageloop/internal/survey"
	"github.com/deeplooplabs/messageloop/internal/wire"
	"github.com/deeplooplabs/messageloop/pkg/topics"
	"github.com/deeplooplabs/messageloop/protocol"
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// NewClient creates a client session bound to a transport connection. The
// returned close func tears down only this connection's attachment, so a
// superseded connection does not kill a resumed session.
//
// S1M-14: the admission gate runs here — before any authentication or
// takeover traffic, and before any Session exists. A rejected connection
// gets the fixed Redirect{SERVER_BUSY} → 3515 → transport-close sequence
// and no Session is built.
func NewClient(ctx context.Context, rt Runtime, t Transport, marshaler Marshaler, opts ...ClientOption) (*Session, ClientCloseFunc, error) {
	ticket, busyRetryAfter, admitted := rt.AdmitConnection()
	if !admitted {
		rejectServerBusyOnTransport(t, marshaler, busyRetryAfter)
		return nil, nil, &ServerBusyError{RetryAfter: busyRetryAfter}
	}
	att := &Attachment{
		Transport: t,
		Marshaler: marshaler,
	}
	client := &Session{
		ctx:                ctx,
		rt:                 rt,
		attachment:         att,
		loopAtt:            att,
		state:              SessionAuthenticating,
		out:                newSendQueue(),
		session:            uuid.NewString(),
		lastActivity:       time.Now(),
		connectedAt:        time.Now(),
		subscribedChannels: make(map[string]struct{}),
		surveyLimiter:      rate.NewLimiter(rate.Limit(1), 1),
	}
	// The connection holds its admission slots from now on; the field is
	// written before the session is shared with any other goroutine.
	client.admissionTicket = ticket
	client.resetOperationContextLocked(ctx)

	// Apply options
	for _, opt := range opts {
		opt(client)
	}
	// The protocol travels with the attachment: Attach overwrites the
	// session protocol from the bound attachment, so the initial one must
	// carry the negotiated value too.
	client.attachment.Protocol = client.protocol

	// Start heartbeat if configured. It is restarted by Attach (a resume
	// replaces both the attachment and the connection context).
	if rt.Heartbeat() != nil {
		rt.Heartbeat().Start(ctx, client)
	}

	// The close func is bound to this connection's attachment: when a local
	// resume replaces the attachment, the read loop of the superseded
	// connection must not tear the session down (it belongs to the resumed
	// session now). The wrapper also releases this connection's admission
	// slots and any resume slot the session still holds: the transport is
	// closing, so the connection is going away whatever the session-level
	// outcome was (S1M-14 backstop — a connect abandoned before Connected,
	// or a resume that failed mid-flight, must not leak its slots).
	return client, func() error {
		err := client.closeFromAttachment(att)
		client.releaseAdmissionSlots()
		client.releaseResumeSlot()
		return err
	}, nil
}

// rejectServerBusyOnTransport renders the S1M-14 reject sequence on a
// transport that has no session yet (design §3.3:418 — the Redirect
// envelope first, then the coded disconnect and the transport close). The
// transport's Close(DisconnectServerBusy) emits the coded Error envelope
// (framing.DisconnectMessage) or the 3515 close frame itself, so the
// two-envelope order is Redirect → Error(3515) → close.
func rejectServerBusyOnTransport(t Transport, marshaler Marshaler, retryAfter time.Duration) {
	send := func(msg *clientpb.OutboundMessage) error {
		frameBytes, err := marshaler.Marshal(msg)
		if err != nil {
			return err
		}
		return t.Write(frameBytes)
	}
	_ = protocol.SendServerBusyRedirect(send, "", retryAfter)
	_ = t.Close(DisconnectServerBusy)
}

// ClientOption is a functional option for Client
type ClientOption func(*Session)

// WithProtocol sets the transport protocol label recorded in ClientInfo.
func WithProtocol(protocol string) ClientOption {
	return func(c *Session) {
		c.protocol = protocol
	}
}

// ClientCloseFunc tears down the attachment the session was created with.
type ClientCloseFunc func() error

// ClientInfo carries immutable identity information about a connected client.
type ClientInfo struct {
	ClientID    string `json:"client_id"`
	SessionID   string `json:"session_id"`
	UserID      string `json:"user_id"`
	Namespace   string `json:"namespace,omitempty"`
	RemoteAddr  string `json:"remote_addr,omitempty"`
	Protocol    string `json:"protocol,omitempty"`
	UserAgent   string `json:"user_agent,omitempty"`
	ConnectedAt int64  `json:"connected_at,omitempty"`
}

func jsonLog(msg proto.Message) string {
	// Best-effort rendering for debug logs: a message protojson cannot
	// encode is logged as an empty string, never propagated to the send path.
	data, _ := ProtoJSONMarshaler.Marshal(msg)
	return string(data)
}

func (c *Session) marshal(msg any) ([]byte, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.attachmentMarshalerLocked().Marshal(msg)
}

// MarkMetricsCharged records that AddClient succeeded, so Close only
// decrements the connection gauge for clients that were actually counted.
// If the client was already closed while AddClient was in flight, the gauge
// increment performed by AddClient is undone immediately instead of drifting.
func (c *Session) MarkMetricsCharged() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == SessionClosed {
		if c.rt.Metrics() != nil {
			// TransportLabel() would re-acquire c.mu (RLock) while this
			// goroutine still holds the write lock. A Go RWMutex is not
			// reentrant, so that call would block forever and leave the
			// session (and its read loop) permanently wedged whenever Close
			// won the race against AddClient. c.protocol is guarded by c.mu,
			// which this goroutine already holds exclusively, so read the
			// field directly and map it to the metric label without locking.
			c.rt.Metrics().ConnectionsTotal.WithLabelValues(MetricsTransportLabel(c.protocol)).Dec()
		}
		return
	}
	c.metricsCharged = true
}

// ClientID returns the client-supplied connection ID from the connect request.
func (c *Session) ClientID() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.client
}

// SessionID returns the server-assigned session ID.
func (c *Session) SessionID() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.session
}

// UserID returns the authenticated user ID, empty before connect.
func (c *Session) UserID() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.user
}

// identitySnapshot returns the session's wire identity as one consistent
// triple. Handlers must use it instead of reading the fields directly: a
// resume rewrites them under c.mu (see finishConnect) while the superseded
// shell's read loop may still be dispatching handlers, so an unlocked read
// races that write.
func (c *Session) identitySnapshot() (clientID, sessionID, userID string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.client, c.session, c.user
}

// Send enqueues an outbound message for delivery on the session's current
// attachment.
func (c *Session) Send(ctx context.Context, msg *clientpb.OutboundMessage) error {
	s := c.canonical()
	return s.enqueue(ctx, msg)
}

// sendFrameAsync is the non-blocking fan-out entry (S1M-17): it enqueues an
// already-marshaled frame and returns as soon as the send queue accepted it —
// the write result is observed by nobody (the session writer backfills the
// frame's channel checkpoint after a successful transport write). The
// broadcast fan-out uses it to serialize a shared publication once per wire
// encoding instead of once per subscriber; frameBytes must stay unchanged
// until the call returns. marshaler is the marshaler frameBytes were
// produced with: if the session's attachment changed to a different encoding
// in the meantime (resume/reattach race), msg is re-marshaled with the
// current encoding — the fan-out must never deliver bytes in the wrong wire
// format. backfillCh/backfillOffset ride the frame for the writer's
// MergeMaxWrittenOffset backfill; a zero offset means no backfill (transient
// publications).
func (c *Session) sendFrameAsync(frameBytes []byte, control bool, marshaler Marshaler, msg *clientpb.OutboundMessage, backfillCh string, backfillOffset uint64) error {
	s := c.canonical()
	for {
		s.mu.RLock()
		current := s.attachmentMarshalerLocked()
		s.mu.RUnlock()
		if current != marshaler {
			// The attachment encoding changed between the fan-out's marshal
			// and this enqueue: re-marshal with the current marshaler and
			// retry the enqueue check (the same retry shape enqueue uses).
			// The queued frame is written asynchronously by the writer
			// goroutine, so the bytes must outlive the pooled buffer: copy
			// before enqueueing.
			buf := getBuffer()
			b, err := current.MarshalAppend((*buf)[:0], msg)
			if err != nil {
				putBuffer(buf)
				return err
			}
			frameBytes = append([]byte(nil), b...)
			putBuffer(buf)
			marshaler = current
		}
		err := s.tryEnqueueBytes(frameBytes, control, marshaler, backfillCh, backfillOffset)
		if !errors.Is(err, errMarshalerChanged) {
			return err
		}
	}
}

// currentMarshaler returns the marshaler of the session's current attachment.
func (c *Session) currentMarshaler() Marshaler {
	s := c.canonical()
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.attachmentMarshalerLocked()
}

// HandleMessage dispatches an inbound message from the client (connect,
// subscribe, publish, RPC, ...) to its handler.
func (c *Session) HandleMessage(ctx context.Context, in *clientpb.InboundMessage) error {
	s := c.canonical()
	s.mu.Lock()
	if s.state == SessionClosed {
		s.mu.Unlock()
		return errors.New("session is closed")
	}
	// Reset activity while holding lock to prevent TOCTOU
	s.lastActivity = time.Now()
	// Any inbound frame answers an outstanding server ping (strategy B): stop
	// the ping deadline so business traffic keeps the connection alive — a
	// pong is not the only valid response.
	if s.pingDeadline != nil {
		s.pingDeadline.Stop()
		s.pingDeadline = nil
	}
	s.mu.Unlock()

	// Serialize the message body lazily: protojson.Marshal is expensive and
	// only needed when debug logging is actually enabled.
	if log.FromContext(ctx).Enabled(ctx, slog.LevelDebug) {
		log.DebugContext(ctx, "handling message", "message", jsonLog(in))
	}

	opCtx, finish, err := s.beginOperation(ctx)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	}
	defer finish()
	ctx = opCtx

	if err := s.handleMessage(ctx, in); err != nil {
		var dis Disconnect
		if errors.As(err, &dis) {
			c.closeFromLoop(dis)
			return nil
		}
		_ = s.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_Error{
				Error: &sharedv2.Error{
					Code:    "INTERNAL_ERROR",
					Type:    "server_error",
					Message: err.Error(),
				},
			}
		}))
		return err
	}
	return nil
}

func (c *Session) handleMessage(ctx context.Context, in *clientpb.InboundMessage) error {
	// Every inbound message except Connect requires an authenticated
	// session. Anonymous mode still authenticates through Connect (it simply
	// has no token), so this cannot reject anonymous clients.
	if _, isConnect := in.Envelope.(*clientpb.InboundMessage_Connect); !isConnect && !c.Authenticated() {
		return DisconnectInvalidToken
	}

	// Central namespace precheck (mechanism gap G1, review #4): every
	// channel-carrying envelope is namespace-scoped here at the single
	// dispatch entry, next to the auth gate above — namespace isolation no
	// longer relies on each handler remembering its check. Handlers keep
	// their own checks as defense in depth; coverage and exemptions are
	// documented on precheckNamespace.
	in, err := c.precheckNamespace(ctx, in)
	if err != nil || in == nil {
		return err
	}

	switch msg := in.Envelope.(type) {
	case *clientpb.InboundMessage_Connect:
		return c.handleConnect(ctx, in, msg.Connect)
	case *clientpb.InboundMessage_Publish:
		return c.handlePublish(ctx, in, msg.Publish)
	case *clientpb.InboundMessage_Subscribe:
		return c.handleSubscribe(ctx, in, msg.Subscribe)
	case *clientpb.InboundMessage_RpcRequest:
		return c.handleRPC(ctx, in, msg.RpcRequest)
	case *clientpb.InboundMessage_Unsubscribe:
		return c.handleUnsubscribe(ctx, in, msg.Unsubscribe)
	case *clientpb.InboundMessage_Ping:
		return c.handlePing(ctx, in, msg.Ping)
	case *clientpb.InboundMessage_Pong:
		return c.handlePong(ctx, in, msg.Pong)
	case *clientpb.InboundMessage_SubRefresh:
		return c.handleSubRefresh(ctx, in, msg.SubRefresh)
	case *clientpb.InboundMessage_SurveyRequest:
		return c.handleSurvey(ctx, in, msg.SurveyRequest)
	case *clientpb.InboundMessage_SurveyReply:
		return c.handleSurveyReply(ctx, in, msg.SurveyReply)
	case *clientpb.InboundMessage_PresenceQuery:
		return c.handlePresenceQuery(ctx, in, msg.PresenceQuery)
	default:
		// Unknown or empty envelope: reject instead of silently dropping.
		return DisconnectBadRequest
	}
}

const (
	SystemMethodAuthenticate = "$authenticate"
)

// --- S1M-19 cell routing (design §3.6) ---

// CellRouting is the session plane's cell routing snapshot (S1M-19): this
// process's cell identity plus the deployment's cell table. The entries are
// config.CellConfig verbatim — the shape config.Validate already checked —
// so cmd/server installs the config values without re-mapping.
//
// The snapshot is process-static (hot reload is a non-goal, design §3.6):
// cmd/server calls SetCellRouting once at startup, before any listener can
// accept a Connect, and it is never mutated afterwards. The session plane
// reads it through an atomic pointer, so the two routing checkpoints in
// handleConnect and the Connected echo see an immutable view without locks.
type CellRouting struct {
	// CellID is this process's cell identity (cluster.cell_id). Empty
	// installs config.DefaultCellID ("default").
	CellID string
	// Cells is cluster.cells. Empty (the zero form, or never installed)
	// disables cell routing entirely: both routing checkpoints pass through
	// and behavior matches the pre-S1M-19 server (the rollback invariant,
	// design §3.6:696).
	Cells []config.CellConfig
}

// cellRoutingState is the installed snapshot: the resolved identity plus the
// entries. Built once by SetCellRouting and never mutated.
type cellRoutingState struct {
	cellID string
	cells  []config.CellConfig
}

// cellRouting holds the process-static routing snapshot. nil (never
// installed) routes nothing; the Connected echo then carries the
// config.DefaultCellID identity.
var cellRouting atomic.Pointer[cellRoutingState]

// SetCellRouting installs the cell routing snapshot (S1M-19). Called once at
// startup, before any transport listener opens. An empty Cells table keeps
// the identity for the Connected echo but leaves both routing checkpoints
// pass-through — the documented rollback invariant.
func SetCellRouting(r CellRouting) {
	cellID := r.CellID
	if strings.TrimSpace(cellID) == "" {
		cellID = config.DefaultCellID
	}
	st := &cellRoutingState{cellID: cellID, cells: make([]config.CellConfig, len(r.Cells))}
	// Copy the entry structs so a later caller-side append/re-slice cannot
	// change routing under a live server; the entries' Namespaces slices are
	// process-static config by contract (installed once, never mutated).
	copy(st.cells, r.Cells)
	cellRouting.Store(st)
}

// routingCellID returns this process's cell identity for the Connected echo
// (S1M-19): the installed snapshot's id, config.DefaultCellID when no
// snapshot was installed (session-plane tests and runtimes without cmd
// wiring).
func routingCellID() string {
	if cr := cellRouting.Load(); cr != nil {
		return cr.cellID
	}
	return config.DefaultCellID
}

// cellForNamespace returns the table entry owning the namespace ns: the
// first entry with a glob matching ns (config.Validate keeps cross-cell
// glob sets disjoint, so the first match is the only one). A namespace no
// entry claims matches nothing — the connect checkpoint then falls through
// to the existing namespace rejection path (design §3.6:393).
func (st *cellRoutingState) cellForNamespace(ns string) (config.CellConfig, bool) {
	for _, entry := range st.cells {
		for _, glob := range entry.Namespaces {
			if config.MatchNamespaceGlob(glob, ns) {
				return entry, true
			}
		}
	}
	return config.CellConfig{}, false
}

// cellByID returns the table entry with the given cell id (S1M-19 resume
// routing, design §3.6:394).
func (st *cellRoutingState) cellByID(id string) (config.CellConfig, bool) {
	for _, entry := range st.cells {
		if entry.CellID == id {
			return entry, true
		}
	}
	return config.CellConfig{}, false
}

func (c *Session) handleConnect(ctx context.Context, in *clientpb.InboundMessage, connect *clientpb.Connect) error {
	c.mu.RLock()
	authenticated := c.authenticated
	closed := c.state == SessionClosed
	c.mu.RUnlock()

	if closed {
		return DisconnectConnectionClosed
	}

	if authenticated {
		return DisconnectBadRequest
	}

	// Version gate (fail-closed): reject any Connect whose version is not
	// generation 2 before staging the client-supplied session ID or touching
	// the authentication path. The Error goes out first so the client sees
	// why it was disconnected, then the transport is closed with 3514.
	if !protocol.GenerationOK(connect.GetVersion()) {
		_ = c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_Error{
				Error: &sharedv2.Error{
					Code:    "VERSION_UNSUPPORTED",
					Type:    "version_error",
					Message: "unsupported protocol version: only generation 2 is accepted",
				},
			}
		}))
		return DisconnectUnsupportedVersion
	}

	// The client-supplied session ID is NOT staged into c.session before
	// authentication (P1-2): every early failure path (no token, proxy
	// error, takeover denial) closes this connection through Close, which
	// forwards s.session to the backend's OnDisconnected — with the staging,
	// any connect-capable client could make the backend believe an
	// arbitrary session id "disconnected". Handlers never read the shell's
	// own identity (HandleMessage routes through canonical()), and the
	// local/remote resume paths carry connect.SessionId explicitly, so the
	// value is adopted only where authentication has already succeeded.
	// The auth proxy is presented the original server-generated session ID.
	originalSessionID := c.session

	// Proxy authentication - check if there's a proxy configured for authentication
	var p proxy.Proxy
	var authUser string
	var authNamespace string
	if connect.Token != "" {
		p = c.rt.FindProxy("", SystemMethodAuthenticate)
		if p == nil && c.rt.RequireAuth() {
			// requireAuth is on but no proxy can verify the token: a non-empty
			// token must not bypass authentication.
			log.WarnContext(ctx, "authentication required but no auth proxy configured for token",
				"session", c.session)
			_ = c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
				out.Envelope = &clientpb.OutboundMessage_Error{
					Error: &sharedv2.Error{
						Code:    "AUTH_REQUIRED",
						Type:    "auth_error",
						Message: "authentication token is required",
					},
				}
			}))
			return DisconnectInvalidToken
		}
	} else if c.rt.RequireAuth() {
		_ = c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_Error{
				Error: &sharedv2.Error{
					Code:    "AUTH_REQUIRED",
					Type:    "auth_error",
					Message: "authentication token is required",
				},
			}
		}))
		return DisconnectInvalidToken
	}
	if p != nil {
		// Copy the attachment under the lock: a concurrent Close may clear
		// it while the connect is in flight. A cleared attachment means the
		// session is closing, so the connect fails with the same code as the
		// closed-session check at the top of this function.
		c.mu.RLock()
		att := c.attachment
		c.mu.RUnlock()
		if att == nil || att.Transport == nil {
			return DisconnectConnectionClosed
		}
		authReq := &proxy.AuthenticateProxyRequest{
			ClientID:   connect.ClientId,
			Token:      connect.Token,
			ClientType: connect.ClientType,
			// The server-generated session ID, never the client-supplied one:
			// an unauthenticated client must not be able to feed an arbitrary
			// session ID to the authentication proxy (P2). The requested
			// session ID is only adopted after authentication succeeds.
			SessionID:  originalSessionID,
			RemoteAddr: att.Transport.RemoteAddr(),
		}
		authResp, err := p.Authenticate(ctx, authReq)
		if err != nil {
			log.WarnContext(ctx, "proxy authentication failed", "error", err)
			_ = c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
				out.Envelope = &clientpb.OutboundMessage_Error{
					Error: &sharedv2.Error{
						Code:    "AUTH_ERROR",
						Type:    "auth_error",
						Message: err.Error(),
					},
				}
			}))
			return DisconnectInvalidToken
		}
		if authResp.Error != nil {
			log.WarnContext(ctx, "proxy authentication returned error", "error", authResp.Error)
			_ = c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
				out.Envelope = &clientpb.OutboundMessage_Error{
					Error: authResp.Error,
				}
			}))
			return DisconnectInvalidToken
		}
		// Store user info from proxy response
		if authResp.UserInfo != nil {
			authUser = authResp.UserInfo.ID
			authNamespace = authResp.UserInfo.Namespace
		}
	}

	// Namespace resolution (fail-closed): the auth proxy's namespace wins,
	// the static server.namespace is the fallback. A require_auth deployment
	// with neither source rejects the connect — a session without a namespace
	// has no channel scope, and silently dropping the scope would open
	// cross-namespace leaks. Anonymous deployments (require_auth=false) are
	// covered by config validation: server.namespace is mandatory there.
	if authNamespace == "" {
		authNamespace = c.rt.ServerNamespace()
	}
	if authNamespace == "" && c.rt.RequireAuth() {
		log.WarnContext(ctx, "connect rejected: no namespace resolved",
			"session", c.session)
		_ = c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_Error{
				Error: namespaceRequiredError(),
			}
		}))
		return DisconnectInvalidToken
	}

	// S1M-19 connect routing (design §3.6:393): with cluster.cells
	// configured, a namespace another cell owns gets Redirect{WRONG_CELL,
	// endpoint} and the 3516 close. The resolved namespace (proxy response or
	// the static server.namespace fallback) is the match key — not a full
	// channel. An unconfigured table, a namespace no entry claims, or a match
	// for this cell falls through to today's path unchanged: the rollback
	// invariant (§3.6:696) for the first two, and the design's "no entry
	// matches → the existing namespace rejection path" (§3.6:393 — today's
	// connect face has no namespace allow-list, so the per-channel session
	// boundary guards stay the rejection path).
	if cr := cellRouting.Load(); cr != nil && len(cr.cells) > 0 && authNamespace != "" {
		if entry, owned := cr.cellForNamespace(authNamespace); owned && entry.CellID != cr.cellID {
			return c.rejectWrongCell(ctx, in, entry, authNamespace)
		}
	}

	// Bind the resolved namespace before the resume paths: the local takeover
	// check and the remote resume both compare it against the session being
	// resumed, and the connection object is discarded on failure anyway.
	c.mu.Lock()
	c.namespace = authNamespace
	c.mu.Unlock()

	// Resumption is only permitted when real authentication happened
	// (require_auth + a verified token via the auth proxy). In anonymous mode
	// a session id cannot be trusted — anyone could guess it — so it is
	// ignored and the connect starts a fresh session. An authenticated proxy
	// response without a user ID violates the auth contract; treating it as
	// resumable would skip the cross-user check below and let anyone knowing
	// a session id take over (and anonymize) that session.
	resumeAllowed := c.rt.RequireAuth() && p != nil && authUser != ""
	if connect.SessionId != "" && !resumeAllowed {
		// Nothing to restore: the client-supplied id never entered c.session
		// (P1-2). The fresh connect below keeps the server-generated id.
		log.WarnContext(ctx, "session takeover rejected: connect not authenticated, ignoring session id",
			"session", c.session, "provided_session", connect.SessionId)
	}

	// Check if this is a resumption attempt. Takeover and state inheritance
	// happen only after a successful authentication, so a failed connect
	// cannot evict or delete the session.
	resumed := false
	resumedLocal := false
	var resumeSnapshot *ClusterSessionSnapshot
	if connect.SessionId != "" && resumeAllowed {
		// S1M-19 resume routing (design §3.6:394), at the top of the resume
		// determination — before any hub lookup or takeover traffic: a
		// resuming client echoes the resumed session's Connected.cell_id in
		// connect.CellId (fresh connects leave it empty). A non-empty echo
		// naming a foreign cell the table knows redirects home. An empty
		// echo, the own cell id, or an id the table does not list falls
		// through to the normal resume flow — the local/remote branches below
		// are untouched, and an unconfigured table passes everything (the
		// rollback invariant).
		if cr := cellRouting.Load(); cr != nil && len(cr.cells) > 0 && connect.CellId != "" && connect.CellId != cr.cellID {
			if entry, known := cr.cellByID(connect.CellId); known {
				return c.rejectWrongCell(ctx, in, entry, authNamespace)
			}
		}

		// Try to find the old session
		existing := c.rt.Hub().LookupSession(connect.SessionId)
		if existing != nil {
			resumed = true
			resumedLocal = true

			// A session is resumed only by its owner: the session id alone is
			// not a cross-user capability (it is visible in presence
			// snapshots), so an authenticated user taking over a session
			// issued to a different user is refused before any state change —
			// the old session stays Attached and this connection is closed.
			if owner := existing.UserID(); owner != "" && owner != authUser {
				log.WarnContext(ctx, "session takeover denied: session belongs to another user",
					"session", connect.SessionId, "user", authUser, "owner", owner)
				return c.disconnectOnConnectError(ctx, DisconnectInvalidToken)
			}
			// The same owner rule for namespaces: a session never leaves its
			// namespace, so a resume that resolved a different one is refused
			// before any state change.
			if ownerNs := existing.Namespace(); ownerNs != "" && authNamespace != "" && ownerNs != authNamespace {
				log.WarnContext(ctx, "session takeover denied: session belongs to another namespace",
					"session", connect.SessionId, "namespace", authNamespace, "owner_namespace", ownerNs)
				return c.disconnectOnConnectError(ctx, DisconnectInvalidToken)
			}
			if existing.UserID() == "" && authUser != "" {
				// Adopting an unauthenticated session under a real identity
				// (defensive: RequireAuth servers never create one) enforces
				// the target user's connection limit before the takeover.
				if err := c.rt.Hub().PrepareSessionUser(connect.SessionId, existing, authNamespace, authUser); err != nil {
					return c.disconnectOnConnectError(ctx, err)
				}
			}

			// The authenticated user wins over the inherited one; the session
			// object is stable, so only the identity fields move (the
			// subscription state already lives on the resumed session).
			existing.mu.Lock()
			existing.user = authUser
			if authNamespace != "" {
				existing.namespace = authNamespace
			}
			existing.ctx = operationParent(ctx)
			if existing.clusterLeaseVersion == 0 {
				existing.clusterLeaseVersion = 1
			} else {
				// Same-node resume bumps the local version; the cluster sync
				// below persists it (A1: same-fence Bind, version +1 is still
				// "this node").
				existing.clusterLeaseVersion++
			}
			existing.mu.Unlock()

			// Local takeover: the execution block lives in the Takeover
			// module (takeover.go) — identity rules and handoff in one place.
			if err := c.takeoverBy(existing); err != nil {
				return c.disconnectOnConnectError(ctx, err)
			}

			// S1M-14: the pending slot ends at the Connected frame, which
			// this call has just put on the wire (finishConnect's Connected
			// Send waits for the writer). The ticket stays on this
			// connection's own session object — it must NOT move to the
			// resumed session: the resumed session's close func belongs to
			// the OLD connection and releases whatever ticket it finds, so
			// an adoption both leaks the old connection's still-held ticket
			// (its handle is overwritten) and frees the new one early. The
			// shell's own close func remains this connection's release
			// point.
			err := existing.finishConnect(ctx, in, connect, resumed, resumedLocal, nil, p, authUser, authNamespace)
			c.releaseAdmissionPending()
			return err
		} else {
			var err error
			resumeSnapshot, resumed, err = c.rt.ResumeRemoteSession(ctx, c, connect.SessionId, authUser)
			if err != nil {
				// S1M-14 fast fail: a busy reject (resume slots exhausted,
				// takeover failure, UNKNOWN takeover outcome) renders the
				// fixed Redirect{SERVER_BUSY} → 3515 sequence instead of a
				// blind-retry disconnect.
				var busy *ServerBusyError
				if errors.As(err, &busy) {
					return c.rejectServerBusy(ctx, in, busy.RetryAfter)
				}
				return c.disconnectOnConnectError(ctx, err)
			}
			// A successful remote resume holds a node-level resume slot that
			// spans until subscription recovery completes (finishConnect);
			// the connection teardown is the backstop release.
			if resumed {
				c.grantResumeSlot()
			}
		}
	}

	// Fresh session with a client-supplied id under a completed
	// authentication: adopt it here, the one point where the id is trusted
	// (P1-2). A remote resume already adopted the id via AdoptIdentity.
	if !resumed && resumeAllowed && connect.SessionId != "" {
		c.mu.Lock()
		c.session = connect.SessionId
		c.mu.Unlock()
	}

	// Bind the initial attachment: from here the session is Attached and the
	// writer goroutine starts draining the queue. The Connected frame is sent
	// by finishConnect once Connect completes (§5: Connected implies
	// Attached). The attachment is read under the lock: a concurrent Close
	// may have cleared it while the connect was in flight.
	if !resumedLocal {
		c.mu.RLock()
		att := c.attachment
		c.mu.RUnlock()
		if att == nil {
			return c.disconnectOnConnectError(ctx, errors.New("attach: session closed during connect"))
		}
		if err := c.Attach(att); err != nil {
			return c.disconnectOnConnectError(ctx, err)
		}
	}

	return c.finishConnect(ctx, in, connect, resumed, resumedLocal, resumeSnapshot, p, authUser, authNamespace)
}

// finishConnect completes a successful Connect on the canonical session: it
// registers the session, processes the requested subscriptions, performs
// recovery and sends the Connected envelope. For a local resume it runs on
// the resumed session object (the new connection's Authenticating session is
// only a shell by then).
func (c *Session) finishConnect(ctx context.Context, in *clientpb.InboundMessage, connect *clientpb.Connect, resumed, resumedLocal bool, resumeSnapshot *ClusterSessionSnapshot, p proxy.Proxy, authUser, authNamespace string) error {
	c.mu.Lock()
	c.authenticated = true
	// The authenticated user wins over the inherited one (matches the
	// pre-resume reordering semantics).
	if authUser != "" {
		c.user = authUser
	}
	// The resolved namespace likewise wins over an inherited empty one; a
	// mismatched resume was already refused before this point.
	if authNamespace != "" {
		c.namespace = authNamespace
	}
	if !resumed {
		c.client = connect.ClientId
	}
	if c.clusterLeaseVersion == 0 {
		c.clusterLeaseVersion = 1
	}
	if limit := c.rt.Limits().MaxPublishesPerSecond; limit > 0 {
		c.publishLimiter = rate.NewLimiter(rate.Limit(limit), limit)
	}
	c.mu.Unlock()

	if !resumed || !resumedLocal {
		if err := c.rt.AddClient(c); err != nil {
			return c.disconnectOnConnectError(ctx, err)
		}
		// Only a client that passed AddClient is counted in ConnectionsTotal;
		// Close decrements the gauge solely for such clients.
		c.MarkMetricsCharged()
	} else if err := c.rt.SyncClusterSessionState(ctx, c); err != nil {
		return c.disconnectOnConnectError(ctx, err)
	}

	var restoreFailures []RestoreFailure
	if resumeSnapshot != nil {
		// Hydrate is per-channel soft-fail (PR-KA-D10 §1.1): a channel that
		// fails to restore is skipped and reported to the client with a
		// RECOVER_FAILED envelope after Connected — the session lives on with
		// the restored subset; there is no saga, no hub/lease/snapshot
		// teardown and no 3502.
		restoreFailures = c.rt.RestoreSessionSubscriptions(ctx, c, resumeSnapshot.Subscriptions)
	}

	// Notify proxy about client connection
	if p != nil {
		connectedReq := &proxy.OnConnectedProxyRequest{
			SessionID: c.session,
			Username:  connect.ClientId,
		}
		_, _ = p.OnConnected(ctx, connectedReq) // Ignore error for notification
	}

	// Process subscriptions and streamed recovery: every recover=true channel
	// is replayed through the shared Replayer after the bare Connected frame.
	subs := connect.Subscriptions
	addedChannels := make([]string, 0, len(subs))
	addedPresence := make([]string, 0, len(subs))

	// Get current broker epoch for recovery validation and Connected.
	currentEpoch := c.rt.StreamEpoch()

	// Ordered recovery union (PR-03): ACL-passed request subscriptions first,
	// then snapshot-only channels from a resumed session. Snapshot-only
	// channels carry a synthetic recover subscription; the server-recorded
	// ChannelOffsets drives the actual cursor.
	recoverySubs := make([]*clientpb.Subscription, 0, len(subs))
	seenRecovery := make(map[string]struct{}, len(subs))

	for _, sub := range subs {
		// Per-channel ACL check. Denied channels get an error envelope and are
		// skipped; the connection stays up.
		if aclErr := c.checkSubscribeACL(ctx, in, sub); aclErr != nil {
			_ = c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
				out.Envelope = &clientpb.OutboundMessage_Error{
					Error: aclErr,
				}
			}))
			continue
		}

		if _, dup := seenRecovery[sub.Channel]; !dup {
			seenRecovery[sub.Channel] = struct{}{}
			recoverySubs = append(recoverySubs, sub)
		}

		alreadySubscribed := c.hasSubscription(sub.Channel)

		// Enforce the per-client subscription limit, counting only channels
		// that would actually be added: duplicates, ACL-denied channels, and
		// channels inherited from a resumed session do not count.
		if limit := c.rt.Limits().MaxSubscriptionsPerClient; limit > 0 && !alreadySubscribed {
			c.mu.RLock()
			currentCount := len(c.subscribedChannels)
			c.mu.RUnlock()
			if currentCount >= limit {
				// Roll back the channels already added in this round so the
				// hub is not left half-registered until close() runs.
				for _, channel := range addedChannels {
					_ = c.rt.RemoveSubscription(channel, c)
				}
				for _, channel := range addedPresence {
					_ = c.rt.Presence().Remove(ctx, channel, c.session)
				}
				return DisconnectChannelLimit
			}
		}

		if err := c.rt.AddSubscription(ctx, sub.Channel, NewSubscriber(c, sub.Ephemeral)); err != nil {
			// Unroutable patterns and malformed topics fail the single
			// channel softly: an error envelope, the channel is skipped (it
			// stays out of Connected.Subscriptions), the channels already
			// added in this Connect stay, and the Connect itself succeeds
			// (A3 §7).
			if errors.Is(err, ErrPatternNotRoutable) || errors.Is(err, topics.ErrBadTopic) {
				log.WarnContext(ctx, "connect initial subscription skipped",
					"channel", sub.Channel, "error", err)
				c.sendSubscribeRequestError(ctx, in, sub.Channel, err)
				continue
			}
			for _, channel := range addedChannels {
				_ = c.rt.RemoveSubscription(channel, c)
			}
			for _, channel := range addedPresence {
				_ = c.rt.Presence().Remove(ctx, channel, c.session)
			}
			return err
		}
		if !alreadySubscribed {
			addedChannels = append(addedChannels, sub.Channel)
			// Presence writers are gated by shouldTrackPresence: wildcard
			// patterns, ephemeral subscriptions and presence=false channels
			// never enter the store and never emit join events, so the
			// addedPresence rollback list only holds tracked channels.
			if c.rt.ShouldTrackPresence(sub.Channel, sub.Ephemeral) {
				addedPresence = append(addedPresence, sub.Channel)
				c.rt.PresenceJoin(ctx, sub.Channel, c)
			}
		}
	}

	// Cross-node resume: channels the snapshot subscribed but this Connect
	// request did not list are recovered too, as synthetic Recover=true
	// entries. The entry classification (ordered union, hydrate-failure
	// exclusion, server-recorded ChannelOffsets as the cursor, missing
	// offset → skip) is the recover module's contract — see
	// SnapshotRecoverySubs in internal/runtime/recover.go.
	if len(seenRecovery) > 0 || resumeSnapshot != nil {
		requested := make([]string, 0, len(seenRecovery))
		for ch := range seenRecovery {
			requested = append(requested, ch)
		}
		failed := make([]string, 0, len(restoreFailures))
		for _, failure := range restoreFailures {
			failed = append(failed, failure.Channel)
		}
		recoverySubs = append(recoverySubs, c.rt.SnapshotRecoverySubs(resumeSnapshot, requested, failed)...)
	}

	// Send the bare Connected first (no publications, no recover results),
	// then the per-channel replay stream (§4.2). Presence snapshots travel as
	// individual presence envelopes right after the Connected frame (v2 has no
	// presence list on Connected).
	if err := c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_Connected{
			Connected: &clientpb.Connected{
				SessionId:     c.SessionID(),
				Resumed:       resumed,
				StreamEpoch:   currentEpoch,
				Subscriptions: c.subscriptionList(),
				AcceptedCaps:  connect.Caps,
				// S1M-19 (design §3.6:399): echo this process's cell identity
				// so the client can carry it back on resume Connects for the
				// cross-cell routing decision. "default" when unconfigured.
				CellId: routingCellID(),
			},
		}
	})); err != nil {
		return err
	}
	// S1M-14: Connected is on the wire — the connection's pending admission
	// slot ends here (design §3.3: the pending window is "handshake complete
	// → Connected sent"). The total slot lives until the connection closes.
	c.releaseAdmissionPending()
	// Report hydrate failures after Connected (PR-KA-D10 §1.1): one top-level
	// RECOVER_FAILED envelope per unrestored snapshot channel, with the
	// channel in metadata, so the client can re-subscribe through the normal
	// top-level error path. A channel the Connect request itself managed to
	// subscribe is no longer failed and is not reported.
	for _, failure := range restoreFailures {
		if c.hasSubscription(failure.Channel) {
			continue
		}
		metadata, metaErr := structpb.NewStruct(map[string]interface{}{"channel": failure.Channel})
		if metaErr != nil {
			continue // unreachable for a string-only map
		}
		_ = c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_Error{
				Error: &sharedv2.Error{
					Code:     "RECOVER_FAILED",
					Type:     "recover_error",
					Message:  fmt.Sprintf("failed to restore subscription to channel %q: %v", failure.Channel, failure.Err),
					Metadata: metadata,
				},
			}
		}))
	}
	for _, snap := range c.presenceSnapshots(ctx) {
		if err := c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_Presence{Presence: snap}
		})); err != nil {
			return err
		}
	}

	// One quota per Connect request shared by every channel in the union,
	// streamed in union order (request channels first, then snapshot-only).
	c.rt.StreamRecoveries(ctx, c, in, recoverySubs, resumeSnapshot, "connect")
	// S1M-14: subscription recovery is complete — the remote resume's
	// node-level concurrency slot (grantResumeSlot) ends here. The
	// connection teardown is the backstop for the failure paths above.
	c.releaseResumeSlot()
	return nil
}

// presenceSnapshots builds the presence snapshots for every channel this
// session is currently subscribed to that is tracked for presence (exact,
// non-ephemeral, presence=true). Snapshot-only entries are omitted entirely
// rather than emitted as empty snapshots.
func (c *Session) presenceSnapshots(ctx context.Context) []*clientpb.PresenceSnapshot {
	var snapshots []*clientpb.PresenceSnapshot
	for _, sub := range c.subscriptionList() {
		ephemeral := false
		if stored, ok := c.rt.Hub().LookupSubscriber(sub.Channel, c); ok {
			ephemeral = stored.Ephemeral
		}
		if !c.rt.ShouldTrackPresence(sub.Channel, ephemeral) {
			continue
		}
		snapshots = append(snapshots, c.rt.PresenceSnapshot(ctx, sub.Channel))
	}
	return snapshots
}

// disconnectOnConnectError converts a non-terminal connect failure into a
// disconnect: a connect that fails mid-way must not leave a half-open
// connection that can neither serve traffic nor re-Connect (a second Connect
// would be rejected as BadRequest). Errors that are already Disconnect are
// returned unchanged so HandleMessage closes the connection with the original
// code (e.g. DisconnectStale for a failed resume claim); any other error
// closes the connection with DisconnectInternal.
func (c *Session) disconnectOnConnectError(ctx context.Context, err error) error {
	var dis Disconnect
	if errors.As(err, &dis) {
		return err
	}
	log.WarnContext(ctx, "connect failed, disconnecting client", "error", err)
	_ = c.Close(DisconnectInternal)
	return err
}

// rejectServerBusy renders the S1M-14 busy reject on a live session (design
// §3.7:418 — the envelopes' order is fixed): the Redirect{SERVER_BUSY,
// retry_after_ms} envelope first, then the caller returns
// DisconnectServerBusy so HandleMessage closes the connection with the
// coded 3515 close (the transport renders it as the Error envelope on
// transports without a close frame). Used for the resume-slot and
// takeover-failure fast fails.
func (c *Session) rejectServerBusy(ctx context.Context, in *clientpb.InboundMessage, retryAfter time.Duration) error {
	log.WarnContext(ctx, "connect rejected: server busy",
		"session", c.SessionID(), "retry_after", retryAfter)
	_ = c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
		out.Envelope = protocol.ServerBusyRedirect("", retryAfter).Envelope
	}))
	return DisconnectServerBusy
}

// rejectWrongCell renders the S1M-19 wrong-cell reject (design §3.6:393-394
// — the envelopes' order is fixed, same discipline as the S1M-14/15
// sequences): the Redirect{WRONG_CELL} envelope first, carrying the owning
// cell's endpoint address for THIS connection's transport (empty when the
// entry configures none — the client then retries its own entry point), then
// the caller returns DisconnectServerDraining so HandleMessage closes the
// connection with the coded 3516 close. Counts
// redirects_sent_total{reason="wrong_cell"} like the drain/server_busy
// family. Used by the connect-routing and resume-routing checkpoints.
func (c *Session) rejectWrongCell(ctx context.Context, in *clientpb.InboundMessage, entry config.CellConfig, namespace string) error {
	// The protocol label is immutable between construction and Attach (the
	// checkpoint only runs before either), but it is session state — read it
	// under the same lock TransportLabel uses.
	c.mu.RLock()
	protocolLabel := c.protocol
	c.mu.RUnlock()
	endpoint := entry.Endpoints.EndpointForProtocol(protocolLabel)
	log.WarnContext(ctx, "connect rejected: namespace belongs to another cell",
		"session", c.SessionID(), "namespace", namespace,
		"owner_cell", entry.CellID, "protocol", protocolLabel, "endpoint", endpoint)
	if m := c.rt.Metrics(); m != nil {
		m.RedirectsSent.WithLabelValues("wrong_cell").Inc()
	}
	_ = c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
		out.Envelope = protocol.WrongCellRedirect("", endpoint).Envelope
	}))
	return protocol.DisconnectServerDraining
}

// takeAdmissionTicket removes and returns the connection's admission
// ticket (S1M-14) so it can move to the resumed session during a local
// takeover; the returned ticket is zero-valued when none is held.
func (c *Session) takeAdmissionTicket() ConnectionTicket {
	c.mu.Lock()
	ticket := c.admissionTicket
	c.admissionTicket = ConnectionTicket{}
	c.mu.Unlock()
	return ticket
}

// releaseAdmissionPending drops the connection's pending admission slot
// once the Connected frame is sent (S1M-14).
func (c *Session) releaseAdmissionPending() {
	c.mu.RLock()
	ticket := c.admissionTicket
	c.mu.RUnlock()
	ticket.ReleaseAdmissionPending()
}

// releaseAdmissionSlots drops every admission slot the connection holds
// (S1M-14). The connection's close func calls it as the backstop release.
func (c *Session) releaseAdmissionSlots() {
	c.takeAdmissionTicket().ReleaseAdmission()
}

// grantResumeSlot records that this session's remote resume acquired a
// node-level resume concurrency slot (S1M-14).
func (c *Session) grantResumeSlot() {
	c.mu.Lock()
	c.resumeSlotHeld = true
	c.mu.Unlock()
}

// releaseResumeSlot returns the node-level resume concurrency slot once
// subscription recovery completed (or from the connection-teardown
// backstop). Idempotent: only the first call reaches the runtime.
func (c *Session) releaseResumeSlot() {
	c.mu.Lock()
	held := c.resumeSlotHeld
	c.resumeSlotHeld = false
	c.mu.Unlock()
	if held && c.rt != nil {
		c.rt.ReleaseResumeSlot()
	}
}

// sendSubscribeRequestError sends a top-level request error envelope for a
// channel that could not be subscribed (unroutable pattern / bad topic). The
// connection stays up and every other channel is unaffected (A3 §7).
func (c *Session) sendSubscribeRequestError(ctx context.Context, in *clientpb.InboundMessage, channel string, err error) {
	code := "BAD_REQUEST"
	if errors.Is(err, ErrPatternNotRoutable) {
		code = "PATTERN_NOT_ROUTABLE"
	}
	_ = c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_Error{
			Error: &sharedv2.Error{
				Code:    code,
				Type:    "request_error",
				Message: fmt.Sprintf("cannot subscribe to channel %q: %v", channel, err),
			},
		}
	}))
}

// sendRequestError sends a top-level BAD_REQUEST envelope for a malformed
// client frame (e.g. a missing required field) and keeps the connection up:
// a client mistake is a request error, not a server fault.
func (c *Session) sendRequestError(ctx context.Context, in *clientpb.InboundMessage, message string) error {
	return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_Error{
			Error: &sharedv2.Error{
				Code:    "BAD_REQUEST",
				Type:    "request_error",
				Message: message,
			},
		}
	}))
}

// checkSubscribeACL evaluates one subscription through the namespace guard,
// the Authorizer and the proxy (PR-KA-A4 §8.1) and returns the error envelope
// to send to the client, or nil when the subscription is allowed. Order:
// namespace scope, routability, static Decide, then the proxy — a proxy
// approval must never bypass a static deny.
func (c *Session) checkSubscribeACL(ctx context.Context, in *clientpb.InboundMessage, ch *clientpb.Subscription) *sharedv2.Error {
	// Identity under the lock: a resume may rewrite it while this handler
	// still runs on the superseded shell's read loop.
	_, sessionID, userID := c.identitySnapshot()
	// 0. Namespace scope: the channel must live under the session's namespace
	// (multi-tenant isolation; see checkNamespace).
	if nsErr := c.checkNamespace(ch.Channel); nsErr != nil {
		return nsErr
	}

	// 1. Routability before authorization: the subscription key must compile
	// on the live bus (A3). The same code pair as A3: PATTERN_NOT_ROUTABLE /
	// BAD_REQUEST, and the connection stays up.
	if _, err := CompileInterest(ch.Channel); err != nil {
		code := "BAD_REQUEST"
		if errors.Is(err, ErrPatternNotRoutable) {
			code = "PATTERN_NOT_ROUTABLE"
		}
		return &sharedv2.Error{
			Code:    code,
			Type:    "request_error",
			Message: fmt.Sprintf("cannot subscribe to channel %q: %v", ch.Channel, err),
		}
	}

	// 2. Static authorization: language inclusion against the authorizer
	// rules. This runs before the proxy, so a proxy that allows can never
	// punch a hole in a static deny.
	if dec := c.rt.Authorizer().Decide(c.rt.UserPrincipal(userID), ActionSubscribePattern, ch.Channel); !dec.Allow {
		log.WarnContext(ctx, "ACL denied subscribe", "channel", ch.Channel, "user", userID, "reason", dec.Reason)
		return &sharedv2.Error{
			Code:    "PERMISSION_DENIED",
			Type:    "acl_error",
			Message: "subscribe denied by ACL rule",
		}
	}

	// 3. Proxy: an additional gate asked only when a route matches. The
	// proxy may reject this single request, but its approval does not
	// replace step 2 (no TOCTOU into AllowLang).
	p := c.rt.FindProxy(ch.Channel, "subscribe")
	if p != nil {
		aclReq := &proxy.SubscribeAclProxyRequest{
			Channel:   ch.Channel,
			Token:     ch.Token,
			UserID:    userID,
			SessionID: sessionID,
		}
		aclResp, err := p.SubscribeAcl(ctx, aclReq)
		if err != nil {
			// The raw error stays in the server log only (P1-16): err.Error()
			// can carry the backend's response body (HTTPStatusError embeds
			// up to 4MiB of it), its stack traces or internal endpoints —
			// none of that belongs on the client wire.
			log.WarnContext(ctx, "proxy subscribe ACL check failed", "channel", ch.Channel, "error", err)
			return &sharedv2.Error{
				Code:    "PROXY_ERROR",
				Type:    "proxy_error",
				Message: "the subscribe authorization backend failed to process the request",
			}
		}
		if aclResp.Error != nil {
			log.WarnContext(ctx, "proxy subscribe ACL returned error", "channel", ch.Channel, "error", aclResp.Error)
			return aclResp.Error
		}
	}
	return nil
}

// MakeOutboundMessage builds an outbound reply envelope for an inbound
// request: the reply reuses the request ID so the client can correlate it.
// With a nil request the message gets a fresh UUID (server-initiated push).
func MakeOutboundMessage(in *clientpb.InboundMessage, bodyFunc func(out *clientpb.OutboundMessage)) *clientpb.OutboundMessage {
	var out *clientpb.OutboundMessage
	if in != nil {
		out = &clientpb.OutboundMessage{
			Id:   in.Id,
			Time: uint64(time.Now().UnixMilli()),
		}
	} else {
		out = &clientpb.OutboundMessage{
			Id:   uuid.New().String(),
			Time: uint64(time.Now().UnixMilli()),
		}
	}
	bodyFunc(out)
	return out
}

// ClientInfo returns a snapshot of the session's identity information.
func (c *Session) ClientInfo() *ClientInfo {
	// c.client/c.session/c.user are written under c.mu by handleConnect and
	// the cluster resume path, so they must be read under the same lock.
	// connectedAt is immutable after construction and needs no protection.
	c.mu.RLock()
	info := &ClientInfo{
		ClientID:    c.client,
		SessionID:   c.session,
		UserID:      c.user,
		Namespace:   c.namespace,
		Protocol:    c.protocol,
		ConnectedAt: c.connectedAt.UnixMilli(),
	}
	c.mu.RUnlock()
	c.mu.RLock()
	att := c.attachment
	c.mu.RUnlock()
	if att != nil && att.Transport != nil {
		info.RemoteAddr = att.Transport.RemoteAddr()
	}
	return info
}

// Authenticated reports whether the session completed connect authentication.
func (c *Session) Authenticated() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.authenticated
}

func (c *Session) handleRPC(ctx context.Context, in *clientpb.InboundMessage, rpcReq *clientpb.RpcRequest) error {
	// Extract channel and method from RpcRequest
	channel := rpcReq.Channel
	method := rpcReq.Method

	if channel == "" {
		return c.sendRequestError(ctx, in, "missing channel in RPC request")
	}

	// Namespace scope before proxy routing: the channel participates in the
	// proxy route match, so a cross-namespace channel must never reach a
	// foreign backend.
	if nsErr := c.checkNamespace(channel); nsErr != nil {
		return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_Error{
				Error: nsErr,
			}
		}))
	}

	// Apply RPC timeout from configuration or use default
	rpcTimeout := c.rt.GetRPCTimeout()
	rpcCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()

	// Extract metadata
	var meta map[string]string
	if rpcReq.Metadata != nil {
		meta = rpcReq.Metadata.Entries
	}

	// Check if there's a proxy configured for this channel/method
	clientID, sessionID, userID := c.identitySnapshot()
	proxyReq := &proxy.RPCProxyRequest{
		ID:        in.Id,
		ClientID:  clientID,
		SessionID: sessionID,
		UserID:    userID,
		Channel:   channel,
		Method:    method,
		Payload:   rpcReq.Payload,
		Meta:      meta,
	}

	startTime := time.Now()
	if cause := context.Cause(rpcCtx); isOperationFenced(cause) {
		return cause
	}
	proxyResp, err := c.rt.ProxyRPC(rpcCtx, channel, method, proxyReq)
	duration := time.Since(startTime)

	if c.rt.Metrics() != nil {
		c.rt.Metrics().RPCDuration.Observe(duration.Seconds())
	}

	cause := context.Cause(rpcCtx)
	if errors.Is(err, proxy.ErrNotInvoked) && isOperationFenced(cause) {
		return cause
	}
	if isOperationFenced(cause) {
		if err != nil {
			return fmt.Errorf("%w: %v (proxy error: %v)", ErrRPCResultUnknown, cause, err)
		}
		return fmt.Errorf("%w: %v", ErrRPCResultUnknown, cause)
	}

	if err != nil {
		// Check for timeout error
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(cause, context.DeadlineExceeded) {
			log.WarnContext(ctx, "RPC request timeout",
				"channel", channel,
				"method", method,
				"timeout", rpcTimeout,
				"duration", duration,
			)
			return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
				out.Envelope = &clientpb.OutboundMessage_Error{
					Error: &sharedv2.Error{
						Code:    "RPC_TIMEOUT",
						Type:    "timeout",
						Message: fmt.Sprintf("RPC request timeout after %v", duration),
					},
				}
			}))
		}

		// No proxy configured: soft failure NO_PROXY (PR-KA-A4 §8.3). The
		// request is no longer echoed as an RpcReply.
		if errors.Is(err, proxy.ErrNoProxyFound) {
			return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
				out.Envelope = &clientpb.OutboundMessage_Error{
					Error: &sharedv2.Error{
						Code:    "NO_PROXY",
						Type:    "request_error",
						Message: "no proxy configured for channel/method",
					},
				}
			}))
		}

		// Proxy error - return error to client
		log.WarnContext(ctx, "RPC proxy error",
			"channel", channel,
			"method", method,
			"error", err,
			"duration", duration,
		)
		return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_Error{
				Error: &sharedv2.Error{
					Code: "PROXY_ERROR",
					Type: "proxy_error",
					// Fixed template (P1-16): the raw error — backend response
					// body, stacks, endpoints — stays in the server log above.
					Message: "the RPC backend failed to process the request",
				},
			}
		}))
	}

	// Log successful RPC
	log.DebugContext(ctx, "RPC request completed",
		"channel", channel,
		"method", method,
		"duration", duration,
	)

	return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
		if proxyResp.Error != nil {
			out.Envelope = &clientpb.OutboundMessage_Error{
				Error: proxyResp.Error,
			}
		} else {
			out.Envelope = &clientpb.OutboundMessage_RpcReply{
				RpcReply: &clientpb.RpcReply{
					RequestId: in.Id,
					Payload:   proxyResp.Payload,
					Metadata:  &sharedv2.Metadata{Entries: proxyResp.Meta},
				},
			}
		}
	}))
}

func (c *Session) handlePublish(ctx context.Context, in *clientpb.InboundMessage, publish *clientpb.Publish) error {
	if !c.Authenticated() {
		// An unauthenticated publish is an auth problem, not a stale
		// (auth-timeout) connection: use the invalid-token code.
		return DisconnectInvalidToken
	}

	// The limiter pointer is rewritten under c.mu on every reconnect that
	// carries a per-user limit (finishConnect): read it under the same lock
	// — the Allow() call itself stays outside, rate.Limiter is safe for
	// concurrent use (P1-1: this was the last unlocked read of the trio the
	// identitySnapshot fix missed).
	c.mu.RLock()
	limiter := c.publishLimiter
	c.mu.RUnlock()
	if limiter != nil && !limiter.Allow() {
		return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_Error{
				Error: &sharedv2.Error{
					Code:    "RATE_LIMITED",
					Type:    "rate_limit",
					Message: "publish rate limit exceeded",
				},
			}
		}))
	}

	channel := publish.Channel
	if channel == "" {
		return c.sendRequestError(ctx, in, "missing channel in publish message")
	}
	if topics.IsWildcard(channel) {
		// The publish subject is an exact channel (KD-K21): a literal
		// wildcard pattern would fan out to wildcard subscribers while never
		// being an addressable channel itself.
		return c.sendRequestError(ctx, in, "publish channel must be an exact channel name, not a wildcard pattern")
	}

	// Namespace scope before authorization: neither an ACL rule nor a proxy
	// approval may leak a cross-namespace publish.
	if nsErr := c.checkNamespace(channel); nsErr != nil {
		log.WarnContext(ctx, "namespace denied publish", "channel", channel, "namespace", c.Namespace())
		return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_Error{
				Error: nsErr,
			}
		}))
	}

	// Static authorization first (PR-KA-A4 §8.1): a proxy that allows must
	// never override a static deny. The identity is snapshotted under the
	// lock: a resume may rewrite it while this handler runs on the shell.
	_, sessionID, userID := c.identitySnapshot()
	if dec := c.rt.Authorizer().Decide(c.rt.UserPrincipal(userID), ActionPublish, channel); !dec.Allow {
		log.WarnContext(ctx, "ACL denied publish", "channel", channel, "user", userID, "reason", dec.Reason)
		return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_Error{
				Error: &sharedv2.Error{
					Code:    "PERMISSION_DENIED",
					Type:    "acl_error",
					Message: "publish denied by ACL rule",
				},
			}
		}))
	}

	// Proxy ACL check: an additional gate, asked only when a route matches.
	// The proxy may reject this single request; its approval cannot bypass
	// the static Decide above.
	p := c.rt.FindProxy(channel, "publish")
	if p != nil {
		aclReq := &proxy.PublishAclProxyRequest{
			Channel:   channel,
			Token:     publish.Token,
			UserID:    userID,
			SessionID: sessionID,
		}
		aclResp, err := p.PublishAcl(ctx, aclReq)
		if err != nil {
			// Fixed template (P1-16): the raw error stays in the server log.
			log.WarnContext(ctx, "proxy publish ACL check failed", "channel", channel, "error", err)
			return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
				out.Envelope = &clientpb.OutboundMessage_Error{
					Error: &sharedv2.Error{
						Code:    "PROXY_ERROR",
						Type:    "proxy_error",
						Message: "the publish authorization backend failed to process the request",
					},
				}
			}))
		}
		if aclResp.Error != nil {
			log.WarnContext(ctx, "proxy publish ACL returned error", "channel", channel, "error", aclResp.Error)
			return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
				out.Envelope = &clientpb.OutboundMessage_Error{
					Error: aclResp.Error,
				}
			}))
		}
	}

	// Extract data from Payload, preserving the original oneof variant.
	pub, err := PublicationFromPayloadV2(in.Id, nil, publish.Payload)
	if err != nil {
		return err
	}
	if publish.Metadata != nil {
		pub.Metadata = publish.Metadata.Entries
	}

	pol := c.rt.ChannelPolicy(channel)
	forceTransient := publish.Transient || pol.TransientOnly || !pol.History
	leaseVersion, _ := operationLeaseVersion(ctx)
	if leaseVersion == 0 {
		leaseVersion = c.SnapshotIdentity().LeaseVersion
	}
	if cause := context.Cause(ctx); isOperationFenced(cause) {
		return cause
	}
	if forceTransient {
		// Channel policy forces transient delivery (e.g. game tick
		// channels): the publish must still succeed — no error, ack with
		// offset 0 — it just never writes history. Count the forced
		// conversions (a client-declared transient is not forced).
		if !publish.Transient && c.rt.Metrics() != nil {
			c.rt.Metrics().ChannelPolicyTransientForced.Inc()
		}
		if err := c.rt.PublishTransientForSession(ctx, sessionID, leaseVersion, channel, pub); err != nil {
			return err
		}
		if err := c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_PublishAck{
				PublishAck: &clientpb.PublishAck{
					Id: in.Id,
					// Transient / no-history: the position offset stays unset
					// (KD-K11), never 0-means-offset.
					Position: shared.PositionFrom(c.rt.StreamEpoch(), 0, false),
				},
			}
		})); err != nil {
			return fmt.Errorf("%w (transient publish): %w", ErrPublishResultUnknown, err)
		}
		return nil
	}

	offset, err := c.rt.PublishForSession(ctx, sessionID, leaseVersion, channel, pub)
	if err != nil {
		return err
	}
	if err := c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_PublishAck{
			PublishAck: &clientpb.PublishAck{
				Id:       in.Id,
				Position: shared.PositionFrom(c.rt.StreamEpoch(), offset, true),
			},
		}
	})); err != nil {
		return fmt.Errorf("%w (offset %d): %w", ErrPublishResultUnknown, offset, err)
	}
	return nil
}

func (c *Session) handleSubscribe(ctx context.Context, in *clientpb.InboundMessage, sub *clientpb.Subscribe) error {
	// One identity snapshot for the whole request: the presence and proxy
	// notifications below must agree with each other and must not race a
	// resume rewriting the fields.
	_, sessionID, userID := c.identitySnapshot()
	subs := []*clientpb.Subscription{}
	addedChannels := make([]string, 0, len(sub.Subscriptions))
	addedPresence := make([]string, 0, len(sub.Subscriptions))

	// Get current broker epoch for the SubscribeAck.
	currentEpoch := c.rt.StreamEpoch()

	for _, ch := range sub.Subscriptions {
		alreadySubscribed := c.hasSubscription(ch.Channel)
		// Proxy ACL check - check if there's a proxy configured for subscription ACL
		if aclErr := c.checkSubscribeACL(ctx, in, ch); aclErr != nil {
			_ = c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
				out.Envelope = &clientpb.OutboundMessage_Error{
					Error: aclErr,
				}
			}))
			continue
		}

		// Enforce the per-client subscription limit, counting only channels
		// that would actually be added: duplicates and ACL-denied channels
		// do not count toward the limit.
		if limit := c.rt.Limits().MaxSubscriptionsPerClient; limit > 0 && !alreadySubscribed {
			c.mu.RLock()
			currentCount := len(c.subscribedChannels)
			c.mu.RUnlock()
			if currentCount >= limit {
				return DisconnectChannelLimit
			}
		}

		if err := c.rt.AddSubscription(ctx, ch.Channel, Subscriber{Session: c, Ephemeral: ch.Ephemeral}); err != nil {
			// Unroutable patterns and malformed topics fail the single
			// channel softly: a top-level error envelope, no rollback of
			// the channels already added in this request, no disconnect
			// (A3 §7).
			if errors.Is(err, ErrPatternNotRoutable) || errors.Is(err, topics.ErrBadTopic) {
				c.sendSubscribeRequestError(ctx, in, ch.Channel, err)
				continue
			}
			for _, channel := range addedChannels {
				if err := c.rt.RemoveSubscription(channel, c); err != nil {
					log.WarnContext(ctx, "failed to rollback subscription", "channel", channel, "error", err)
				}
			}
			for _, channel := range addedPresence {
				_ = c.rt.Presence().Remove(ctx, channel, sessionID)
			}
			return err
		}
		if !alreadySubscribed {
			addedChannels = append(addedChannels, ch.Channel)
		}
		subs = append(subs, ch)

		// Track presence for tracked subscriptions only (shouldTrackPresence
		// excludes ephemeral, wildcard and presence=false channels): they
		// never publish a join event. A re-subscribe does not join again.
		if !alreadySubscribed && c.rt.ShouldTrackPresence(ch.Channel, ch.Ephemeral) {
			addedPresence = append(addedPresence, ch.Channel)
			c.rt.PresenceJoin(ctx, ch.Channel, c)
		}

		// Notify proxy about subscription
		if p := c.rt.FindProxy(ch.Channel, "subscribe"); p != nil {
			subscribedReq := &proxy.OnSubscribedProxyRequest{
				SessionID: sessionID,
				Channel:   ch.Channel,
				Username:  userID,
			}
			_, _ = p.OnSubscribed(ctx, subscribedReq) // Ignore error for notification
		}
	}

	// Send the bare SubscribeAck (no publications), then stream every
	// recover=true channel of this request through the shared Replayer: one
	// quota per Subscribe request (§4.2). A re-subscribe with recover=true is
	// a legitimate catch-up; the subscription stays even when recovery fails.
	if err := c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
		ack := &clientpb.SubscribeAck{
			Subscriptions: subs,
			Recover:       c.rt.RecoverState(c, subs, nil),
			StreamEpoch:   currentEpoch,
			// Catch-up snapshot for every channel in this request that
			// is tracked for presence, including re-subscribes.
			Presence: c.snapshotForChannels(ctx, subs),
		}
		out.Envelope = &clientpb.OutboundMessage_SubscribeAck{SubscribeAck: ack}
	})); err != nil {
		return err
	}
	c.rt.StreamRecoveries(ctx, c, in, subs, nil, "subscribe")
	return nil
}

// snapshotForChannels builds presence snapshots for the requested channels,
// skipping wildcard, ephemeral and presence=false subscriptions.
func (c *Session) snapshotForChannels(ctx context.Context, subs []*clientpb.Subscription) []*clientpb.PresenceSnapshot {
	var snapshots []*clientpb.PresenceSnapshot
	for _, sub := range subs {
		ephemeral := false
		if stored, ok := c.rt.Hub().LookupSubscriber(sub.Channel, c); ok {
			ephemeral = stored.Ephemeral
		}
		if !c.rt.ShouldTrackPresence(sub.Channel, ephemeral) {
			continue
		}
		snapshots = append(snapshots, c.rt.PresenceSnapshot(ctx, sub.Channel))
	}
	return snapshots
}

func (c *Session) handleUnsubscribe(ctx context.Context, in *clientpb.InboundMessage, unsubscribe *clientpb.Unsubscribe) error {
	// Publish presence leave events with bounded concurrency: one goroutine
	// per channel would explode on a batch of thousands of unsubscribes.
	const maxConcurrentPresenceEvents = 16
	// One identity snapshot for the whole request: the leave events and the
	// proxy notifications must agree, and neither may race a resume
	// rewriting the fields.
	_, sessionID, userID := c.identitySnapshot()
	sem := make(chan struct{}, maxConcurrentPresenceEvents)
	var wg sync.WaitGroup
	for _, sub := range unsubscribe.Subscriptions {
		alreadySubscribed := c.hasSubscription(sub.Channel)
		// The unsubscribe request carries no ephemeral flag, so the stored
		// subscription decides: ephemeral subscriptions never registered
		// presence and must not publish a leave event.
		ephemeral := false
		if stored, ok := c.rt.Hub().LookupSubscriber(sub.Channel, c); ok {
			ephemeral = stored.Ephemeral
		}
		// Remove subscription
		_ = c.rt.RemoveSubscription(sub.Channel, c)

		// Remove presence and publish leave only when this subscription was
		// actually tracked (shouldTrackPresence excludes ephemeral, wildcard
		// and presence=false channels). The unsubscribe request carries no
		// ephemeral flag, so the stored subscription decides.
		if alreadySubscribed && c.rt.ShouldTrackPresence(sub.Channel, ephemeral) {
			sem <- struct{}{}
			wg.Add(1)
			go func(channel string) {
				defer func() {
					<-sem
					wg.Done()
				}()
				c.rt.PresenceLeave(ctx, channel, sessionID, userID, ephemeral)
			}(sub.Channel)
		}

		// Notify proxy about unsubscription
		p := c.rt.FindProxy(sub.Channel, "unsubscribe")
		if p != nil {
			unsubscribedReq := &proxy.OnUnsubscribedProxyRequest{
				SessionID: sessionID,
				Channel:   sub.Channel,
				Username:  userID,
			}
			_, _ = p.OnUnsubscribed(ctx, unsubscribedReq) // Ignore error for notification
		}
	}
	wg.Wait()
	return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_UnsubscribeAck{
			UnsubscribeAck: &clientpb.UnsubscribeAck{
				Subscriptions: unsubscribe.Subscriptions,
			},
		}
	}))
}

func (c *Session) handlePing(ctx context.Context, in *clientpb.InboundMessage, ping *clientpb.Ping) error {
	c.ResetActivity()

	log.DebugContext(ctx, "received ping, sending pong", "message_id", in.Id)
	err := c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_Pong{
			Pong: &clientpb.Pong{},
		}
	}))
	if err != nil {
		log.ErrorContext(ctx, "failed to send pong", err)
	} else {
		log.DebugContext(ctx, "pong sent successfully", "message_id", in.Id)
	}
	return err
}

// handlePong handles inbound pong replies to server-initiated pings. No
// reply is sent: the pong itself only proves liveness. Since S1M-10 (design
// §3.2 刷新) neither ping nor pong touches the cluster state or presence:
// session leases carry no TTL and liveness derives from the owning node
// incarnation, so the steady state is zero Redis round trips per ping.
func (c *Session) handlePong(ctx context.Context, in *clientpb.InboundMessage, pong *clientpb.Pong) error {
	c.ResetActivity()
	return nil
}

// S1M-10 (design §3.2 刷新): the per-ping throttledClusterRefresh and
// refreshPresence are gone. A fenced attachment is discovered by the CAS
// predicate at the next shared-state write (subscribe saga / connect-path
// sync), by the at-least-once Evict command, or by the node self-audit
// (S1M-11) — never by liveness traffic anymore.

func (c *Session) handleSubRefresh(ctx context.Context, in *clientpb.InboundMessage, refresh *clientpb.SubRefresh) error {
	// Publish presence leave events with bounded concurrency, same as
	// handleUnsubscribe: one goroutine per revoked channel would explode on a
	// batch of thousands of channels.
	const maxConcurrentPresenceEvents = 16
	sem := make(chan struct{}, maxConcurrentPresenceEvents)
	var wg sync.WaitGroup
	for _, ch := range refresh.Channels {
		// Coverage gate: a refresh only applies to subscriptions this session
		// actually holds. Without it, a client could name any in-namespace
		// channel, get it denied by the subscribe ACL route, and still make
		// the server broadcast a presence leave for a session that was never
		// there (review 2026-09-14 #4, completed here). It also stops the
		// per-channel proxy round trip for channels the session does not have.
		if !c.hasSubscription(ch) {
			continue
		}
		p := c.rt.FindProxy(ch, "subscribe")
		if p == nil {
			continue
		}
		// The request carries the caller's identity, like checkSubscribeACL:
		// the backend must be able to decide on identity and to audit who
		// asked, not just which channel was named.
		aclReq := &proxy.SubscribeAclProxyRequest{
			Channel:   ch,
			UserID:    c.UserID(),
			SessionID: c.SessionID(),
		}
		aclResp, err := p.SubscribeAcl(ctx, aclReq)
		if err != nil || aclResp.Error != nil {
			// ACL check failed — revoke subscription for this channel.
			ephemeral := false
			if stored, ok := c.rt.Hub().LookupSubscriber(ch, c); ok {
				ephemeral = stored.Ephemeral
			}
			_ = c.rt.RemoveSubscription(ch, c)
			if c.rt.ShouldTrackPresence(ch, ephemeral) {
				userID := c.UserID()
				sem <- struct{}{}
				wg.Add(1)
				go func(channel string) {
					defer func() {
						<-sem
						wg.Done()
					}()
					c.rt.PresenceLeave(ctx, channel, c.SessionID(), userID, ephemeral)
				}(ch)
			}
		}
	}
	wg.Wait()
	return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_SubRefreshAck{
			SubRefreshAck: &clientpb.SubRefreshAck{},
		}
	}))
}

// handleSurvey starts a client-initiated survey on an exact channel. Every
// rejection path sends a top-level error envelope (no disconnect, no
// subscription revocation) and returns; the accepted path never blocks the
// read loop — the session is marked in-flight and a worker goroutine runs
// Node.Survey asynchronously, then sends the aggregated SurveyResult
// (KD-15: the initiator's own SurveyReply arrives as the next inbound frame
// on the same connection, so waiting here would deadlock the read loop).
func (c *Session) handleSurvey(ctx context.Context, in *clientpb.InboundMessage, req *clientpb.SurveyRequest) error {
	ch := req.GetChannel()
	if ch == "" || topics.IsWildcard(ch) {
		return c.sendSurveyError(ctx, in, "BAD_REQUEST", "request_error", "survey channel must be an exact channel")
	}
	if nsErr := c.checkNamespace(ch); nsErr != nil {
		return c.sendSurveyError(ctx, in, nsErr.Code, nsErr.Type, nsErr.Message)
	}
	if !c.sessionCoversChannel(ch) {
		return c.sendSurveyError(ctx, in, "PERMISSION_DENIED", "acl_error", "survey denied: channel not covered by session")
	}
	// Authorizer decides survey: it already combines the Effects.Survey
	// gate with the allow_survey rules and deny_all (PR-KA-A4 §8.1). The
	// identity goes through identitySnapshot: a local resume rewrites
	// c.user under c.mu while a superseded shell's read loop may still be
	// dispatching this handler (P1-1, same fix as the RPC/publish paths).
	_, _, userID := c.identitySnapshot()
	dec := c.rt.Authorizer().Decide(c.rt.UserPrincipal(userID), ActionSurvey, ch)
	if !dec.Allow {
		if !dec.Effects.Survey {
			return c.sendSurveyError(ctx, in, "SURVEY_DISABLED", "policy_error", "survey disabled by channel policy")
		}
		return c.sendSurveyError(ctx, in, "PERMISSION_DENIED", "acl_error", "survey denied by ACL rule")
	}
	pol := dec.Effects
	if !c.surveyInFlight.CompareAndSwap(false, true) {
		return c.sendSurveyError(ctx, in, "RATE_LIMITED", "rate_limit", "a survey is already in flight for this session")
	}
	if !c.surveyLimiter.Allow() {
		c.surveyInFlight.Store(false)
		return c.sendSurveyError(ctx, in, "RATE_LIMITED", "rate_limit", "survey rate limit exceeded")
	}

	var payload []byte
	if req.Payload != nil {
		pub, err := PublicationFromPayloadV2("", nil, req.Payload)
		if err != nil {
			c.surveyInFlight.Store(false)
			return err
		}
		payload = pub.Payload
	}

	// timeout = clamp(req.TimeoutMs, 100ms, min(policy.MaxSurveyTimeout||5s, 10s)).
	// TimeoutMs <= 0 uses the policy cap (5s default). The clamp is the
	// survey module's contract, shared with the Server API path.
	timeout := survey.ClampTimeout(pol.MaxSurveyTimeout, int64(req.TimeoutMs))

	// Fast path: the local subscriber set already exceeds the cap, so the
	// survey can never run — reject synchronously with zero outbound
	// SurveyRequests. The worker re-checks the cluster-wide count.
	if limit := pol.MaxSurveySubscribers; limit > 0 && len(c.rt.Hub().GetMatchingSubscribers(ch)) > limit {
		c.surveyInFlight.Store(false)
		return c.sendSurveyError(ctx, in, "SURVEY_TOO_MANY_SUBSCRIBERS", "survey_error", "survey refused: too many subscribers")
	}

	requestID := req.RequestId
	if requestID == "" {
		requestID = uuid.NewString()
	}
	c.runSurveyWorker(requestID, ch, payload, timeout)
	return nil
}

// sendSurveyError sends a top-level error envelope for a rejected client
// survey, counts it in survey_client_total, and returns nil (no disconnect).
func (c *Session) sendSurveyError(ctx context.Context, in *clientpb.InboundMessage, code, errType, message string) error {
	if c.rt.Metrics() != nil {
		c.rt.Metrics().SurveyClientTotal.WithLabelValues(code).Inc()
	}
	return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_Error{
			Error: &sharedv2.Error{Code: code, Type: errType, Message: message},
		}
	}))
}

// sendSurveyTopError is the worker-side twin of sendSurveyError for
// asynchronously discovered failures (no inbound message id to echo).
func (c *Session) sendSurveyTopError(code, errType, message string) {
	if c.rt.Metrics() != nil {
		c.rt.Metrics().SurveyClientTotal.WithLabelValues(code).Inc()
	}
	_ = c.Send(c.contextSnapshot(), MakeOutboundMessage(nil, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_Error{
			Error: &sharedv2.Error{Code: code, Type: errType, Message: message},
		}
	}))
}

// runSurveyWorker runs the survey off the read loop: cluster-wide subscriber
// count preflight, Node.Survey (local + cluster aggregation), answer
// truncation, then the outbound SurveyResult. The in-flight flag is cleared
// when the worker finishes.
func (c *Session) runSurveyWorker(requestID, channel string, payload []byte, timeout time.Duration) {
	go func() {
		defer c.surveyInFlight.Store(false)
		ctx := c.contextSnapshot()

		total, err := c.rt.CountMatchingSubscribers(ctx, channel)
		if err != nil {
			log.WarnContext(ctx, "survey subscriber count failed", "channel", channel, "error", err)
			c.sendSurveyTopError("INTERNAL_ERROR", "server_error", "survey subscriber count failed: "+err.Error())
			return
		}
		if limit := c.rt.ChannelPolicy(channel).MaxSurveySubscribers; limit > 0 && total > limit {
			c.sendSurveyTopError("SURVEY_TOO_MANY_SUBSCRIBERS", "survey_error", "survey refused: too many subscribers")
			return
		}

		results, err := c.rt.Survey(ctx, channel, payload, timeout)
		if err != nil {
			log.WarnContext(ctx, "survey execution failed", "channel", channel, "error", err)
			c.sendSurveyTopError("INTERNAL_ERROR", "server_error", err.Error())
			return
		}
		if c.rt.Metrics() != nil {
			c.rt.Metrics().SurveyClientTotal.WithLabelValues("ok").Inc()
		}
		result := c.rt.BuildClientSurveyResult(requestID, channel, results)
		if err := c.Send(ctx, MakeOutboundMessage(nil, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_SurveyResult{SurveyResult: result}
		})); err != nil {
			log.WarnContext(ctx, "failed to send survey result", "request_id", requestID, "error", err)
		}
	}()
}

// handleSurveyReply handles incoming survey replies from clients.
// This is called when a client sends a SurveyReply back to the server.
func (c *Session) handleSurveyReply(ctx context.Context, in *clientpb.InboundMessage, reply *clientpb.SurveyReply) error {
	c.ResetActivity()

	// Extract payload from the survey reply
	var payload []byte
	var err error
	if reply.Error != nil {
		err = fmt.Errorf("%s: %s", reply.Error.Code, reply.Error.Message)
	}
	if reply.Payload != nil {
		pub, convErr := PublicationFromPayloadV2("", nil, reply.Payload)
		if convErr != nil {
			return convErr
		}
		payload = pub.Payload
		// Legacy behavior: a successfully converted JSON payload resets the
		// reply error (the old inline code reused one variable for both);
		// kept for exact equivalence with the pre-refactor semantics.
		if pub.Kind == PayloadKindJSON {
			err = nil
		}
	}

	// The reply must carry its own request ID: it is the server-generated
	// survey id from the outbound SurveyRequest (or the initiator's id for
	// its own survey), and AddSurveyResponse routes on it.
	if reply.RequestId == "" {
		log.WarnContext(ctx, "survey reply without request id dropped", "session", c.session)
		return nil
	}

	// Add the response to the survey (if the survey is still active)
	c.rt.AddSurveyResponse(ctx, c.session, reply.RequestId, payload, err)

	return nil
}

// Heartbeat-related methods

// setHeartbeatCancel sets the heartbeat cancel function.
func (c *Session) setHeartbeatCancel(cancel context.CancelFunc) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.heartbeatCancel = cancel
}

// ResetActivity resets the last activity timestamp to now.
func (c *Session) ResetActivity() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastActivity = time.Now()
}

// ForceTestIDs overrides the session, user, and client IDs for testing
// purposes. It also marks the client authenticated and attaches the initial
// attachment (starting the writer goroutine) so test clients that are wired
// directly (bypassing Connect) can still exercise message handlers and
// observe synchronous writes.
func (c *Session) ForceTestIDs(sessionID, userID, clientID string) {
	c.mu.Lock()
	c.session = sessionID
	c.user = userID
	c.client = clientID
	c.authenticated = true
	if c.clusterLeaseVersion == 0 {
		c.clusterLeaseVersion = 1
	}
	att := c.attachment
	c.mu.Unlock()
	if c.state == SessionAuthenticating {
		_ = c.Attach(att)
	}
}

func (c *Session) hasSubscription(channel string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	_, ok := c.subscribedChannels[channel]
	return ok
}

func (c *Session) subscriptionList() []*clientpb.Subscription {
	c.mu.RLock()
	channels := make([]string, 0, len(c.subscribedChannels))
	for channel := range c.subscribedChannels {
		channels = append(channels, channel)
	}
	c.mu.RUnlock()
	slices.Sort(channels)
	return lo.Map(channels, func(channel string, _ int) *clientpb.Subscription {
		return &clientpb.Subscription{Channel: channel}
	})
}

// sessionCoversChannel reports whether the session is subscribed to ch
// exactly or through a matching wildcard pattern. PresenceQuery requires
// coverage before serving a snapshot: a broad ACL must not let a session
// peek into channels it never subscribed to.
func (c *Session) sessionCoversChannel(ch string) bool {
	if c.hasSubscription(ch) {
		return true
	}
	for _, pattern := range c.subscriptionList() {
		if topics.IsWildcard(pattern.Channel) && topics.Match(pattern.Channel, ch) {
			return true
		}
	}
	return false
}

// handlePresenceQuery serves one PresenceQuery with the current presence
// snapshot. Rejections surface as top-level error envelopes without
// disconnecting: the subscription state is untouched.
func (c *Session) handlePresenceQuery(ctx context.Context, in *clientpb.InboundMessage, query *clientpb.PresenceQuery) error {
	ch := query.GetChannel()
	if ch == "" || topics.IsWildcard(ch) {
		return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_Error{
				Error: &sharedv2.Error{
					Code:    "BAD_REQUEST",
					Type:    "request_error",
					Message: "presence query channel must be an exact channel",
				},
			}
		}))
	}
	if nsErr := c.checkNamespace(ch); nsErr != nil {
		return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_Error{
				Error: nsErr,
			}
		}))
	}
	if !c.sessionCoversChannel(ch) {
		return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_Error{
				Error: &sharedv2.Error{
					Code:    "PERMISSION_DENIED",
					Type:    "acl_error",
					Message: "presence query denied: channel not covered by session",
				},
			}
		}))
	}
	// identitySnapshot for the same resume-race reason as the survey path
	// (P1-1): the ACL principal must never be read from c.user unlocked.
	_, _, presenceUserID := c.identitySnapshot()
	dec := c.rt.Authorizer().Decide(c.rt.UserPrincipal(presenceUserID), ActionPresence, ch)
	if !dec.Allow {
		if !dec.Effects.Presence {
			return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
				out.Envelope = &clientpb.OutboundMessage_Error{
					Error: &sharedv2.Error{
						Code:    "POLICY_DENIED",
						Type:    "policy_error",
						Message: "presence query denied by channel policy",
					},
				}
			}))
		}
		return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
			out.Envelope = &clientpb.OutboundMessage_Error{
				Error: &sharedv2.Error{
					Code:    "PERMISSION_DENIED",
					Type:    "acl_error",
					Message: "presence query denied by ACL rule",
				},
			}
		}))
	}
	return c.Send(ctx, MakeOutboundMessage(in, func(out *clientpb.OutboundMessage) {
		out.Envelope = &clientpb.OutboundMessage_Presence{
			Presence: c.rt.PresenceSnapshot(ctx, ch),
		}
	}))
}
