# MessageLoop Client Protocol Reference

This document describes the client protocol of MessageLoop generation 2. Envelope definitions live in `proto/messageloop/client/v2` (`client.v2`), shared types in `proto/messageloop/shared/v2`. The server-side Server API (gRPC) is `messageloop.server.v2.APIService` — see the [Server API](#server-api) section.

The project does **not** maintain backward compatibility across releases: the server and both official SDKs are released together, and clients that ignore new fields are not guaranteed to keep working. See [Versioning Rules](#versioning-rules).

MessageLoop uses a bidirectional message protocol over WebSocket, gRPC streaming, QUIC, or KCP. All messages are wrapped in `InboundMessage` (client → server) and `OutboundMessage` (server → client) envelopes.

## Transports

### WebSocket

Connect to the WebSocket endpoint and request a subprotocol:

| Subprotocol | Encoding | Frame type |
| --- | --- | --- |
| `messageloop+json` | JSON (protobuf JSON mapping) | text |
| `messageloop+proto` | Protobuf binary | binary |
| `messageloop` | JSON (alias) | text |

- The negotiated subprotocol decides both the encoding and the frame type: only `messageloop+proto` selects binary frames; every other negotiated value — including the bare `messageloop` alias — speaks JSON over text frames.
- A client that offers no subprotocol is served with JSON over text frames.
- Unknown subprotocols fall back to JSON rather than matching by substring.
- Note the server-side preference order differs from QUIC/KCP ALPN (see below): the WebSocket subprotocol list tries JSON-valued names first, so a client offering both encodings gets JSON on WebSocket.
- The `permessage-deflate` WebSocket extension may be negotiated (`transport.websocket.compression`); decompressed output is still bounded by the inbound frame size limit (decompression-bomb protection).

Example:

```
GET /ws HTTP/1.1
Upgrade: websocket
Sec-WebSocket-Protocol: messageloop+json
```

### gRPC

The gRPC transport uses the `MessageLoopService.MessageLoop` bidirectional streaming RPC. Messages are always protobuf-encoded.

```protobuf
service MessageLoopService {
  rpc MessageLoop(stream InboundMessage) returns (stream OutboundMessage);
}
```

The listener accepts standard `application/grpc+proto` clients; its receive limit follows `server.limits.max_message_size`. gRPC has no close frame — disconnects are delivered as a `DISCONNECT_ERROR` envelope followed by a clean end of stream (see [Disconnect Delivery](#disconnect-delivery)).

### QUIC

The optional QUIC listener (`transport.quic.addr`) carries the same envelopes over one bidirectional QUIC stream. Each frame is a 4-byte big-endian length prefix followed by the payload. Encoding is negotiated via TLS ALPN:

| ALPN | Encoding |
| --- | --- |
| `messageloop+proto` | Protobuf binary |
| `messageloop+json` | JSON (protobuf JSON mapping) |
| `messageloop` | JSON (alias) |

Any other (or absent) ALPN selects JSON. QUIC requires TLS 1.3. Note the ALPN offer list prefers protobuf, mirroring the WebSocket list's preference for JSON — a client offering both encodings can get different encodings on different transports. Disconnects are delivered both as a `DISCONNECT_ERROR` envelope and as a QUIC application error code matching the numeric disconnect code.

### KCP

The optional KCP listener (`transport.kcp.addr`) speaks the same wire format as QUIC: TLS-secured KCP session carrying 4-byte big-endian length-prefixed frames, with the encoding negotiated via TLS ALPN (same table as QUIC). KCP is a single reliable byte stream — there are no multiple streams and therefore no "first stream must open within a deadline" rule; the only handshake timeout is the TLS handshake (10 s). KCP itself does not encrypt, so TLS is mandatory. FEC shard counts (`data_shards` / `parity_shards`) must be configured identically on both ends; a mismatched client cannot communicate. KCP has no close frame — disconnects are delivered only through the `DISCONNECT_ERROR` envelope.

## Envelopes and Correlation IDs

Every frame carries a string `id`:

- **Reply frames echo the request envelope ID.** Any frame produced while handling a request carries the ID of the request envelope that caused it. A single request can produce **many** frames with the same ID: a `connect` may answer with per-channel `error` frames, one `connected`, replay `publication` frames, and one `recover_complete` per recovered channel — all sharing the request's ID. Correlate by ID, but do not assume a 1:1 pairing.
- **Server-initiated frames carry a server-generated random UUID**: live `publication` deliveries, `gap_notice`, `presence_event` / `presence_batch`, server-initiated `ping`, the `survey_request` sent to answering subscribers, `subscribed` / `unsubscribed`, and `redirect`. This ID is not a message ID and cannot be used for deduplication; it exists for log correlation only.
- **Deduplication uses positions**, not envelope IDs or message IDs: the `(stream_epoch, channel, offset)` triple identifies a delivered message (see [Ordering and Delivery Guarantees](#ordering-and-delivery-guarantees)).
- The aggregated `survey_result` of a client-initiated survey echoes the initiator's request envelope ID, like any other reply frame; the answered survey's own `request_id` field carries the client-declared survey ID. `SurveyResult` is the only place that field is needed.

## Envelope Catalog

### InboundMessage (Client → Server)

```json
{
  "id": "unique-request-id",
  "envelope-type": { ... }
}
```

| Field | Type | Description |
| --- | --- | --- |
| `connect` | Connect | Establish or resume a session |
| `subscribe` | Subscribe | Subscribe to channels |
| `unsubscribe` | Unsubscribe | Unsubscribe from channels |
| `publish` | Publish | Publish a message to a channel |
| `rpc_request` | RpcRequest | Send an RPC request to a backend |
| `sub_refresh` | SubRefresh | Re-validate subscriptions with fresh tokens |
| `survey_request` | SurveyRequest | Initiate a survey on a channel |
| `survey_reply` | SurveyReply | Reply to a survey the session was asked |
| `ping` | Ping | Keepalive ping |
| `pong` | Pong | Keepalive response to a server ping |
| `presence_query` | PresenceQuery | Query presence of an exact channel |
| `presence_update` | PresenceUpdate | Replace this session's own presence member data |

A frame that decodes but carries no known envelope — an unknown oneof member, a frame with only an `id`, or a `null` envelope field — is answered with a soft `BAD_REQUEST` error (`client_error`, fixed message `unknown or empty envelope`); the connection stays up. A frame received before `connect` is answered with a `BAD_REQUEST` error frame and then a disconnect with code **3501**.

### OutboundMessage (Server → Client)

| Field | Type | Description |
| --- | --- | --- |
| `connected` | Connected | Session established |
| `subscribe_ack` | SubscribeAck | Subscriptions confirmed |
| `unsubscribe_ack` | UnsubscribeAck | Successfully unsubscribed channels |
| `publish_ack` | PublishAck | Publish confirmed with position (offset set, or omitted for transient / no-history) |
| `publication` | MessageBatch | Messages delivered to a subscriber (batched; `replay=true` marks a recovery replay) |
| `recover_complete` | RecoverComplete | Per-channel end of a streamed recovery |
| `rpc_reply` | RpcReply | RPC response from backend |
| `sub_refresh_ack` | SubRefreshAck | SubRefresh acknowledged; lists revoked channels |
| `pong` | Pong | Keepalive response |
| `ping` | Ping | Server-initiated keepalive ping (when `server.heartbeat.ping_interval` is enabled) |
| `error` | Error | Error notification |
| `survey_request` | SurveyRequest | Survey forwarded to a channel subscriber (server-generated `request_id`; the subscriber replies with `survey_reply`) |
| `survey_result` | SurveyResult | Aggregated survey answers (reply to a client-initiated survey) |
| `gap_notice` | GapNotice | Catch-up gap notification (`channel`, `position`, `gap_reason`); `gap_reason` is `GAP_REASON_MIDDLE` or `GAP_REASON_REPLAY_TRUNCATED`; `position` is the last known safe position (offset omitted when unknown); at most one per channel per catch-up |
| `presence_snapshot` | PresenceSnapshot | Presence snapshot of one exact channel: pushed after `Connected`, carried inside `SubscribeAck.presence`, and sent as the answer to `PresenceQuery` (and after a successful `presence_update`) |
| `presence_event` | PresenceEvent | Presence join/leave/update event on an exact channel (`action` is `JOIN`, `LEAVE`, or `UPDATE`; carries the occupancy generation `gen`) |
| `presence_batch` | PresenceBatch | Batched presence events for one channel (`events`, in occupancy-gen order) — semantically equivalent to the individual `presence_event` frames; see [Presence](#presence) |
| `redirect` | Redirect | Connection migration guidance, sent **before** the disconnect code 3515/3516; see [Redirect](#redirect-connection-migration) |
| `subscribed` | Subscribed | Server-initiated subscription additions |
| `unsubscribed` | Unsubscribed | Server-initiated subscription removals |

The envelope-level `time` field on `OutboundMessage` is the **send time** (Unix epoch milliseconds, server-assigned). It is not the original publish time of a message — that is `Message.publish_time`.

## Connection Lifecycle

### Connect

```json
{
  "id": "1",
  "connect": {
    "client_id": "my-client",
    "client_type": "web",
    "token": "auth-token",
    "version": "2.0.0",
    "subscriptions": [
      {"channel": "acme:chat.general"}
    ]
  }
}
```

Response:

```json
{
  "id": "1",
  "connected": {
    "session_id": "abc-123",
    "stream_epoch": "broker-epoch-id",
    "resumed": false,
    "cell_id": "default",
    "subscriptions": [
      {"channel": "acme:chat.general"}
    ],
    "time": "1735200000000"
  }
}
```

Fields:

| Field | Required | Description |
| --- | --- | --- |
| `client_id` | No | Client instance identifier (device/endpoint). The server does not require it; the official SDKs send a generated value. It surfaces in presence member info and `Message.client_info` |
| `client_type` | No | Free-form client kind metadata, passed to the auth proxy |
| `token` | No | Authentication token (passed to the auth proxy when configured). Required when `require_auth` is enabled |
| `version` | Yes | Client protocol version; see the [version gate](#version-gate) |
| `subscriptions` | No | Channels to subscribe immediately on connect; each entry accepts the same fields as a [Subscribe](#subscribe) subscription |
| `session_id` | No | Previous session ID to attempt resumption. Used **only** to match a resume; a new session always gets a server-generated ID — the server never adopts a client-supplied ID |
| `cell_id` | No | On resume, the `Connected.cell_id` of the resumed session. Fresh connections leave it empty; a non-empty echo naming a foreign cell gets `Redirect{WRONG_CELL}` + disconnect 3516 |

`Connected.subscriptions` echoes the session's subscriptions **with the server-authoritative `ephemeral` flag** of each stored entry; SDKs should treat it as the source of truth after a resume.

Two connect-time rejections ride the same Redirect discipline: an admission reject (connection / pending / connect-rate ceilings) is answered with `Redirect{SERVER_BUSY, retry_after_ms}` (uniform random 1–5 s) followed by disconnect **3515**; a connect whose namespace belongs to another cell gets `Redirect{WRONG_CELL, endpoint}` followed by disconnect **3516**. `Connected.cell_id` carries the identity of the cell now serving the session (defaults to `"default"`); clients resuming must echo it back in `Connect.cell_id`.

### Version Gate

The server validates `connect.version` before anything else in the connect path (before the session ID is staged and before authentication): the decimal integer before the first `.` is the protocol generation, and only generation **2** is accepted (`"2"`, `"2.0.0"`, `"2.1.3"` are all valid). The gate is fail-closed: an empty, unparseable or non-2 version is answered with an `Error{ code: "VERSION_UNSUPPORTED", type: "version_error" }` frame, then the connection is closed with disconnect code **3514** (`unsupported version`). The client must not reconnect in place: upgrade the SDK to a generation-2 protocol before dialing again. Both official SDKs default `version` to `"2.0.0"`.

### Session Resumption

To resume a previous session, include `session_id` in the Connect message. If resumption succeeds, `Connected.resumed` is `true`; the recovery set is the ordered union of ACL-passed `connect.subscriptions` plus any snapshot-only channels from the resumed session, and every recovered channel streams its replay publications and ends with exactly one `recover_complete`.

**When resume is possible.** A session object exists on the server only while a connection is attached to it. A normal disconnect — read error, idle timeout, client-initiated close — closes the session immediately: subscriptions are removed, presence members leave, the hub entry is dropped, and the cluster session state is released. `cluster.resume_window` (default 10 minutes) is **not** a post-disconnect retention window: it bounds the Detached sessions left behind by a takeover handoff and the deadline of death cleanup after a node failure. A `resumed: false` therefore means "a new session was created": page refreshes, clean client closes, and reconnects after the server already noticed a network loss all get new sessions.

`resumed: true` has three sources, all takeover paths for a session the server still considers live:

1. **Same-node takeover**: the old connection is still alive from the server's perspective and the client reconnects to the same node; the new connection takes over the session in place.
2. **Cross-node takeover of a live session**: the client reconnects to another node of the cluster; the new node claims the session lease (CAS) and commands the old node, which fences the old connection with disconnect **3502**. This path waits for no timeout.
3. **Takeover after the original node died** (crash, kill -9) in cluster mode: the new node CAS-claims the session and sends a takeover command; if the command fails and the old **node lease** no longer exists, the new claim stands and recovery proceeds. The node lease TTL (`cluster.node_lease_ttl`, default 20 s) is not a precondition for takeover — it only adjudicates a *failed* takeover. A takeover command that fails while the old node's lease is still alive fails fast with `Redirect{SERVER_BUSY}` + disconnect **3515**. Death cleanup releases the orphaned session only after `resume_window`.

A client-supplied `session_id` is a **match key only**. If no session matches, the server creates a new session with a server-generated ID and the supplied ID is discarded. Session IDs appear in presence member info and are how the Server API addresses sessions — clients cannot choose their own.

**Recovery start point.** Resume takes the maximum of three recorded offsets per channel: the resume **snapshot** offset, the last **flushed** (persisted) delivered offset, and the client's **cursor** — whichever is largest among the ones that exist; having only the client cursor still produces a replay. If none of the three exists, the channel is skipped (`RECOVER_SKIPPED`) — a checkpoint-less resume never replays from the beginning. A cursor (or snapshot) whose `stream_epoch` differs from the current broker epoch means the recorded offsets were invalidated: the channel replays **from the beginning** and the wire reports `GAP_REASON_EPOCH_RESET`. An offset of 0 — or an absent cursor — never means "from the start" by itself.

**Cross-cell resumes**: if the echoed `Connect.cell_id` names a foreign cell known to the server's `cluster.cells` table, the resume never reaches the hub — the server answers `Redirect{WRONG_CELL, endpoint}` (the owning cell's address for this connection's transport) and closes with disconnect **3516**; the client dials that endpoint immediately (no `retry_after` guidance). An empty echo, the server's own cell id, or an id the table does not list resumes normally on this server.

### Redirect (Connection Migration)

`Redirect` is a top-level outbound envelope sent **immediately before** the coded disconnect, in a fixed frame order (Redirect first, then the disconnect, then the transport close):

| Field | Value | Meaning |
| --- | --- | --- |
| `reason` | `DRAIN` (1) | The node is draining for shutdown; reconnect to any node after `retry_after_ms` |
| `reason` | `WRONG_CELL` (2) | The namespace (connect) or the echoed `cell_id` (resume) belongs to another cell; dial `endpoint` (this connection's transport) immediately — no `retry_after` guidance. An empty `endpoint` means "wrong place, retry your own entry point" |
| `reason` | `SERVER_BUSY` (3) | Admission control rejected the connect; retry after `retry_after_ms` (uniform random 1–5 s) |

`retry_after_ms` is honored only by clients with automatic reconnection (the Go SDK's `AutoReconnect` defaults to `false`, TypeScript's to `true`); endpoint dialing additionally requires the client's redirect-following option (`allowRedirect`/`AllowRedirect`, both SDKs default `true`) and a scheme-compatible address — see the endpoint scheme notes in the [deployment guide](deployment.md#multi-node-cluster). Disconnect codes 3515 (admission) and 3516 (drain / wrong cell) both mean "may reconnect". During a drain, sessions whose outbound queue is already full are closed with 3512 before their `Redirect` frame can be written — the queue-full discipline wins; those clients still reconnect (3512 is not terminal), just without the stagger guidance.

## Channel Syntax

- Every client-visible channel is **namespaced**: `namespace:topic` (e.g. `acme:chat.room1`). Exactly one `:` separates them; `:` also acts as a segment delimiter for matching.
- **Namespace identifier**: 1–32 characters from `[a-z0-9-]`, starting and ending with `[a-z0-9]`. The namespace is resolved server-side at connect time — the auth proxy response (`UserInfo.namespace`) wins, falling back to the static `server.namespace`; the client never declares it. A connect that resolves no namespace is rejected (`NAMESPACE_REQUIRED`, disconnect 3500).
- **Topic segments** (delimited by `.` or `:`) must each be 1–64 bytes from `[A-Za-z0-9_-]`. A segment is either a literal matching that rule, or exactly `*`, or (final segment only) exactly `**`. Embedded wildcards are invalid: `a*b` and `a**b` are rejected.
- **Whole-string length**: a topic, channel or pattern is at most 255 bytes; rejected inputs include empty segments (`a.`, `.a`, `a..b`), `/`, spaces, and any character outside the segment charset.
- **Wildcards** are legal only in subscription patterns (publishing targets an exact channel; whether a wildcard publication is routed is not defined — do not publish to patterns):
  - `*` matches exactly one segment: `acme:chat.*` matches `acme:chat.general` but not `acme:chat.rooms.1`.
  - A trailing `**` matches zero or more segments (MQTT-style suffix wildcard): `acme:chat.**` matches `acme:chat`, `acme:chat.general`, and `acme:chat.rooms.1`. `**` is only valid as the complete final segment — `a.**.b` is rejected.
- Channels are case-sensitive.
- The namespace grammar composes with wildcards: `acme:*` matches `acme:chat` (one segment under the namespace); `acme:im.**` matches `acme:im` and `acme:im.a.b`.
- A session never leaves its namespace: subscribe, publish, RPC, survey, presence-query and presence-update channels outside the session's namespace are rejected with a `NAMESPACE_MISMATCH` top-level error (`acl_error`) naming the channel in `Error.metadata` — no disconnect, no subscription revocation.

## Pub/Sub

### Subscribe

```json
{
  "id": "2",
  "subscribe": {
    "subscriptions": [
      {"channel": "acme:chat.general"},
      {"channel": "acme:notifications", "ephemeral": true}
    ]
  }
}
```

Response:

```json
{
  "id": "2",
  "subscribe_ack": {
    "subscriptions": [
      {"channel": "acme:chat.general"},
      {"channel": "acme:notifications", "ephemeral": true}
    ],
    "recover": "RECOVER_STATE_PENDING",
    "stream_epoch": "broker-epoch-id"
  }
}
```

Subscription options:

| Field | Default | Description |
| --- | --- | --- |
| `channel` | — | Channel name (exact channel or wildcard pattern) |
| `ephemeral` | `false` | If true, the subscription is not tracked for presence and is not persisted across resumes |
| `token` | — | Per-channel auth token (passed to the subscribe ACL proxy) |
| `recover` | `false` | Request streamed recovery of missed messages. `rewind` / `since_time` imply it |
| `cursor` | — | Resume hint: `{ stream_epoch, offset? }` (see below) |
| `fresh` | `false` | Explicit from-the-start replay; wins over cursor and over `rewind` / `since_time` |
| `rewind` | 0 | Replay the newest N retained messages, then continue live. See [replay start points](#replay-start-points) |
| `since_time` | 0 | Replay messages published at or after this Unix epoch millisecond timestamp, then continue live. See [replay start points](#replay-start-points) |

Per-request failure model: subscriptions are validated channel by channel. A channel that fails — wildcard routing rejection (`PATTERN_NOT_ROUTABLE`), ACL denial (`PERMISSION_DENIED`), namespace violation (`NAMESPACE_MISMATCH`), invalid name (`BAD_REQUEST`), or an invalid `rewind` / `since_time` combination (`BAD_REQUEST`) — is answered with a top-level `error` frame naming the channel in `Error.metadata.channel` and is skipped; the connection stays up and the remaining channels proceed. There is no per-subscription error field in the ack.

`SubscribeAck.recover` summarizes the request: `RECOVER_STATE_NONE` (no channel asked for recovery), `RECOVER_STATE_PENDING` (at least one channel is streaming history), or `RECOVER_STATE_SKIPPED` (every recovery request was skippable before the history read).

### Recovery Stream

When a channel recovers (`recover=true`, or `rewind` / `since_time`), the server **streams** the channel's history instead of embedding it in the ack:

```
SubscribeAck                      // bare ack: no publications, no recover_results
Publication { messages[].replay=true, position }   // 0..N frames, one message each
RecoverComplete { channel, position, truncated, gap, gap_reason, error? }
```

Every recovering channel ends with exactly one `RecoverComplete`:

- `position` echoes the authoritative checkpoint: the last delivered publication's position on success, or the requested cursor for skipped / failed / empty batches (offset omitted when deliberately unset).
- `truncated=true` — the batch hit the request-level recovery cap (default 1000 publications, shared across all channels of the request; a channel policy `recover_limit` may lower it). A rewind that delivered exactly the requested N is complete, not truncated; only a **clamped** rewind window the broker filled reports truncated. The client may issue another `recover` from `position`.
- `gap=true` + `gap_reason` — history reported a gap (`GAP_REASON_HEAD_TRIMMED` / `GAP_REASON_EMPTY_EXPIRED` / `GAP_REASON_EPOCH_RESET` / `GAP_REASON_MIDDLE`): the replayed range is the newest contiguous run the server could serve, so the client cannot assume full coverage of the channel. `truncated` is orthogonal and answers a different question — whether the batch hit the cap, i.e. more pages may exist after `position`. The two combine per cause: an epoch reset that filled the batch reports both `gap=true` and `truncated=true`; **a gap with an empty batch reports `truncated=true`** so the client can page from the echoed position; a gap that served fewer than the cap means the missing range is no longer recoverable, so `truncated` stays false and re-paging would be pointless.
- `error.code=RECOVER_FAILED` — the broker history read failed (fixed message on the wire; the cause is in the server log). The subscription **stays active**: a history hiccup never disconnects the client or revokes the subscription.
- `error.code=RECOVER_SKIPPED` — recovery was requested but history was not read: a wildcard channel, channel policy denies history / recovery (`history=false` or `transient_only`), or — on a resume — no checkpoint exists at all (see [Session Resumption](#session-resumption)).

### Replay Start Points

For each channel, the first matching rule decides where replay begins:

1. **A recovery position exists** — a client `cursor.offset`, a server-recorded delivered offset, or a resume checkpoint — and it wins: replay starts after it, and `rewind` / `since_time` are **ignored** (resume/cursor semantics are never bypassed).
2. **`fresh=true`** — explicit from-the-start replay, ignoring cursor, server records, `rewind`, and `since_time`.
3. **A stale epoch** — a cursor (or resume snapshot) epoch known to differ from the current broker epoch — replays from the beginning and reports `GAP_REASON_EPOCH_RESET`.
4. **`rewind=N`** (position-less new subscription only) — replay the newest N retained publications, then continue live. N above the request recovery cap (default 1000) is clamped to it; a clamped window the broker fills reports `truncated=true` on `recover_complete`. A start earlier than the retained head is impossible by construction (rewind reads from the retained tail).
5. **`since_time=T`** (position-less new subscription only) — replay publications at or after T, then continue live. T earlier than the retained head replays from the head and reports a head-trimmed gap.
6. **No hint at all** — skip: never replay the full history because the cursor was absent or 0.

`rewind` and `since_time` are **mutually exclusive**: setting both is a `BAD_REQUEST` rejection naming the channel in `Error.metadata`. Without `recover` (and without `rewind` / `since_time`), the bare ack succeeds with no recovery stream.

### Unsubscribe

```json
{
  "id": "3",
  "unsubscribe": {
    "channels": ["acme:chat.general"]
  }
}
```

`Unsubscribe` takes a plain list of channel names — exactly as subscribed (a wildcard pattern names the pattern itself; tokens, ephemeral and recovery fields do not apply). `UnsubscribeAck.channels` lists only the channels that were successfully unsubscribed; a channel the session does not hold (or that fails) is reported as a top-level `error` with `Error.metadata.channel` and never enters the ack.

### Server-Initiated Subscription Changes

The server can change a session's subscriptions on its own initiative and notifies the session with dedicated envelopes:

- `subscribed { subscriptions[], reason }` — one envelope per Server API `Subscribe` command, carrying the added subscriptions as the server stores them (request-time replay hints such as `rewind` are not part of the stored entry).
- `unsubscribed { channels[], reason }` — one envelope per Server API `Unsubscribe` command or per SubRefresh revocation, naming the removed channels.

`reason` is `SERVER_API` (the Server API changed it) or `ACL_REVOKED` (a SubRefresh re-validation was rejected by the authorization backend). These envelopes carry server-generated IDs (no request correlation). The client's own `subscribe` / `unsubscribe` keep their ack envelopes and never produce these notifications, and neither does the subscription restore of a resume.

### SubRefresh (subscription token refresh)

`SubRefresh` re-validates existing subscriptions against the authorization backend, optionally carrying refreshed tokens:

```json
{
  "id": "8",
  "sub_refresh": {
    "items": [
      {"channel": "acme:chat.general", "token": "refreshed-token"},
      {"channel": "acme:chat.room2", "token": ""}
    ]
  }
}
```

Request validation is per item and produces soft errors that never disconnect (`Error.metadata.channel` names the item): an empty or wildcard channel, a channel outside the session namespace, or a channel the session does not hold are `BAD_REQUEST` / `NAMESPACE_MISMATCH` rejections; the rest of the request still proceeds and is still acked.

Each valid item resolves three ways:

1. **Allowed (or no matching ACL route)** — the subscription keeps its current state and does not appear in the ack.
2. **Proxy explicitly denies** — the subscription is revoked through the full teardown path (broker deregistration, presence leave, `$on_unsubscribed` hook, and one `unsubscribed { reason: ACL_REVOKED }` notification) and the channel is listed in `SubRefreshAck.revoked`.
3. **Backend failure** (proxy call timed out, network error, malformed reply) — the subscription **is not revoked**: it stays subscribed, a top-level `PROXY_ERROR` frame naming the channel is sent, and the channel does not appear in `revoked`.

`sub_refresh_ack` echoes the request envelope ID and carries only the revoked list:

```json
{
  "id": "8",
  "sub_refresh_ack": { "revoked": ["acme:chat.general"] }
}
```

## Publishing

### Publish

```json
{
  "id": "4",
  "publish": {
    "channel": "acme:chat.general",
    "payload": { "text": "hello world" },
    "metadata": { "entries": { "kind": "chat" } },
    "idempotency_key": "send-42",
    "exclude_self": true
  }
}
```

Fields:

| Field | Default | Description |
| --- | --- | --- |
| `channel` | — | Exact target channel |
| `payload` | — | Payload (text / binary / json); see [Payload Types](#payload-types) |
| `metadata` | — | Optional string-to-string metadata, delivered with the message. Publisher-supplied and **not** an identity guarantee — publisher identity is `Message.client_info` |
| `token` | — | Per-channel publish token for the publish ACL proxy |
| `transient` | `false` | Skip history: deliver live only, no offset, not recovered. A channel policy forcing transient (`transient_only` / `history=false`) converts even a non-transient publish silently |
| `idempotency_key` | "" | Idempotent publishing key; see below |
| `exclude_self` | `false` | Skip delivering this publication back to the publishing session; see below |

**Idempotency key**: publications with the same `(channel, idempotency_key)` pair are deduplicated within a **2-minute window** — only the first publication is delivered and stored. A duplicate publish still receives a normal `PublishAck`, whose `position` carries the **first** publication's position. Rules:

- An empty key never deduplicates.
- The key is at most **128 bytes**; a longer key is rejected with `BAD_REQUEST`.
- The duplicate verdict requires the stored epoch to equal the current stream epoch — after an epoch reset the same key publishes again as a new message.
- Transient duplicates skip the live publish too; their ack carries no position (transients never have one).
- On the Redis broker the window state survives a broker restart (TTL-bounded keys); on the memory broker it is process-local and lost on restart.
- Server API publications do not participate in the dedup.

**exclude_self**: the publishing session does not receive its own publication on the live fan-out; every other subscriber still does, and the message still enters history. The exclusion is a **delivery** semantic, not a history semantic: the publishing session's delivered checkpoint still advances past the excluded offset, so a resume never replays the message back to it. Server API publications have no publishing session and never self-exclude. Presence events exclude their subject by design; survey fan-out exclusion is node-level only and unrelated.

Response:

```json
{
  "id": "4",
  "publish_ack": {
    "id": "4",
    "position": {
      "stream_epoch": "broker-epoch-id",
      "offset": "42"
    }
  }
}
```

`PublishAck.id` is the echo of the request envelope ID — it is **not** a message ID. Transient / no-history publishes ack with an unset position (no `offset` field), never `0`-means-offset. The ack means the broker accepted the publication and assigned its offset; it does **not** mean any subscriber has received it (see [Ordering and Delivery Guarantees](#ordering-and-delivery-guarantees)). `publish_ack` is a Control-lane frame and can jump ahead of already-queued `publication` frames; there is no ordering guarantee between a `publish_ack` and the `publication` carrying its own message.

### Message

A message delivered to a subscriber (inside a `publication` envelope, batched):

```json
{
  "publication": {
    "messages": [
      {
        "id": "acme:chat.general-42",
        "channel": "acme:chat.general",
        "position": {
          "stream_epoch": "broker-epoch-id",
          "offset": "42"
        },
        "payload": { "text": "hello world" },
        "metadata": { "entries": { "kind": "chat" } },
        "publish_time": "1735200000123",
        "client_info": {
          "user_id": "alice",
          "client_id": "web-1",
          "session_id": "abc-123"
        }
      }
    ]
  }
}
```

| Field | Description |
| --- | --- |
| `id` | `<channel>-<offset>`. Realtime delivery and replay use the same rule. Transient publications have no offset and carry a generated per-event ID instead — it is not stable, do not use it as a key |
| `channel` | The exact channel |
| `position` | Authoritative message position (epoch + offset); the dedup key is this triple, never `id` |
| `payload` / `metadata` | As published; the payload oneof variant is preserved end to end |
| `replay` | `true` marks a recovery replay; live deliveries omit it (default `false`) |
| `publish_time` | Original publish time, Unix epoch milliseconds, **stamped by the server on the publish path and persisted with history**. Replays carry the original time — unlike the envelope `time`, which is the send time and on a replay is the replay time |
| `client_info` | Server-stamped publisher identity: the authenticated session's `user_id`, `client_id` (Connect field), and `session_id`. Never client-fillable. **Server API publications leave it empty** (the caller is an API caller, not a client session); server-generated events (presence, etc.) carry none either |

Directed session delivery (Server API publishing to a session) uses a second shape of the same `Message`: `channel` is empty, `position` is unset (session-directed delivery has no channel position), `id` echoes the caller's `Publication.id`, `metadata` is the caller's metadata, `publish_time` is stamped, and `client_info` is empty.

### MessageBatch

The `publication` envelope carries a `MessageBatch`: one frame holds multiple messages **of one channel**, in offset order. Batching (when the broadcast batcher is active — enabled by default for channels with enough local subscribers) never merges messages across channels. Each message keeps its own position, identity, and timestamps. An oversize batch frame is dropped for a subscriber that cannot accept it (see [Ordering and Delivery Guarantees](#ordering-and-delivery-guarantees)).

## Ordering and Delivery Guarantees

- **Outbound queues have two lanes per session**: Control (depth 32) and Data (depth 256), always drained Control-first. Control frames are `ping`, `pong`, `publish_ack`, `subscribe_ack`, `unsubscribe_ack`, `connected`, `recover_complete`, `gap_notice`, `error`, and `sub_refresh_ack`. Everything else — `publication`, `rpc_reply`, `survey_*`, `presence*`, `redirect`, `subscribed` / `unsubscribed` — is Data. Consequences: control frames can jump ahead of already-queued publications; the relative order of a `publish_ack` and the `publication` carrying its own message is **not** guaranteed; an `error` is never stuck behind a backed-up message stream.
- **Frames within one session are written in queue order**; concurrent senders observe ordering only within the same envelope kind (all `publication`s of a channel are ordered; a `publish_ack` and a `publication` produced concurrently are not ordered against each other).
- **Fan-out is non-blocking**: the publish path enqueues a frame per subscriber and returns; it never waits for writes. Therefore `publish_ack` means the broker accepted the publication and assigned its offset — **not** that any subscriber received it.
- **A full queue disconnects the subscriber** with 3512 (`SlowConsumer`); the publisher is never blocked by a slow consumer. Recovery re-sends what the dropped frames carried.
- **Position semantics**: the per-(channel, session) delivered checkpoint is advanced by the **writer** after a successful transport write, to the largest offset in the written frame. It is the largest *confirmed transport write* offset — not a client acknowledgement (the v2 protocol has no subscriber-side ack), and not a contiguous cursor. Frames whose write fails, or that are dropped (queue closed on takeover, oversize frame), never advance the checkpoint, so recovery re-sends them: delivery is **at-least-once**.
- **Oversize outbound frames are dropped silently** for the subscriber that cannot accept them (logged and counted, checkpoint not advanced). Causes: JSON encoding expansion (binary payloads become base64), batched frames exceeding the frame cap. An oversize batch drops the whole batch.
- **Per-channel ordering**: `publication` frames of one channel are ordered by offset. Batching keeps per-message order inside the frame; frames never merge across channels.
- **Dedup key**: `(stream_epoch, channel, offset)`. `Message.id` is `<channel>-<offset>`, repeats after an epoch reset, and transient IDs are random per event — neither is a dedup key.
- **Transient messages** (`transient=true` or a history-disabled channel) enter no history, are never recovered, and do not advance the delivered checkpoint.

## Payload Types

The `Payload` message supports three data formats:

```json
{"text": "plain text string"}
```

```json
{"binary": "base64-encoded-bytes"}
```

```json
{"json": {"key": "value"}}
```

An optional `content_type` field specifies the MIME type (e.g. `application/json`).

### Payload type preservation

The server preserves the original `Payload` oneof variant end to end: a message published as `json` (or `text`/`binary`) is delivered to subscribers in real time, replayed during streamed recovery, and returned by the Server API `GetHistory` in the same variant.

Known limitation: JSON numbers larger than 2^53 lose precision at the ingress boundary (structpb conversion); the payload type is preserved, the exact numeric values are not. `payload.json` must be a **JSON object** — arrays and scalars fail to decode with `BAD_REQUEST` (`client_error`); use `text` for those. An empty payload (`{}`) is publishable and delivered as `{}`.

## RPC

```json
{
  "id": "5",
  "rpc_request": {
    "channel": "acme:api.users",
    "method": "getProfile",
    "payload": { "json": {"user_id": "123"} }
  }
}
```

```json
{
  "id": "5",
  "rpc_reply": {
    "payload": { "json": {"name": "Alice", "email": "alice@example.com"} }
  }
}
```

The reply frame echoes the request envelope ID; there is no separate request-ID field inside `RpcReply`. A reply may carry an inline `error` instead of a payload. RPC requests are forwarded to a proxy backend matching the channel and method patterns. The server applies a timeout (default 30 s, `server.rpc_timeout`); `RPC_TIMEOUT` is a soft error.

## Client Survey

A client can ask every subscriber of a channel to answer, and collects the answers asynchronously. This is a separate, client-initiated flow from the Server API `Survey` RPC.

```json
{
  "id": "7",
  "survey_request": {
    "request_id": "my-survey-1",
    "channel": "acme:game.room.1",
    "payload": {"text": "ready?"},
    "timeout_ms": 2000
  }
}
```

Rules:

- The channel must be an **exact** channel: an empty channel or a wildcard pattern is rejected with `BAD_REQUEST` (`request_error`). A wildcard **subscription** covers exact channels for survey initiation.
- The session must cover the channel (exact subscription or a matching wildcard pattern): otherwise `PERMISSION_DENIED` (`acl_error`).
- Survey is **off by default** (channel policy `survey: false`): the request fails with `SURVEY_DISABLED` (`policy_error`). Enable it per channel pattern in the `server.authorizer` policy table and grant users via the `allow_survey` rule.
- Each subscriber receives an outbound `survey_request` whose `request_id` is the **server-generated** survey id (not the client's); subscribers answer with an inbound `survey_reply` carrying that id. Answers from sessions that were not asked are dropped.
- The initiator is not blocked: the server validates synchronously, then a worker collects answers. All frames the worker produces — the per-answer failures and the final `survey_result` — echo the initiator's request envelope ID; the `SurveyResult.request_id` field carries the client-declared survey ID as well.
- `timeout_ms` is clamped to `[100ms, min(policy cap or 5s, 10s)]`; `timeout_ms <= 0` uses the policy cap (5 s default).
- One survey per session at a time, rate-limited to 1/second (burst 1): a second concurrent survey or a rate-exceeded survey fails with `RATE_LIMITED` (`rate_limit`).
- When the channel's subscriber count (local fast path, then a cluster-wide count preflight) exceeds `max_survey_subscribers` (default 256), the survey fails with `SURVEY_TOO_MANY_SUBSCRIBERS` (`survey_error`) and **zero** `survey_request` frames are delivered. The Server API `Survey` RPC is subject to the same gate unless its caller holds the `survey.bypass_gate` capability.
- A single answer payload is capped at 4096 bytes; larger answers become a `SURVEY_ANSWER_TOO_LARGE` error with an empty payload. The whole encoded result is capped at 256 KiB; answers beyond the cap are truncated the same way. `user_id` is carried in answer `metadata.entries["user_id"]`.
- Failures never disconnect the client and never revoke subscriptions.

## Heartbeat

Heartbeat is **bidirectional**:

- **Client → Server**: clients send periodic `Ping` frames; the server replies with `Pong` (same `id`).
- **Server → Client**: when `server.heartbeat.ping_interval > 0`, the server sends `Ping` frames on its own and expects any inbound frame within `ping_timeout` (a `Pong` with the same `id` is the conventional answer).

```json
{"id": "6", "ping": {}}
```

Response:

```json
{"id": "6", "pong": {}}
```

Rules:

- Either side that receives a `Ping` replies with a `Pong` carrying the same `id`.
- **Any inbound frame** (Ping/Pong/publish/subscribe/business traffic) counts as liveness: it refreshes the server-side activity timestamp and disarms the outstanding server ping deadline. A pong is not the only valid answer.
- An inbound `Pong` refreshes only the activity timestamp (throttled like `Ping`). Sessions have no heartbeat-renewed lease: session lifetime is governed by connection state and, in cluster mode, by takeover and death cleanup — a client that only answers server pings stays connected and present, and nothing else is refreshed by the pong.
- The server disconnects with code **3511** when either the idle timeout elapses with no activity, or a server ping goes unanswered for `ping_timeout`.
- `ping_interval` defaults to off (0 s): the server never pings. Enabling `ping_interval` disconnects clients that do not answer pings after `ping_timeout` — upgrade clients first.

## Presence

Presence is tracked per subscribed channel. A subscription is tracked only when all three hold: `ephemeral: false`, the channel is exact (wildcard patterns like `acme:chat.**` are never tracked), and the channel policy enables `presence`.

**Snapshots** ride the `presence_snapshot` envelope — pushed after `Connected` (connect-time catch-up for the session's tracked channels), carried in `SubscribeAck.presence`, sent as the answer to `PresenceQuery`, and returned after a successful `presence_update`. A snapshot carries `channel`, `clients` (capped), `truncated`, and `occupancy` (the full count including capped-away members). The cap is the channel policy's snapshot limit (default 256).

**Events** (`presence_event`, or merged `presence_batch` frames when presence batching is on):

- `action` is the `PresenceAction` enum; the JSON wire renders the bare value names `"JOIN"`, `"LEAVE"`, `"UPDATE"` (the standard enum value prefix is deliberately waived on this enum).
- `info` is a `PresenceInfo`: `session_id`, `user_id`, `client_id` (the Connect `client_id`), `connected_at` (Unix ms), and `data` — the member's self-reported custom state (`map<string,string>`).
- Every member state change — join, leave, and data update — advances `gen`, the per-channel monotonic occupancy generation used to order events.
- **`data` is replaced wholesale** by `presence_update` (empty map clears it); there is no per-key merge or TTL.
- **`UPDATE`** lets a member change its own `data` without leaving and rejoining: send `presence_update { channel, data }` on a channel where the session is presence-tracked (exact channel, in-namespace, exact non-ephemeral subscription, presence enabled). Every rejection is a soft top-level error naming the channel — empty/wildcard channel or untracked channel are `BAD_REQUEST`, out-of-namespace is `NAMESPACE_MISMATCH`. The id-correlated reply is the channel's fresh post-update snapshot.
- The acting session never receives its own join, leave, or update event.
- Events always carry the exact channel in `event.channel`; a wildcard subscriber receives the events of every exact channel its pattern covers.
- **Snapshot self-healing**: a client that observes an event whose `gen` is behind its snapshot can detect divergence; the server-side semantics are that events carry the gen they were produced at, so a stale snapshot is repaired by re-querying (`PresenceQuery`) — events and snapshots are both keyed on the same generation counter.
- Presence failures never disconnect the client and never revoke a subscription.
- Occupancy events always cross nodes over the live bus (exact channel + compiled interest; no extra configuration).
- **Presence batching** (`server.presence_batching`, off by default; a channel policy `presence_batching` overrides per pattern): when enabled, the join/leave/update events a channel produces within the batching window are merged into a single `presence_batch` envelope (field `events`), ordered by occupancy generation inside the frame. This is transparent to applications: each event is delivered exactly as its individual `presence_event` frame would be. Oversize events, policy-disabled channels, and `GapNotice` frames are never batched; `presence: false` channels emit no events at all.

Presence state is also served via the Server API `GetPresence` (same member shape, including `data`).

## Error Envelope

```json
{
  "id": "4",
  "error": {
    "code": "PERMISSION_DENIED",
    "type": "acl_error",
    "message": "publish denied by ACL rule",
    "metadata": { "channel": "acme:chat.general" }
  }
}
```

- **`message` is not part of the contract.** It is a fixed, human-readable sentence per failure site; its wording can change between releases. Parse `code` and `type`, never `message`. Internal error text is never sent on the wire.
- **`metadata`** carries the error's subject. The registered keys:

| Key | Type | Set when |
| --- | --- | --- |
| `channel` | string | A per-channel denial or failure: subscribe ACL/policy/namespace rejections, publish ACL rejections, unsubscribe failures, survey channel rejections, presence query/update rejections, subscription restore failures |
| `request_id` | string | Reserved for request-scoped errors |
| `disconnect_code` | **number** | Only in the `DISCONNECT_ERROR` transport envelope: the numeric disconnect code (see [Disconnect Delivery](#disconnect-delivery)); note it is a JSON number, the one deliberate exception to the string-64-bit rule |

## Error Codes

Errors are returned as `Error` messages; `code` is a string from the table below (not an enum). This table mirrors the `Error.code` comment in `proto/messageloop/shared/v2/errors.proto`.

| Code | Type | Description |
| --- | --- | --- |
| `AUTH_REQUIRED` | `auth_error` | Authentication required but no token (or no auth proxy) |
| `AUTH_ERROR` | `auth_error` | Authentication failed (bad token, or auth proxy error) |
| `NAMESPACE_REQUIRED` | `auth_error` | No namespace resolved at connect: the auth proxy returned none and no static `server.namespace` is configured; followed by disconnect 3500 |
| `NAMESPACE_MISMATCH` | `acl_error` | Channel is outside the session's namespace (subscribe/publish/RPC/survey/presence) |
| `VERSION_UNSUPPORTED` | `version_error` | Connect `version` generation is not supported (only generation 2 is accepted); followed by disconnect 3514 |
| `BAD_REQUEST` | `client_error` / `request_error` | Frame could not be decoded (`client_error`), or the request itself is invalid — a malformed topic, an unknown or empty envelope, an invalid `rewind`/`since_time` pair, an oversized idempotency key, a presence-query/update channel problem, a SubRefresh item problem (`request_error`) |
| `PERMISSION_DENIED` | `acl_error` | Operation blocked by ACL rule |
| `POLICY_DENIED` | `policy_error` | Channel policy refusal: a presence query on a `presence=false` channel (client protocol), or a Server API publish with `add_history=true` onto a history-disabled channel |
| `PATTERN_NOT_ROUTABLE` | `request_error` | Subscription pattern is not routable |
| `RATE_LIMITED` | `rate_limit` | Publish rate limit exceeded, a survey already in flight for the session, or survey rate limit exceeded |
| `NO_PROXY` | `request_error` | No proxy route matches the RPC method |
| `PROXY_ERROR` | `proxy_error` | Proxy call failed (including a SubRefresh backend failure, which does not revoke) |
| `RPC_TIMEOUT` | `timeout` | RPC forwarded to a proxy timed out |
| `RECOVER_FAILED` | `recover_error` | History recovery failed (subscription stays active) |
| `RECOVER_SKIPPED` | `recover_error` | History recovery skipped |
| `SURVEY_DISABLED` | `policy_error` | Client survey refused by channel policy (off by default) |
| `SURVEY_TOO_MANY_SUBSCRIBERS` | `survey_error` | Survey refused: subscriber count above the cap (client and Server API paths) |
| `SURVEY_FAILED` | `survey_error` | A survey answer could not be collected |
| `SURVEY_ANSWER_TOO_LARGE` | `survey_error` | A survey answer (or result) exceeded the size cap and was truncated |
| `INTERNAL_ERROR` | `server_error` | Internal server error while handling the request |
| `DISCONNECT_ERROR` | `transport_error` | Connection being terminated (carries `metadata.disconnect_code`) |

## Disconnect Codes

When the server closes a connection it sends a disconnect: a numeric code plus a short reason. Codes 3000 and 3500–3516 are defined; 3510 is intentionally unused. Clients should treat them as advisory — reconnect unless told not to.

| Code | Name | Reconnect | Description |
| --- | --- | --- | --- |
| 3000 | ConnectionClosed | Yes | Clean disconnect or network loss; the server cannot distinguish the two. WebSocket maps code 0 to close code 1000 |
| 3500 | InvalidToken | Yes | Invalid token, missing token when `require_auth` is enabled, or no namespace could be resolved |
| 3501 | BadRequest | Yes | Malformed protocol use: a frame before `connect`, or a second `Connect` on an authenticated connection (preceded by a `BAD_REQUEST` error frame) |
| 3502 | Stale | Yes | The session's ownership moved elsewhere: a cross-node takeover fenced this connection, a self-audit found this attachment stale, or a resume lost the lease claim |
| 3503 | ForceNoReconnect | No | Reserved for a no-reconnect disconnect explicitly requested through the Server API `Disconnect` call. The server has no internal trigger for it — shutdown draining uses 3516 |
| 3504 | ConnectionLimit | Yes | Per-user connection limit exceeded |
| 3505 | ChannelLimit | Yes | Per-client subscription limit exceeded (including oversubscribed Connect-time subscriptions) |
| 3506 | InappropriateProtocol | Yes | Reserved definition: transport cannot carry the data. No current server trigger point |
| 3507 | PermissionDenied | Yes | Reserved definition. No current server trigger point |
| 3508 | NotAvailable | Yes | Reserved definition. No current server trigger point |
| 3509 | TooManyErrors | Yes | Reserved definition. No current server trigger point |
| 3511 | IdleTimeout | Yes | No activity within the heartbeat idle timeout, or an unanswered server ping within `ping_timeout` |
| 3512 | SlowConsumer | Yes | The client cannot consume fast enough: outbound queue (either lane) full, or a write failure the server classifies as backpressure |
| 3513 | Internal | Yes | Connect path internal error (e.g. cluster state sync failed); the connection is force-closed — reconnect rather than retrying on the same connection |
| 3514 | UnsupportedVersion | No | Connect `version` generation not supported (only generation 2); upgrade the SDK before reconnecting |
| 3515 | ServerBusy | Yes | Admission control rejected the connect (connection/pending/rate ceilings) or a cluster resume slot was unavailable; follow the preceding `Redirect{SERVER_BUSY}`'s `retry_after_ms` |
| 3516 | ServerDraining | Yes | Server draining for shutdown (follow the preceding `Redirect{DRAIN}`'s `retry_after_ms`) or the session belongs to another cell (dial the preceding `Redirect{WRONG_CELL}`'s `endpoint`) |

### Disconnect Delivery

How the code and reason reach the client, per transport:

| Transport | Delivery |
| --- | --- |
| WebSocket | Close frame carrying the code and reason. Code 0 (clean close, no code) maps to close code 1000 |
| gRPC | One `DISCONNECT_ERROR` envelope on the stream, then the RPC ends with OK |
| QUIC | The `DISCONNECT_ERROR` envelope **and** a QUIC application error code equal to the numeric disconnect code |
| KCP | The `DISCONNECT_ERROR` envelope only |

The `DISCONNECT_ERROR` envelope is an `error` frame with `code: "DISCONNECT_ERROR"`, `type: "transport_error"`, the reason text in `message`, and the numeric code in `metadata.disconnect_code` (a JSON **number** — the one exception to the 64-bit-as-string rule). The envelope is best-effort with a 1-second write budget: when the subscriber's outbound stream is already congested, the frame may be lost entirely and the client sees only the transport-level close.

## JSON Encoding Rules

The JSON wire format is the protobuf JSON mapping with these settings (verified behavior, apply to every message):

- **Field names** are emitted in proto original form (snake_case). Input accepts both snake_case and lowerCamelCase.
- **64-bit integers are emitted as strings** and accepted as either strings or numbers on input. This applies to every 64-bit field: envelope `time`, `Message.publish_time`, `Position.offset`, `PresenceInfo.connected_at`, `PresenceEvent.gen`, and the like. JSON examples in this document follow the wire shape (`"offset": "42"`).
- **Default values are omitted**: `replay: false`, `truncated: false`, `resumed: false`, `ephemeral: false` appear on the wire as absent fields, not as `false`.
- **Unknown fields are discarded** on input. An unknown envelope member decodes to an empty envelope and is answered with the `BAD_REQUEST` soft error (see [InboundMessage](#inboundmessage-client--server)).
- **`payload.json` must be a JSON object**; arrays and scalars fail with `BAD_REQUEST` (`client_error`). Use `text` for non-object data.
- **JSON numbers are doubles**: integers above 2^53 lose precision at ingress (e.g. `9007199254740993` becomes `9007199254740992`). Put large identifiers in strings.
- **Non-zero enum values are emitted as the value name** (`"recover": "RECOVER_STATE_PENDING"`, presence `"action": "JOIN"`); zero values are omitted.
- **One deliberate exception**: `metadata.disconnect_code` in the `DISCONNECT_ERROR` envelope is a JSON **number**, because it lives inside a protobuf `Struct`.
- **Empty payloads are legal**: publishing `payload: {}` delivers `{"payload":{}}` to subscribers.
- **Frame types**: WebSocket text frames carry JSON, binary frames carry protobuf (`messageloop+proto` only); QUIC/KCP ALPN maps exactly `messageloop+proto` to protobuf, everything else (including no ALPN) to JSON.

## Limits

Default values; all are deployment-adjustable unless noted.

| Item | Default |
| --- | --- |
| Single frame limit (inbound and outbound, each counted after its own encoding) | 64 KiB |
| WebSocket / gRPC / QUIC / KCP write timeout per frame batch | 10 s |
| Recovery publications per Connect or Subscribe request (all channels shared) | 1000 |
| `rewind` clamp | Clamped to the same request recovery cap (default 1000); a clamped, filled window reports `truncated` |
| `idempotency_key` length | ≤ 128 bytes, else `BAD_REQUEST` |
| Idempotency window | 2 minutes per `(channel, key)` |
| Server API `GetHistory` default `limit` (no upper clamp) | 1000 |
| Presence snapshot entries (`presence_snapshot.clients`, Server API `GetPresence.clients` without the large-snapshot capability) | 256; channel policy `presence_snapshot_limit` overrides |
| Survey single answer / whole encoded result | 4 KiB / 256 KiB |
| Survey timeout | Clamped to [100 ms, min(policy cap or 5 s, 10 s)] |
| Survey concurrency / rate per session | 1 in flight; 1 per second |
| RPC timeout | 30 s |
| Idle timeout / server ping | 300 s; ping off by default. The probe period is a quarter of the idle timeout, so the effective window is at most 1.25×. With server ping enabled, `ping_timeout` defaults to `ping_interval`; one unanswered ping disconnects with 3511 |
| Connections per user | Unlimited by default; over-limit connects close with 3504 |
| Subscriptions per client | Unlimited by default; over-limit closes with 3505 (Connect-time initial subscriptions included) |
| Publish rate per session | Unlimited by default; over-limit answers `RATE_LIMITED` |
| Outbound queue lanes | Control 32 frames, Data 256 frames; full lane = 3512 |
| Broadcast batching | 32 messages / 16 KiB / 8 ms window; active from 256 local subscribers; on by default, `server.broadcast.enabled: false` disables |
| Presence batching | 64 events / 16 KiB / 100 ms window; off by default; writing the `server.presence_batching` block enables it |
| Admission control | 5000 handshake-completed-but-not-connected, 1000 new connects/s; total connections unlimited (explicit keys may cap them; over-limit = `Redirect{SERVER_BUSY}` + 3515) |
| Drain | `drain_window` 10 s plus a 5 s close grace; per-session `retry_after_ms` uniform in `[0, drain_window)` |
| Cluster resume limits | 2000 concurrent resumes per node; 50000 replay publications/s shared per node |
| Channel name | Whole string ≤ 255 bytes; each segment 1–64 bytes `[A-Za-z0-9_-]`; namespace `[a-z0-9-]{1,32}` |

## Server API

The Server API (`messageloop.server.v2.APIService`, gRPC) provides server-side operations on a dedicated listener (`server.api.addr`). All RPCs are unary.

| RPC | Description |
| --- | --- |
| `Publish` | Publish to channels and/or directed at sessions/users, with per-target results |
| `Disconnect` | Force-disconnect sessions; validates the disconnect code |
| `Subscribe` / `Unsubscribe` | Manage a session's subscriptions; the target session is notified via `subscribed` / `unsubscribed` |
| `Survey` | Ask a channel's subscribers; reports how many were asked |
| `GetPresence` | Channel presence with occupancy, truncation flag, and member data |
| `GetHistory` | Channel history in two read modes with pagination metadata |
| `GetChannels` | List active channels with subscriber counts |

### Publish

`PublishResponse` carries one `PublicationResult` per request publication, in request order. Each result echoes the caller's `Publication.id` and carries one `TargetResult` per attempted target (session and user-fanout targets first, then channels, in request order). A target result carries either the stream `position` (when the publication entered that channel's history) or an `error` — ACL denial (`PERMISSION_DENIED`), namespace violation, history-policy refusal of `add_history` (`POLICY_DENIED`), undeliverable session (`BAD_REQUEST` "session not found"), delivery failure (`INTERNAL_ERROR`), payload encode failure. Partial failure is therefore fully visible; the RPC itself fails only when the request is invalid. A session-directed target has no position by construction; a transient channel target succeeds without one. A publication whose payload cannot be encoded reports every named target with the failure; a publication with no destination attempts nothing and carries no targets. Directed session messages carry `publish_time` and metadata but no `client_info`, and never participate in the idempotency dedup.

### GetHistory

Two read modes:

- **since mode** (`latest=false`): reads ascending from `since.offset` (inclusive) up to `limit`. `next_since` = last returned offset + 1 (same epoch); an empty page echoes the requested `since`. `has_more` = the retained history still has entries newer than this page (more accurate than a `len == limit` heuristic). A non-empty `since.stream_epoch` must match the current epoch, else `FailedPrecondition`.
- **latest mode** (`latest=true`): ignores `since` and returns the newest `limit` retained publications, **still in ascending order**. `has_more` = older retained entries exist below the page. `next_since` is not set — to keep reading forward (newer), pass the page's oldest publication's offset + 1 as `since`. There is no backward-paging cursor.
- `gap` / `gap_reason` are reported truthfully in both modes (trimmed retention head, holes, epoch reset).

`HistoryPublication` has **no `id` field** — the publisher-supplied `Publication.id` is a request correlation key only (echoed in `PublicationResult`) and never enters the history read surface. Each entry carries `position`, `payload` (original variant), `time` (Unix ms; the original publish time), and `metadata`.

### GetPresence

`GetPresenceResponse` mirrors the client snapshot shape: `clients` (session-ID keyed, each a shared `PresenceInfo` with `data`), `occupancy` (total including truncated-away members), and `truncated` (true when `clients` was capped by the policy limit for callers without the `presence.large_snapshot` capability).

### Survey

`SurveyResponse` adds `asked`: the number of sessions that actually received the survey request (local sends plus every cluster node's sends; a failed node contributes 0 and reports its failure as an empty-`session_id` result row). Unanswered sessions appear nowhere — compare `results` against `asked` to see non-response. Without the `survey.bypass_gate` capability the same subscriber-count gate as the client survey applies (`ResourceExhausted` above the cap).

### Disconnect

`code` is validated: valid values are 0 (unspecified → clients see a clean close), 3000, and 3500–3516; anything else is rejected with `InvalidArgument`. The chosen code and reason are what the client's disconnect delivery carries (see [Disconnect Delivery](#disconnect-delivery)); use 3503 here for an explicit "do not reconnect" instruction — the server itself never issues 3503 internally.

### Subscribe / Unsubscribe

Targeted at a session (or expanded per user within a namespace), returning the per-channel `results` map. Server-initiated subscriptions run the **same validation chain as client subscriptions** — namespace check, per-client subscription limit, subscribe ACL — and trigger the `$on_subscribed` / `$on_unsubscribed` proxy hooks; the target session is notified with `subscribed` / `unsubscribed { reason: SERVER_API }`. Out-of-scope channels for a restricted caller report `false` like any other failure.

## Auth Proxy Contract

When a proxy backend is configured, the server calls it for authentication, ACL decisions, RPC forwarding, lifecycle hooks, and Server API key verification. The wire contract is `messageloop.proxy.v2.ProxyService` (gRPC), or an HTTP backend posting protojson to the configured endpoint.

### Authenticate

`AuthenticateRequest` carries `client_id`, `token`, `client_type`, `session_id` (the client-supplied resume match key, if any), `remote_addr`, `headers`, and `query`:

- `headers` are the HTTP request headers of the connection handshake (canonical MIME-cased keys; a repeated header takes its first value), **unfiltered** — the full handshake header set including `Authorization`, `Cookie`, and `Origin`.
- `query` is the raw handshake query string without the leading `?`.
- Both fields are populated **only on the WebSocket transport** (the only HTTP-handshake transport); gRPC, QUIC, and KCP connections deliver them empty.
- The authentication result cache is keyed by `sha256(token)` only — it deliberately does not vary with headers or query, so cached verdicts are reused across handshakes carrying the same token.

`AuthenticateResponse.user_info` (`UserInfo`) carries **only `id` and `namespace`**. `namespace` scopes the session to a multi-tenant namespace: every client-visible channel must live under it; empty means the server falls back to its static `server.namespace`.

### ACL checks and RPC

`SubscribeAcl` / `PublishAcl` take `channel`, `token`, `user_id`, `session_id` and answer with an inline error when denying. `RPC` forwards the client RPC with the caller identity fields. Routing matches each call against configured `(channel, method)` glob routes; the **most specific pattern wins** (fewest wildcards; equally specific routes resolve in registration order). RPC method names are the client's `method` string; ACL checks route under the fixed method names `"subscribe"` and `"publish"`.

### Lifecycle hooks

The four hooks carry an explicit `SessionIdentity` block — `session_id`, `user_id`, `client_id` (the Connect field), `client_type`, and `namespace`. `user_id` and `client_id` are empty for a connection that never completed authentication (only `OnDisconnected` can be emitted for those). `OnDisconnected` additionally carries the disconnect `code` and `reason`.

| Hook | Method name | Trigger | Receiver |
| --- | --- | --- | --- |
| `OnConnected` | `$on_connected` | After the session joined the hub | The proxy that answered `Authenticate`; only fired when the client carried a token (no token → no authentication → no hook) |
| `OnSubscribed` | `$on_subscribed` | After an explicit Subscribe succeeds, and after a Server API subscribe lands on this node | Routed by `(channel, $on_subscribed)` |
| `OnUnsubscribed` | `$on_unsubscribed` | After an explicit Unsubscribe, a Server API unsubscribe, or a SubRefresh ACL revocation | Routed by `(channel, $on_unsubscribed)` |
| `OnDisconnected` | `$on_disconnected` | Unconditionally at session close — including sessions that never completed authentication — synchronously, with a 5 s timeout, **before** the transport closes | Routed by `($on_disconnected)` with empty channel |

Trigger-timing asymmetries, stated as they behave: connect-time initial subscriptions and subscriptions restored by a cross-node resume do **not** fire `OnSubscribed`; `OnConnected` is token-conditional while `OnDisconnected` is unconditional (a backend can observe a disconnect for a session it never saw connect); and because `OnDisconnected` is synchronous and precedes the transport close, a slow hook backend delays the client's observed disconnect. Hook errors are ignored. A hook route never receives client RPCs: client RPC methods cannot begin with `$`.

### HTTP backend

An HTTP proxy backend POSTs the request as protojson to the endpoint with a per-method path suffix:

| Call | Path |
| --- | --- |
| `Authenticate` | `<endpoint>/authenticate` |
| `SubscribeAcl` | `<endpoint>/subscribe_acl` |
| `PublishAcl` | `<endpoint>/publish_acl` |
| `RPC` | `<endpoint>/rpc` |
| `OnConnected` | `<endpoint>/on_connected` |
| `OnSubscribed` | `<endpoint>/on_subscribed` |
| `OnUnsubscribed` | `<endpoint>/on_unsubscribed` |
| `OnDisconnected` | `<endpoint>/on_disconnected` |
| `AuthenticateAPIKey` | `<endpoint>/authenticate_api_key` |

A trailing slash on the configured endpoint is normalized before appending.

### Server API key verification

`AuthenticateAPIKey` verifies a Server API key presented by an API caller; it is activated by assigning a proxy entry (`api_auth: true`), not by routing. The reply's `APIKeyInfo` carries the backend-decided `key_id` (the unique ID, not a display name), the namespace scope, capability names, and `max_age_seconds`.

## Versioning Rules

- **The protocol generation is the only compatibility unit.** The decimal major before the first `.` of `connect.version` selects the generation; the server gate accepts only generation 2. Minor and patch segments carry no protocol meaning — they are version identifiers, nothing more.
- **The server and both official SDKs are released together.** New envelopes and fields land in a coordinated release of the server, the Go SDK, and the TypeScript SDK.
- **Old SDKs and mixed-version clusters are not supported.** A client build against another generation will not interoperate (the version gate rejects it), and there is no negotiation, no degradation mode, and no transition period. A client that merely ignores unknown fields has no guarantee of working against a newer server.
