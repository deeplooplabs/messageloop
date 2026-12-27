# MessageLoop TypeScript SDK

A TypeScript SDK for MessageLoop, supporting Node.js and browsers over WebSocket.

## Features

- WebSocket client for Node.js and browsers
- JSON and protobuf encoding
- Channel pub/sub and RPC
- Per-channel subscription tokens and streamed message recovery (`recover` + `cursor`/`fresh`, plus `rewind` / `sinceTime` start points)
- Presence: `onPresence` events, `onPresenceSnapshot`, and `presence(channel)` queries
- Client-initiated surveys (`survey`) and survey answering (`onSurvey` / `onSurveyRequest`)
- Server-initiated Ping answered with a same-id Pong
- Ack-aware publishing (`publishWithAck`)
- Subscription refresh (`subRefresh`)
- Automatic reconnection with session resumption
- Heartbeat and pong timeout handling
- Message helpers for JSON, text, and binary payloads

## Installation

```bash
npm install @messageloop/sdk
```

## Quick Start

```typescript
import {
  MessageLoopClient,
  createJSONMessage,
  setAutoSubscribe,
  setClientId,
  setEncoding,
} from "@messageloop/sdk";

const client = await MessageLoopClient.dial("ws://localhost:9080/ws", [
  setClientId("my-client"),
  setAutoSubscribe("chat.messages"),
  setEncoding("json"),
]);

client.onConnected((sessionId, resumed) =>
  console.log("Connected:", sessionId, "resumed:", resumed)
);
client.addMessageHandler((messages) => {
  for (const msg of messages) {
    console.log(msg.channel, msg.message.type, msg.message.data);
  }
});
client.onError((err) => console.error("Error:", err));

await client.publish(
  "chat.messages",
  createJSONMessage("chat.message", { text: "Hello!" })
);

const response = await client.rpc(
  "user.service",
  "GetUser",
  createJSONMessage("user.get", { userId: "123" }),
  { timeout: 5000 }
);
console.log("RPC:", response.data);

await client.close();
```

## Option Builders

| Builder | Default | Description |
|--------|---------|-------------|
| `setEncoding("json" \| "proto")` | `"json"` | Select wire encoding |
| `setClientId(string)` | auto-generated UUID | Set logical client ID |
| `setClientType(string)` | `"sdk"` | Set client type metadata |
| `setToken(string)` | `""` | Authentication token passed in `Connect` |
| `setVersion(string)` | `"2.0.0"` | Client version metadata (protocol generation; server rejects non-2) |
| `setAutoSubscribe(...channels)` | `[]` | Subscribe automatically on connect; each entry may be a channel name or `{ channel, token? }` |
| `setPingInterval(number)` | `30000` | Ping interval in milliseconds |
| `setPingTimeout(number)` | `10000` | Pong timeout in milliseconds |
| `setConnectTimeout(number)` | `30000` | Initial WebSocket connect timeout |
| `setRPCTimeout(number)` | `30000` | Default RPC timeout |
| `setEphemeral(boolean)` | `false` | Mark subscriptions as ephemeral |
| `setAutoReconnect(boolean)` | `true` | Enable or disable reconnect logic |
| `setReconnectDelay(initial, max)` | `1000`, `30000` | Configure reconnect backoff window |
| `setReconnectBackoff(initial, max, multiplier)` | `1000`, `30000`, `2` | Configure reconnect backoff window and multiplier |
| `setReconnectMaxAttempts(number)` | `0` | Maximum reconnect attempts, `0` = unlimited |
| `setDedupeByPosition(boolean)` | `false` | Deduplicate publications by delivery position (see "Position dedupe" below) |

## API Reference

### Create And Connect

- `MessageLoopClient.dial(url, options?)` - Connect and return a ready client

### Client Methods

- `close()` - Close the connection
- `subscribe(...channels)` - Subscribe to channels and **wait for the server's
  SubscribeAck**: the promise resolves only after the server has registered
  the subscriptions, so a publish issued afterwards (even from another
  connection) cannot race the subscription. Bounded by `rpcTimeout`; a
  rejected subscribe (matching error envelope), disconnect, or `close()`
  rejects immediately. Each argument is a channel name or
  `{ channel, token?, recover?, cursor?, fresh?, rewind?, sinceTime? }`. With
  `recover: true` the
  server streams the channel history as `Publication` envelopes with
  `replay=true` (delivered via the same `onMessage` / `addMessageHandler` path
  as live messages), followed by a `recover_complete` echoing the
  authoritative position. `cursor: { streamEpoch, offset }` is the resume
  hint; omitting it is a no-hint recover (the server resumes from its own
  record or skips). There is no "offset 0 means from the start": use
  `fresh: true` for an explicit from-the-start replay (Go SDK `WithRecover` /
  `WithFresh` parity). `rewind` (number) replays the newest N retained
  messages and `sinceTime` (bigint, Unix ms) replays from a timestamp before
  continuing live — both only apply to a subscription without a recovery
  position and are mutually exclusive (Go SDK `WithRewind` / `WithSinceTime`
  parity).
- `subscribeAsync(...channels)` - Subscribe without waiting for the
  SubscribeAck (best-effort): resolves as soon as the request is written, so
  a publish issued right after may still race the registration
- `unsubscribe(...channels)` - Unsubscribe and **wait for the server's
  UnsubscribeAck** (same wait/timeout semantics as `subscribe`); local
  bookkeeping and per-channel recovery offsets are dropped only once the
  server confirmed the removal
- `unsubscribeAsync(...channels)` - Unsubscribe without waiting for the
  UnsubscribeAck (best-effort)
- `publish(channel, message, transient?, options?)` - Publish a message to a
  channel (fire-and-forget). `options.token` carries a per-publish
  authorization token that the server forwards to the publish ACL proxy (Go
  SDK `WithPublishToken` parity); `options.excludeSelf` and
  `options.idempotencyKey` match `publishWithAck`.
- `publishWithAck(channel, message, options?)` - Publish and await the server
  ack; resolves with `{ id, offset }`, rejects on timeout or disconnect
  (`options.transient`, `options.timeout`, `options.excludeSelf`,
  `options.idempotencyKey`, `options.token`)
- `subRefresh(items)` - Ask the server to re-validate subscriptions; each
  item is `{ channel, token }` (the refreshed token, or an empty string to
  re-check without one) and resolves with `{ revoked: string[] }` — only
  channels the proxy explicitly denied are revoked; a backend failure keeps
  the subscription and surfaces as an error
- `updatePresence(channel, data)` - Replace this client's own presence
  member `data` on one exact tracked channel without leaving; resolves with
  the fresh post-update presence snapshot
- `rpc(channel, method, request, options?)` - Make an RPC call
- `presence(channel)` - Query the presence snapshot of an exact channel;
  resolves with `{ channel, clients, truncated, occupancy }`, rejects with a
  server-coded error
- `survey(channel, payload, timeoutMs?)` - Initiate a channel-scoped survey
  and await the aggregated `SurveyAnswer[]` (`sessionId`, `userId` read from
  `metadata.entries["user_id"]`, `payload`, `error`)
- `getSessionId()` - Get current session ID
- `getConnectionState()` - Get `disconnected`, `connecting`, `connected`, or `reconnecting`
- `isConnected()` - Check connection status
- `getSubscribedChannels()` - Get subscribed channels
- `disableAutoReconnect()` - Stop reconnect attempts
- `enableAutoReconnect()` - Re-enable reconnect attempts

### Event Handlers

Use the `add` series for new code: handlers can be registered in multiples and
each call returns a disposer for removal.

- `addMessageHandler(handler)` - Register a message handler; returns a function that removes it
- `addStateChangeHandler(handler)` - Observe connection state transitions; returns a function that removes it
- `removeMessageHandler(handler)` - Remove a message handler

The `onXxx` methods are single-slot convenience aliases (the last registration
wins). They are kept for backward compatibility; do not mix them with the `add`
series on the same event, or handlers may both fire and duplicate delivery.

- `onMessage(handler)` - Convenience alias for the single-slot message handler
- `onError(handler)` - Set the error handler
- `onConnected(handler)` - Set the connected handler; the handler receives
  `(sessionId, resumed)` where `resumed` mirrors `Connected.resumed` (true =
  the server resumed the previous session, so subscriptions and recovery
  state carried over; false = a fresh session was created)
- `onClosed(handler)` - Set the closed handler
- `onSubscribedChange(handler)` - Handle server-initiated subscription
  changes: fires when the Server API subscribed or unsubscribed this
  session, or a SubRefresh re-validation revoked a subscription (with the
  change `reason`). Client-initiated subscribe/unsubscribe never produce
  one — their own acks cover them
- `onSurvey(handler)` - Handle survey requests from the server. The handler
  receives `(requestId, request)` and returns the reply `Message` (sync or
  async); a thrown error is sent back as an error reply. With no handler
  registered, the request payload is echoed back unchanged (Go SDK parity).
- `onSurveyRequest(handler)` - Handle survey requests with the request
  channel: `(requestId, channel, request)`. Takes precedence over `onSurvey`.
- `onPresence(handler)` - Handle presence events (`{ channel, action,
  info, gen }`; `action` is `"JOIN"`, `"LEAVE"`, or `"UPDATE"`, and
  `info.data` carries the member's self-reported data)
- `onPresenceSnapshot(handler)` - Handle presence snapshots: the standalone
  envelope pushed right after `Connected`, the snapshots carried in
  `SubscribeAck`, and the snapshots returned by `presence()` /
  `updatePresence()`

Note: do not `await rpc() / survey() / presence()` synchronously inside
receive-loop callbacks (`onMessage`, `onPresence*`, `onSurvey*`) — those
calls wait on the caller's promise while the receive loop fills the pending
result, so a synchronous wait deadlocks. The same applies to
`subscribe()` / `unsubscribe()`.

### Subscription Effectiveness Contract

`subscribe()` and `unsubscribe()` are acked by default (the same
wait-for-ack precedent as `publishWithAck`): the promise resolves only after
the server's SubscribeAck / UnsubscribeAck — which echoes the request id —
has been processed, so code running after the `await` can rely on the server
having (un)registered the channels. `subscribeAsync()` and
`unsubscribeAsync()` are the explicit best-effort variants: they resolve when
the request has been written to the transport, trading the guarantee for zero
latency. The wait is bounded by `rpcTimeout` (`setRPCTimeout`); disconnects
and `close()` reject all in-flight waits. Internal reconnect resubscription
(`resubscribeAllChannels`) deliberately uses the non-waiting send path to
avoid waiting on the receive loop.

### Message Helpers

- `createJSONMessage(type, json)`
- `createTextMessage(type, text)`
- `createBinaryMessage(type, binary)`
- `createMessage(type, data)`
- `createData(contentType, value)`
- `dataAs(message)`

### Position Dedupe (optional)

`setDedupeByPosition(true)` enables optional deduplication of publications by
delivery position (PRR-14, default off). When enabled, every publication
message that carries a position is keyed by the triple
`(stream_epoch, channel, offset)` — the same key the server's at-least-once
delivery uses, not `Message.id` (ids repeat after an epoch reset). Within one
epoch, a channel offset at or below the highest offset already delivered is
suppressed, so server re-deliveries and replays of already-seen positions are
delivered only once, including entry-by-entry inside a batched publication
frame. Transient messages carry no position and are never deduplicated. The
seen set is in-process only (one high-water entry per `(epoch, channel)`),
never persisted, and deliberately survives reconnects: a resumed session's
replay of already-delivered offsets is deduplicated too — and so is a
deliberate full re-recover (`fresh` / `rewind`) of a channel whose offsets
were already seen.

### Manual Reconnects and Redirect

Only the SDK's **automatic** reconnection consumes a pending `Redirect`
envelope (S1M-06): that one reconnect waits at least `retry_after_ms` and,
when the endpoint has the same scheme as the current connection, dials the
endpoint once (the original URL is never overwritten, so the next reconnect
returns to it). A **manual** reconnect that the application performs itself
(after `close()` or a connection loss) does not consume the pending
`Redirect`: it neither waits for `retry_after` nor dials the Redirect
endpoint — it always dials the URL you give it.

## Examples

- `examples/node/client.ts` - Node.js WebSocket client example
- `examples/browser/index.html` - Browser example using the built SDK bundle

## Building

```bash
npm install
npm run build
```

## Testing

```bash
npm test
```

## Notes

- Node.js `>=18` is required. On Node.js `<21` the SDK uses the `ws` package
  (a runtime dependency); Node 21+ and browsers use the built-in WebSocket.
- Custom `headers` on `dial()` are honored in Node.js only (via `ws`); the
  browser WebSocket constructor does not support request headers.
- The SDK answers server-initiated Pings with a same-id Pong and treats them
  as liveness evidence: enable `server.heartbeat.ping_interval` only with SDK
  version 1.1.0+.
- Default values intentionally differ from the Go SDK in two ways (explicit
  decisions, not drift): `autoReconnect` defaults to `true` here (Go: `false`),
  and `connectTimeout` defaults to `30000ms` here (Go `DialTimeout`: `10000ms`).
- The current TypeScript SDK is WebSocket-based; it does not expose a gRPC transport.
- Even though the WebSocket path carries disconnect codes in the close frame,
  the dispatch face also recognizes a `DISCONNECT_ERROR` error envelope
  (`metadata.disconnect_code`, P1-21) and surfaces it as the same
  `DisconnectError` (numeric code + reason) the close-frame path produces —
  a prerequisite for the future non-WebSocket transports. Other error
  envelopes are unchanged.
- Run `npm run build` before opening the browser example because it imports from `dist/`.
