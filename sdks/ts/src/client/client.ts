import type { OutboundMessage } from "../proto/messageloop/client/v2/service_pb";
import type { SurveyRequest } from "../proto/messageloop/client/v2/service_pb";
import type { ReceivedMessage, Message } from "../message";
import type { ChannelOrSpec } from "../message";
import type { Transport } from "../transport/transport";
import type { Codec } from "../transport/codec/codec";
import type { ClientOptions, ClientOption } from "./options";
import type {
  ConnectionState,
  ConnectionStateChangeEvent,
  IClient,
  PresenceEvent,
  PresenceSnapshot,
  SubRefreshAck,
  SubRefreshItem,
  SurveyAnswer,
  GapNotice,
  RecoveryCompleteInfo,
  SubscriptionChange,
} from "./types";

import { WebSocketTransport } from "../transport/websocket";
import { DisconnectError, disconnectFromErrorEnvelope } from "./disconnect";
import { jsonCodec, protobufCodec } from "../transport/codec";
import {
  createConnectMessage,
  createSubscribeMessage,
  createUnsubscribeMessage,
  createPublishMessage,
  createRPCRequestMessage,
  createPingMessage,
  createPongMessage,
  createPresenceQueryMessage,
  createPresenceUpdateMessage,
  createSurveyRequestMessage,
  createSubRefreshMessage,
  createSurveyReplyMessage,
  parseOutboundMessage,
  payloadToMessage,
  createMessage,
  generateMessageId,
  presenceEventFromPB,
  presenceSnapshotFromPB,
  surveyAnswerFromPB,
  gapNoticeFromPB,
  recoveryCompleteFromPB,
  subscribedChangeFromPB,
  unsubscribedChangeFromPB,
} from "../message";

/**
 * Top-level error codes the server may use to reject a client survey without
 * echoing the request id (asynchronous worker failures).
 */
const surveyRejectCodes = new Set([
  "SURVEY_DISABLED",
  "SURVEY_TOO_MANY_SUBSCRIBERS",
  "BAD_REQUEST",
  "PERMISSION_DENIED",
  "RATE_LIMITED",
  "INTERNAL_ERROR",
]);

/**
 * Full-jitter reconnect delay for attempt `attempts` (0-based):
 *
 *   delay = random(0, min(maxMs, initialMs × multiplier^attempts))
 *
 * `r` is the injected uniform sample in [0,1) (production callers pass
 * Math.random()) so the computation stays a pure, testable function. Every
 * attempt samples independently: the upper bound still grows exponentially
 * with `attempts` up to `maxMs`, but simultaneous disconnects no longer
 * reconnect in lockstep. Degenerate inputs are defended: negative attempts
 * count as 0, a non-positive (or NaN) bound collapses to 0, and `r` outside
 * [0,1) is clamped into it.
 */
export function jitteredDelay(
  initialMs: number,
  multiplier: number,
  attempts: number,
  maxMs: number,
  r: number
): number {
  const n = attempts > 0 ? attempts : 0;
  let bound = initialMs * Math.pow(multiplier, n);
  if (bound > maxMs) {
    bound = maxMs;
  }
  if (!(bound > 0)) {
    // Covers non-positive and NaN bounds from degenerate inputs.
    return 0;
  }
  if (!(r >= 0)) {
    // Covers negative and NaN samples.
    r = 0;
  } else if (r >= 1) {
    r = 1 - Number.EPSILON / 2;
  }
  return bound * r;
}

/**
 * Transport scheme of a WebSocket URL: "ws" or "wss" (http/https accepted as
 * aliases). "" when the URL does not parse.
 */
function urlScheme(raw: string): string {
  try {
    const protocol = new URL(raw).protocol; // "ws:", "wss:", "http:", "https:"
    if (protocol === "ws:" || protocol === "http:") return "ws";
    if (protocol === "wss:" || protocol === "https:") return "wss";
    return "";
  } catch {
    return "";
  }
}

/**
 * Reconnect delay with Redirect support (S1M-06): the full-jitter delay,
 * raised to the most recent Redirect's retry_after_ms when one is pending
 * (`redirect` non-null). The server instruction is deliberately NOT capped by
 * maxMs — retry_after_ms outranks the client's own backoff ceiling. Without a
 * Redirect this is exactly jitteredDelay.
 */
export function reconnectDelay(
  initialMs: number,
  multiplier: number,
  attempts: number,
  maxMs: number,
  r: number,
  redirect: { retryAfterMs: number } | null
): number {
  const delay = jitteredDelay(initialMs, multiplier, attempts, maxMs, r);
  if (redirect && redirect.retryAfterMs > delay) {
    return redirect.retryAfterMs;
  }
  return delay;
}

/**
 * MessageLoop client for connecting to the messaging server.
 */
export class MessageLoopClient implements IClient {
  private transport: Transport | null = null;
  private codec: Codec;
  private options: ClientOptions;
  private sessionId: string | null = null;
  private isConnectedFlag = false;
  private isClosedFlag = false;
  private url: string = "";

  // Connection state
  private connectionState: ConnectionState = "disconnected";
  private autoReconnectEnabled = true;

  // Connect waiters (waitForConnection), settled by Connected or error envelope
  private connectWaitReject: ((err: Error) => void) | null = null;
  private connectError: Error | null = null;

  // Multi-handler support using Sets
  private messageHandlers: Set<(messages: ReceivedMessage[]) => void> =
    new Set();
  private stateChangeHandlers: Set<(event: ConnectionStateChangeEvent) => void> =
    new Set();

  // Legacy handlers (for backward compatibility)
  private messageHandler: ((messages: ReceivedMessage[]) => void) | null = null;
  private errorHandler: ((error: Error) => void) | null = null;
  private connectedHandler:
    | ((sessionId: string, resumed: boolean) => void)
    | null = null;
  private closedHandler: (() => void) | null = null;

  // Subscriptions: channel -> optional subscription token
  private subscribedChannels: Map<string, string> = new Map();

  // RPC pending requests
  private pendingRPC: Map<
    string,
    { resolve: (msg: Message) => void; reject: (err: Error) => void }
  > = new Map();

  // Publish pending acks (publishWithAck)
  private pendingPublish: Map<
    string,
    {
      // null when the caller disabled the ack timeout (timeout <= 0,
      // P1-20①): clearTimeout(null) is a no-op.
      timer: ReturnType<typeof setTimeout> | null;
      resolve: (ack: { id: string; offset: bigint }) => void;
      reject: (err: Error) => void;
    }
  > = new Map();

  // Subscribe/Unsubscribe pending acks (subscribe/unsubscribe), keyed by the
  // request id the server echoes back on the ack envelope
  private pendingSubAck: Map<
    string,
    {
      timer: ReturnType<typeof setTimeout> | null;
      resolve: () => void;
      reject: (err: Error) => void;
    }
  > = new Map();

  // Survey request handler; when unset survey requests are echoed back
  private surveyHandler: ((
    requestId: string,
    request: Message
  ) => Message | Promise<Message>) | null = null;

  // Survey request handler with the request channel; when set it takes
  // precedence over surveyHandler.
  private surveyRequestHandler: ((
    requestId: string,
    channel: string,
    request: Message
  ) => Message | Promise<Message>) | null = null;

  // Presence handlers
  private presenceHandler: ((event: PresenceEvent) => void) | null = null;
  private presenceSnapshotHandler: ((snap: PresenceSnapshot) => void) | null =
    null;

  // Catch-up gap notice handler (C6)
  private gapNoticeHandler: ((notice: GapNotice) => void) | null = null;

  // Per-channel recovery outcome handler (P0-3)
  private recoveryHandler: ((info: RecoveryCompleteInfo) => void) | null =
    null;

  // Server-initiated subscription change handler (PRR-11)
  private subscribedChangeHandler:
    | ((change: SubscriptionChange) => void)
    | null = null;

  // Presence query pending replies, keyed by the inbound message id
  private pendingPresence: Map<
    string,
    { resolve: (snap: PresenceSnapshot) => void; reject: (err: Error) => void }
  > = new Map();

  // SubRefresh pending replies (PRR-12), keyed by the inbound message id.
  // Per-item failures travel as separate error frames (onError), so the ack
  // is always the call's completion.
  private pendingSubRefresh: Map<
    string,
    { resolve: (ack: SubRefreshAck) => void; reject: (err: Error) => void }
  > = new Map();

  // Client-initiated surveys, keyed by the inbound message id; resolved by a
  // SurveyResult carrying the generated request id or by a top-level error.
  private pendingSurvey: Map<
    string,
    {
      requestId: string;
      resolve: (answers: SurveyAnswer[]) => void;
      reject: (err: Error) => void;
    }
  > = new Map();

  // Ping/Pong
  private pingTimer: ReturnType<typeof setInterval> | null = null;
  private pingTimeoutTimer: ReturnType<typeof setTimeout> | null = null;

  // Reconnection
  private reconnectAttempts = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private isReconnecting = false;
  /**
   * The most recent server-signalled disconnect. Its code decides whether a
   * reconnection is allowed at all (3503/3514 are terminal) and whether the
   * session id is still resumable (3500 says it is not).
   */
  private lastDisconnect: DisconnectError | null = null;

  /**
   * The most recent Redirect envelope guidance (S1M-06): the endpoint
   * suggestion, the mandated minimum reconnect delay and the reason
   * (recorded only — the SDK never branches on it). It is not an error and
   * does not change the connection state; the coded disconnect that follows
   * drives the normal reconnect flow. Consumed by the next reconnect attempt
   * and also cleared on any successful connection.
   */
  private redirect: {
    endpoint: string;
    retryAfterMs: number;
    reason: number;
  } | null = null;

  /**
   * The cell serving the current session, from Connected.cell_id (S1M-06).
   * Echoed back on resume Connects only — the SDK never interprets it
   * (WRONG_CELL routing is server-side, S1M-19).
   */
  private cellId: string = "";

  // Session resumption state
  private epoch: string = "";
  private channelOffsets: Map<string, bigint> = new Map();

  /**
   * Position-deduplication state (PRR-14, used only when
   * `dedupeByPosition` is on): the highest delivered offset per
   * `(stream_epoch, channel)` — the dedupe key is the delivery-position
   * triple, not Message.id (ids repeat after an epoch reset; transient
   * messages carry no position and are never deduplicated). Same-channel
   * publications are ordered (P1-19), so "at or below the high-water mark"
   * is exactly "already delivered once". The map lives in process memory for
   * the client's lifetime and is deliberately not reset on reconnect: a
   * resumed session's replay of already-seen offsets is deduplicated too.
   * One entry per (epoch, channel) — bounded, and never persisted.
   */
  private dedupeWatermarks: Map<string, bigint> = new Map();

  /**
   * Create a new MessageLoop client.
   * @param options - Client options
   */
  private constructor(options: ClientOptions) {
    this.options = options;
    this.codec = options.encoding === "proto" ? protobufCodec : jsonCodec;
    this.autoReconnectEnabled = options.autoReconnect;

    // Add auto-subscribe channels to subscribed set (token rides Connect).
    for (const spec of options.autoSubscribe) {
      const channel = typeof spec === "string" ? spec : spec.channel;
      const token = typeof spec === "string" ? "" : spec.token ?? "";
      this.subscribedChannels.set(channel, token);
    }
  }

  /**
   * Create a client and connect via WebSocket.
   * @param url - WebSocket URL
   * @param options - Client option setters
   * @returns Connected client instance
   */
  static async dial(
    url: string,
    options: ClientOption[] = []
  ): Promise<MessageLoopClient> {
    const opts = buildClientOptions(options);
    const codec = opts.encoding === "proto" ? protobufCodec : jsonCodec;

    const client = new MessageLoopClient(opts);
    client.url = url;
    client.setConnectionState("connecting");

    try {
      const transport = await WebSocketTransport.dial(url, codec, {
        timeout: opts.connectTimeout,
      });

      client.transport = transport;

      // Start receiving messages
      client.startMessageLoop();

      // Send Connect message to authenticate
      await client.connect();

      // Wait for connection
      await client.waitForConnection();

      return client;
    } catch (err) {
      client.setConnectionState("disconnected");
      // Attempt reconnection if enabled
      if (client.autoReconnectEnabled && !client.isClosedFlag) {
        client.attemptReconnect();
      }
      throw err;
    }
  }

  /**
   * Start the message receiving loop.
   */
  private startMessageLoop(): void {
    if (!this.transport) return;

    const receive = async () => {
      if (!this.transport || this.isClosedFlag) return;

      try {
        for await (const msg of this.transport.recv()) {
          this.handleMessage(msg);
        }
      } catch (err) {
        if (!this.isClosedFlag) {
          this.handleError(err instanceof Error ? err : new Error(String(err)));
        }
      }
    };

    receive();
  }

  /**
   * Wait for connection to be established.
   * Rejected by the Connected state, an error envelope received while
   * connecting, the client being closed, or the connect timeout.
   */
  private waitForConnection(): Promise<void> {
    return new Promise((resolve, reject) => {
      let settled = false;
      const settle = (fn: (...args: any[]) => void) => (...args: any[]) => {
        if (settled) return;
        settled = true;
        clearTimeout(timeout);
        this.connectWaitReject = null;
        fn(...args);
      };

      const timeout = setTimeout(
        settle(() => reject(new Error("Connection timeout"))),
        this.options.connectTimeout
      );

      this.connectWaitReject = settle((err: Error) => reject(err));

      const checkConnection = () => {
        if (settled) return;
        if (this.connectError) {
          const err = this.connectError;
          this.connectError = null;
          settle(() => reject(err))();
        } else if (this.isConnectedFlag) {
          settle(() => resolve())();
        } else if (this.lastDisconnect?.terminal || this.lastDisconnect?.rejectsResume) {
          // The server ended the handshake with a verdict: fail fast instead
          // of polling until the connect timeout expires.
          settle(() => reject(this.lastDisconnect as DisconnectError))();
        } else if (this.isClosedFlag) {
          settle(() => reject(new Error("Connection closed")))();
        } else {
          setTimeout(checkConnection, 100);
        }
      };

      checkConnection();
    });
  }

  /**
   * Handle an incoming message from the transport.
   */
  private handleMessage(msg: OutboundMessage): void {
    // Intercept the Redirect envelope before parseOutboundMessage (S1M-06):
    // it is migration guidance, not an error — record it without touching the
    // connection state or invoking any handler. The server follows it with a
    // coded disconnect (3515/3516) that drives the normal reconnect flow; if
    // no disconnect follows (abnormal ordering) the record is kept until the
    // next reconnect consumes it.
    if (msg.envelope.case === "redirect") {
      const r = msg.envelope.value;
      this.redirect = {
        endpoint: r.endpoint || "",
        retryAfterMs: typeof r.retryAfterMs === "number" ? r.retryAfterMs : 0,
        reason: r.reason ?? 0,
      };
      return;
    }

    const parsed = parseOutboundMessage(msg);

    switch (parsed.type) {
      case "connected": {
        this.sessionId = parsed.data.sessionId || null;
        this.epoch = parsed.data.streamEpoch || "";
        // Record the serving cell (S1M-06) so resume Connects echo it back
        // in Connect.cell_id. The SDK only echoes the value, never
        // interprets it.
        this.cellId = parsed.data.cellId || "";
        const resumed = parsed.data.resumed || false;
        this.isConnectedFlag = true;
        this.reconnectAttempts = 0;
        this.isReconnecting = false;
        // A live connection is the new baseline: a verdict from the previous
        // connection must not decide the next reconnection episode, and any
        // pending Redirect guidance was meant for the reconnect that just
        // succeeded — clear it all.
        this.lastDisconnect = null;
        this.redirect = null;
        this.connectWaitReject = null;
        this.connectError = null;

        // The server's Connected.subscriptions is authoritative: replace the
        // local map unconditionally (even with an empty list) so channels
        // dropped server-side are forgotten before resubscribeAllChannels.
        // When the server omits the subscription token (e.g. an older
        // broker), fall back to the locally known token so resubscribes keep
        // it across reconnects.
        const serverSubs: { channel: string; token: string }[] = (
          parsed.data.subscriptions || []
        )
          .filter(
            (sub: any) =>
              sub && typeof sub.channel === "string" && sub.channel.length > 0
          )
          .map((sub: any) => ({
            channel: sub.channel,
            token:
              typeof sub.token === "string" && sub.token
                ? sub.token
                : this.subscribedChannels.get(sub.channel) || "",
          }));
        this.subscribedChannels = new Map(
          serverSubs.map((sub) => [sub.channel, sub.token])
        );

        // v2 delivers no recovery batches on Connected: any recovery replay
        // arrives as streamed publication envelopes (MessageBatch, replay=true) followed by
        // one RecoverComplete per channel after the bare Connected frame.
        // Presence snapshots ride separate Presence envelopes.

        // Update connection state
        const wasReconnecting = this.connectionState === "reconnecting";
        this.setConnectionState("connected");

        // Resubscribe to channels after reconnection only if session was not resumed
        if (wasReconnecting && !resumed && this.subscribedChannels.size > 0) {
          this.resubscribeAllChannels();
        }

        // Start ping loop
        this.startPingLoop();

        // Notify connected handler
        if (this.connectedHandler && this.sessionId) {
          this.connectedHandler(this.sessionId, resumed);
        }
        break;
      }

      case "subscribeAck": {
        // Resolve the waiting subscribe() caller first: the ack's envelope
        // id echoes the request id, so the caller resumes only after the
        // server has registered the subscriptions. The local write-back
        // below is then merely bookkeeping.
        const pendingSub = this.pendingSubAck.get(parsed.id);
        if (pendingSub) {
          this.pendingSubAck.delete(parsed.id);
          if (pendingSub.timer) clearTimeout(pendingSub.timer);
          pendingSub.resolve();
        }

        // Keep/update the local subscription set. When the server omits the
        // subscription token, fall back to the locally known token (same
        // rule as the Connected handler).
        const ackSubs: { channel: string; token: string }[] = (
          parsed.data.subscriptions || []
        )
          .filter(
            (sub: any) =>
              sub && typeof sub.channel === "string" && sub.channel.length > 0
          )
          .map((sub: any) => ({
            channel: sub.channel,
            token:
              typeof sub.token === "string" && sub.token
                ? sub.token
                : this.subscribedChannels.get(sub.channel) || "",
          }));
        for (const sub of ackSubs) {
          this.subscribedChannels.set(sub.channel, sub.token);
        }

        // v2 delivers no recovery batches on SubscribeAck: the per-channel
        // replay stream (publication frames replay=true + RecoverComplete) follows
        // the bare ack. Presence snapshots still ride the ack; dispatch them
        // after the subscription write-back above.
        for (const snap of parsed.data.presence || []) {
          this.dispatchPresenceSnapshot(presenceSnapshotFromPB(snap));
        }
        break;
      }

      case "unsubscribeAck": {
        // Same contract as the subscribeAck above, for unsubscribe(): the
        // ack's envelope id echoes the request id, and its channels list the
        // channels of the request that were successfully unsubscribed.
        const pendingUnsub = this.pendingSubAck.get(parsed.id);
        if (pendingUnsub) {
          this.pendingSubAck.delete(parsed.id);
          if (pendingUnsub.timer) clearTimeout(pendingUnsub.timer);
          pendingUnsub.resolve();
        }

        // Local bookkeeping mirrors the Go SDK handleUnsubscribeAck: the
        // channels and their recovery offsets are dropped only once the
        // server confirmed the removal, so a later resubscribe + reconnect
        // cannot replay stale history.
        for (const channel of parsed.data.channels || []) {
          if (typeof channel === "string" && channel.length > 0) {
            this.subscribedChannels.delete(channel);
            this.channelOffsets.delete(channel);
          }
        }
        break;
      }

      case "publication": {
        this.deliverMessages(parsed.data.messages || []);
        break;
      }

      case "rpcReply": {
        const id = parsed.id;
        const pending = this.pendingRPC.get(id);
        if (pending) {
          this.pendingRPC.delete(id);
          const reply = parsed.data;
          if (reply.error) {
            const err = new Error(reply.error.message || "RPC error");
            (err as any).code = reply.error.code;
            pending.reject(err);
          } else {
            const respMsg = reply.payload ? payloadToMessage(reply.payload, id) : createMessage("rpc.reply", { contentType: "", type: "binary" });
            pending.resolve(respMsg);
          }
        }
        break;
      }

      case "publishAck": {
        // The server echoes the publish message id on the envelope and in
        // PublishAck.id: resolve the matching pending publishWithAck. Only a
        // set position offset is authoritative; an unset position (transient
        // / no-history) yields 0n.
        const pending = this.pendingPublish.get(parsed.id);
        if (pending) {
          this.pendingPublish.delete(parsed.id);
          if (pending.timer) clearTimeout(pending.timer);
          pending.resolve({
            id: parsed.data.id,
            offset: parsed.data.position?.offset ?? 0n,
          });
        }
        break;
      }

      case "recoverComplete": {
        // RecoverComplete echoes the authoritative position for exactly one
        // recovered channel: write it back so the next reconnect resumes from
        // the server-confirmed cursor. An unset position never creates or
        // wipes a cursor ("0 means from the start" is forbidden). The
        // outcome (truncated/gap/gap_reason) is dispatched to
        // onRecoveryComplete (P0-3): dropping it left an uncoverable
        // recovery invisible to the application.
        const rc = parsed.data;
        if (rc && rc.channel) {
          if (rc.position && rc.position.offset !== undefined) {
            this.channelOffsets.set(rc.channel, rc.position.offset);
          }
          if (this.recoveryHandler) {
            this.recoveryHandler(recoveryCompleteFromPB(rc));
          }
        }
        break;
      }

      case "presenceSnapshot": {
        // A same-id snapshot resolves a pending PresenceQuery; snapshot
        // replies without a pending match (pushed after Connected) are simply
        // dispatched to onPresenceSnapshot.
        const pending = this.pendingPresence.get(parsed.id);
        if (pending) {
          this.pendingPresence.delete(parsed.id);
          const snap = presenceSnapshotFromPB(parsed.data);
          this.dispatchPresenceSnapshot(snap);
          pending.resolve(snap);
        } else if (parsed.data) {
          this.dispatchPresenceSnapshot(presenceSnapshotFromPB(parsed.data));
        }
        break;
      }

      case "presenceEvent": {
        // Unknown actions are still delivered.
        if (this.presenceHandler) {
          this.presenceHandler(presenceEventFromPB(parsed.data));
        }
        break;
      }

      case "presenceBatch": {
        // A batched presence frame (server.presence_batching, S1M-22): the
        // server merged one channel's join/leave window into one wire
        // frame. Batching is transparent to the application — each event is
        // fed through the same presence handler as a single-event frame, in
        // batch order (the server orders a batch by occupancy generation),
        // so the only visible effect is a lower frame rate. An empty batch
        // calls nothing.
        if (this.presenceHandler) {
          for (const ev of parsed.data.events || []) {
            if (ev) {
              this.presenceHandler(presenceEventFromPB(ev));
            }
          }
        }
        break;
      }

      case "gapNotice": {
        // A catch-up hole notification (C6): informational only — it never
        // enters the message stream and never advances the channel cursor.
        // Without a handler it is silently ignored; it must never reach the
        // "Unknown message type" error path.
        if (this.gapNoticeHandler) {
          this.gapNoticeHandler(gapNoticeFromPB(parsed.data));
        }
        break;
      }

      case "subscribed": {
        // Server-initiated subscription addition (PRR-11): the Server API
        // subscribed this session. The entries enter the local bookkeeping
        // (a later reconnect resubscribes to them) before the handler runs.
        this.handleSubscribed(parsed.data);
        break;
      }

      case "unsubscribed": {
        // Server-initiated subscription removal (PRR-11): a Server API
        // unsubscribe or a SubRefresh ACL revocation. The channels leave the
        // local bookkeeping (mirroring the unsubscribeAck case) before the
        // handler runs.
        this.handleUnsubscribed(parsed.data);
        break;
      }

      case "subRefreshAck": {
        // A same-id ack resolves a pending SubRefresh with the revoked list
        // (PRR-12); acks without a pending match (stale, or after a
        // close/disconnect cleanup) are dropped. Per-item failures traveled
        // as separate error frames, so the ack is the call's completion.
        const pending = this.pendingSubRefresh.get(parsed.id);
        if (pending) {
          this.pendingSubRefresh.delete(parsed.id);
          pending.resolve({ revoked: parsed.data?.revoked ?? [] });
        }
        break;
      }

      case "ping": {
        // The server probes us: answer with a Pong carrying the same id
        // (an empty id still gets a Pong) and treat the exchange as
        // liveness: clear the client's own pong deadline so a server that
        // is actively probing is not killed by our pingTimeout.
        const pong = createPongMessage(parsed.id);
        this.send(pong).catch(() => {
          // Ignore send failures on the pong path
        });
        if (this.pingTimeoutTimer) {
          clearTimeout(this.pingTimeoutTimer);
          this.pingTimeoutTimer = null;
        }
        break;
      }

      case "surveyResult": {
        this.handleSurveyResult(parsed.data);
        break;
      }

      case "surveyRequest": {
        this.handleSurveyRequest(parsed.data);
        break;
      }

      case "pong": {
        if (this.pingTimeoutTimer) {
          clearTimeout(this.pingTimeoutTimer);
          this.pingTimeoutTimer = null;
        }
        break;
      }

      case "error": {
        // DISCONNECT_ERROR envelope (PRR-14, P1-21): on transports without a
        // close frame the server explains the hangup with an error envelope
        // carrying the numeric disconnect code in metadata.disconnect_code.
        // Unify it into the same DisconnectError the WebSocket close-frame
        // path produces (numeric code + reason) so the reconnect policy
        // (terminal / rejectsResume) and the application see one error shape.
        // Every other error envelope — and a DISCONNECT_ERROR with missing or
        // malformed metadata — keeps the plain-error behavior below.
        const disconnect = disconnectFromErrorEnvelope(parsed.data);
        const error: Error = disconnect ?? new Error(parsed.data.message || "Server error");
        if (!disconnect) {
          (error as any).code = parsed.data.code;
          (error as any).type = parsed.data.type;
        } else {
          // Record the verdict before routing so both the connecting
          // fail-fast below (which bypasses handleError) and the reconnect
          // policy can read it.
          this.lastDisconnect = disconnect;
        }

        // The server echoes the request id on error envelopes: route to the
        // pending RPC so the caller fails fast instead of waiting for the
        // rpcTimeout.
        if (parsed.id) {
          const pending = this.pendingRPC.get(parsed.id);
          if (pending) {
            this.pendingRPC.delete(parsed.id);
            pending.reject(error);
            break;
          }
          // The server echoes the publish request id on rejection envelopes
          // too (RATE_LIMITED, ACL denials, namespace rejects): route them
          // to the pending publish so publishWithAck fails fast with the
          // real code instead of hanging for the full rpcTimeout (P1-20④).
          const pendingPublish = this.pendingPublish.get(parsed.id);
          if (pendingPublish) {
            this.pendingPublish.delete(parsed.id);
            if (pendingPublish.timer) clearTimeout(pendingPublish.timer);
            pendingPublish.reject(error);
            break;
          }
        }

        // Fail the pending subscribe/unsubscribe with the matching id, if
        // any (same fail-fast rule).
        if (parsed.id && this.pendingSubAck.has(parsed.id)) {
          const pendingSub = this.pendingSubAck.get(parsed.id)!;
          this.pendingSubAck.delete(parsed.id);
          if (pendingSub.timer) clearTimeout(pendingSub.timer);
          pendingSub.reject(error);
          break;
        }

        // Fail the pending presence query with the matching id, if any.
        if (parsed.id && this.pendingPresence.has(parsed.id)) {
          const pending = this.pendingPresence.get(parsed.id)!;
          this.pendingPresence.delete(parsed.id);
          pending.reject(error);
          break;
        }

        // Fail the pending survey with the matching id, if any. When the
        // error has no id and the code is a survey rejection code, deliver
        // it to the single in-flight survey (the server allows one in-flight
        // survey per session).
        if (parsed.id) {
          const pending = this.pendingSurvey.get(parsed.id);
          if (pending) {
            this.pendingSurvey.delete(parsed.id);
            pending.reject(error);
            break;
          }
        } else if (
          this.pendingSurvey.size === 1 &&
          surveyRejectCodes.has(parsed.data.code)
        ) {
          for (const [id, pending] of this.pendingSurvey) {
            this.pendingSurvey.delete(id);
            pending.reject(error);
          }
          break;
        }

        if (this.connectionState === "connecting") {
          // Fail the pending connect with the real reason (e.g. invalid token)
          // instead of a generic 30s "Connection timeout".
          this.notifyError(error);
          if (this.connectWaitReject) {
            this.connectWaitReject(error);
          } else {
            this.connectError = error;
          }
          break;
        }

        if (disconnect) {
          // Connected state, disconnect verdict: the server is hanging up
          // (the transport close follows). Feed it through the same path a
          // transport-level DisconnectError takes — notify the handler and
          // run the reconnect flow — instead of treating it as a benign
          // application-level error.
          this.handleError(disconnect);
          break;
        }

        // Connected state: this is an application-level error (ACL denial,
        // server-side RPC failure, ...). Notify the handler but do not tear
        // down the connection.
        this.notifyError(error);
        break;
      }
    }
  }

  /**
   * Convert messages to ReceivedMessage format, track per-channel offsets for
   * session resumption (live messages only), and deliver them to all
   * registered handlers. Replay and live messages share this single consumer
   * path (§5); a replayed run waits for the RecoverComplete position instead
   * of advancing the cursor mid-replay.
   */
  private deliverMessages(msgs: Array<{
    id: string;
    channel: string;
    position?: { streamEpoch: string; offset?: bigint };
    replay?: boolean;
    publishTime?: bigint;
    clientInfo?: { userId: string; clientId: string; sessionId: string } | null;
    payload?: any;
  }>): void {
    const messages: ReceivedMessage[] = [];
    for (const m of msgs) {
      // Live (non-replay) messages advance the per-channel cursor; replayed
      // messages let RecoverComplete set it.
      if (!m.replay && m.position?.offset !== undefined && m.channel) {
        this.channelOffsets.set(m.channel, m.position.offset);
      }
      // Position dedupe (PRR-14, dedupeByPosition): evaluated per message so
      // a batched publication frame is deduplicated entry by entry. Messages
      // without a position (transient) are never deduplicated.
      if (
        this.options.dedupeByPosition &&
        m.channel &&
        m.position?.offset !== undefined
      ) {
        if (!this.shouldDeliverPosition(m.position.streamEpoch || "", m.channel, m.position.offset)) {
          continue;
        }
      }
      messages.push({
        id: m.id,
        channel: m.channel,
        offset: m.position?.offset ?? 0n,
        offsetSet: m.position?.offset !== undefined,
        replay: m.replay || false,
        publishTime: m.publishTime ?? 0n,
        clientInfo: m.clientInfo
          ? { userId: m.clientInfo.userId, clientId: m.clientInfo.clientId, sessionId: m.clientInfo.sessionId }
          : null,
        message: m.payload ? payloadToMessage(m.payload, m.id) : createMessage("messageloop.message", { contentType: "", type: "binary" }),
      });
    }

    if (messages.length > 0) {
      // Notify legacy handler — contained like the multicast loop below
      // (P1-20③): an application bug in onMessage used to propagate up
      // through handleMessage into the receive loop's catch, which tore
      // the connection down (and rejected every in-flight acked call) as
      // if the transport had failed.
      if (this.messageHandler) {
        try {
          this.messageHandler(messages);
        } catch {
          // Ignore handler errors
        }
      }
      // Notify all registered handlers
      for (const handler of this.messageHandlers) {
        try {
          handler(messages);
        } catch {
          // Ignore handler errors
        }
      }
    }
  }

  /**
   * Dispatch one already-converted presence snapshot to the handler, if any.
   */
  private dispatchPresenceSnapshot(snap: PresenceSnapshot): void {
    if (!this.presenceSnapshotHandler) return;
    this.presenceSnapshotHandler(snap);
  }

  /**
   * Position-deduplication gate (PRR-14, only called when
   * `dedupeByPosition` is on): true when the message at
   * `(epoch, channel, offset)` should be delivered. The seen set is a
   * high-water mark per (epoch, channel): within one broker epoch,
   * same-channel publications are ordered (P1-19), so an offset at or below
   * the mark was already delivered once — a server re-delivery or a replay
   * of a seen position — and is suppressed; a higher offset (or a new epoch,
   * whose key differs) is delivered and raises the mark. Memory stays
   * bounded at one entry per (epoch, channel); nothing is persisted.
   */
  private shouldDeliverPosition(
    epoch: string,
    channel: string,
    offset: bigint
  ): boolean {
    const key = `${epoch}\u0000${channel}`;
    const seen = this.dedupeWatermarks.get(key);
    if (seen !== undefined && offset <= seen) {
      return false;
    }
    this.dedupeWatermarks.set(key, offset);
    return true;
  }

  /**
   * Route a SurveyResult envelope to the pending survey with the matching
   * request id, if any, and remove the entry. Results that arrive after the
   * pending survey was cleaned up (close, disconnect) are dropped. When the
   * SurveyResult itself carries an error, the answers (if any) are attached
   * to the rejected error's `answers` property.
   */
  private handleSurveyResult(result: any): void {
    if (!result || !result.requestId) return;

    for (const [id, pending] of this.pendingSurvey) {
      if (pending.requestId === result.requestId) {
        this.pendingSurvey.delete(id);
        const answers = (result.answers || []).map(surveyAnswerFromPB);
        if (result.error) {
          const err = new Error(result.error.message || "Survey error");
          (err as any).code = result.error.code;
          (err as any).answers = answers;
          pending.reject(err);
        } else {
          pending.resolve(answers);
        }
        return;
      }
    }
  }

  /**
   * Reject all pending presence queries, surveys and SubRefresh calls: the
   * connection is gone, no reply will arrive.
   */
  private rejectPendingPresenceAndSurveys(): void {
    for (const [_, pending] of this.pendingPresence) {
      pending.reject(new Error("Connection closed"));
    }
    this.pendingPresence.clear();
    for (const [_, pending] of this.pendingSurvey) {
      pending.reject(new Error("Connection closed"));
    }
    this.pendingSurvey.clear();
    for (const [_, pending] of this.pendingSubRefresh) {
      pending.reject(new Error("Connection closed"));
    }
    this.pendingSubRefresh.clear();
  }

  /**
   * Notify the registered error handler only.
   */
  private notifyError(err: Error): void {
    if (this.errorHandler) {
      this.errorHandler(err);
    }
  }

  /**
   * Handle a survey request from the server: dispatch to the onSurveyRequest
   * handler (with the request channel), fall back to the onSurvey handler
   * (without channel), or echo the request payload back when no handler is
   * set (the SDK answering side).
   */
  private handleSurveyRequest(req: SurveyRequest): void {
    const requestId = req.requestId;
    const channel = req.channel || "";
    const reqMsg = req.payload
      ? payloadToMessage(req.payload, "")
      : createMessage("messageloop.message", { contentType: "", type: "binary" });

    if (this.surveyRequestHandler) {
      Promise.resolve()
        .then(() => this.surveyRequestHandler!(requestId, channel, reqMsg))
        .then((reply) => this.sendSurveyReply(requestId, reply, null))
        .catch((err) =>
          this.sendSurveyReply(requestId, null, err instanceof Error ? err : new Error(String(err)))
        );
      return;
    }

    if (!this.surveyHandler) {
      this.sendSurveyReply(requestId, reqMsg, null).catch(() => {
        // Ignore send failures on the default echo path
      });
      return;
    }

    Promise.resolve()
      .then(() => this.surveyHandler!(requestId, reqMsg))
      .then((reply) => this.sendSurveyReply(requestId, reply, null))
      .catch((err) =>
        this.sendSurveyReply(requestId, null, err instanceof Error ? err : new Error(String(err)))
      );
  }

  /**
   * Send a SurveyReply for the given request id.
   * @param reply - Reply message, or null when the reply carries an error.
   * @param replyErr - Optional error carried in the reply's error field.
   */
  private async sendSurveyReply(
    requestId: string,
    reply: Message | null,
    replyErr: Error | null
  ): Promise<void> {
    const msg = createSurveyReplyMessage(
      requestId,
      reply,
      replyErr
        ? {
            code: "SURVEY_REPLY_ERROR",
            type: "survey_error",
            message: replyErr.message,
          }
        : undefined
    );
    await this.send(msg);
  }

  /**
   * Handle an error.
   */
  private handleError(err: Error): void {
    // Record the server's verdict before anything else: the reconnect policy
    // reads it, and the transport surfaces it as a DisconnectError.
    if (err instanceof DisconnectError) {
      this.lastDisconnect = err;
    }
    this.notifyError(err);

    // Trigger reconnection for connection errors
    if (
      this.autoReconnectEnabled &&
      !this.isClosedFlag &&
      !this.isReconnecting &&
      this.connectionState === "connected"
    ) {
      this.handleDisconnect();
    }
  }

  /**
   * Set the connection state and notify handlers.
   */
  private setConnectionState(newState: ConnectionState): void {
    const previousState = this.connectionState;
    if (previousState === newState) return;

    this.connectionState = newState;

    // Notify state change handlers
    const event: ConnectionStateChangeEvent = {
      previousState,
      newState,
    };
    for (const handler of this.stateChangeHandlers) {
      try {
        handler(event);
      } catch {
        // Ignore handler errors
      }
    }
  }

  /**
   * Handle unexpected disconnect.
   */
  private handleDisconnect(): void {
    this.isConnectedFlag = false;
    this.stopPingLoop();

    // Reject pending publish acks: the connection is gone, no ack will arrive.
    for (const [_, pending] of this.pendingPublish) {
      if (pending.timer) clearTimeout(pending.timer);
      pending.reject(new Error("Connection closed"));
    }
    this.pendingPublish.clear();

    // Reject pending subscribe/unsubscribe acks: the connection is gone, no
    // ack will arrive.
    for (const [_, pending] of this.pendingSubAck) {
      if (pending.timer) clearTimeout(pending.timer);
      pending.reject(new Error("Connection closed"));
    }
    this.pendingSubAck.clear();

    // Reject pending presence queries and surveys: the connection is gone,
    // no reply will arrive.
    this.rejectPendingPresenceAndSurveys();

    this.setConnectionState("disconnected");

    // Attempt reconnection if enabled
    if (this.autoReconnectEnabled && !this.isClosedFlag) {
      this.attemptReconnect();
    }
  }

  /**
   * Attempt to reconnect with exponential backoff.
   */
  private attemptReconnect(): void {
    if (this.isReconnecting || this.isClosedFlag) return;

    // Terminal disconnects (3503 do-not-reconnect, 3514 upgrade required) end
    // the loop instead of burning every attempt against a server that already
    // gave its final answer.
    if (this.lastDisconnect?.terminal) {
      this.setConnectionState("disconnected");
      return;
    }
    // A refused resume (3500: bad token, or another user's / another
    // namespace's session) cannot succeed by presenting the same session id
    // again — degrade the next attempt to a fresh session.
    if (this.lastDisconnect?.rejectsResume) {
      this.sessionId = null;
    }

    // Check max attempts
    if (
      this.options.reconnectMaxAttempts > 0 &&
      this.reconnectAttempts >= this.options.reconnectMaxAttempts
    ) {
      this.setConnectionState("disconnected");
      return;
    }

    this.isReconnecting = true;
    this.setConnectionState("reconnecting");

    // Consume the most recent Redirect once per attempt (S1M-06): its
    // retry_after_ms raises the delay above the jittered value — deliberately
    // not capped by reconnectMaxDelay, because a server instruction outranks
    // the client's own backoff ceiling — and its endpoint steers this one
    // dial (reconnect resolves it against the original URL). Without a
    // Redirect the delay is the unchanged full-jitter value.
    const redirect = this.takeRedirect();

    // Calculate delay with full jitter: every attempt samples its own delay
    // uniformly from [0, min(max, initial × multiplier^attempts)); the bound
    // still grows exponentially with each failed attempt, but mass reconnects
    // after a node failure or rolling publish no longer share one rhythm.
    const delay = reconnectDelay(
      this.options.reconnectInitialDelay,
      this.options.reconnectBackoffMultiplier,
      this.reconnectAttempts,
      this.options.reconnectMaxDelay,
      Math.random(),
      redirect
    );

    this.reconnectAttempts++;
    const redirectEndpoint = redirect ? redirect.endpoint : "";

    this.reconnectTimer = setTimeout(() => {
      this.reconnect(redirectEndpoint).catch(() => {
        // Reconnect failed, will retry
      });
    }, delay);
  }

  /**
   * Consume the pending Redirect guidance, if any: it applies to exactly one
   * reconnect attempt (the next one) and is cleared on use. A successful
   * connection clears it independently (the "connected" handler).
   */
  private takeRedirect(): { endpoint: string; retryAfterMs: number } | null {
    const redirect = this.redirect;
    this.redirect = null;
    return redirect;
  }

  /**
   * Which URL the reconnect dial should target: the Redirect endpoint when
   * following is allowed (allowRedirect on and the endpoint's scheme equal to
   * the current connection's — ws↔ws, wss↔wss), otherwise the original URL. A
   * scheme-mismatched endpoint is ignored the same as allowRedirect=false.
   * The original URL is never overwritten, so following lasts for this one
   * dial only.
   */
  private redirectDialTarget(endpoint: string): string {
    if (!endpoint || !this.options.allowRedirect) return this.url;
    const current = urlScheme(this.url);
    if (current === "" || current !== urlScheme(endpoint)) return this.url;
    return endpoint;
  }

  /**
   * Perform reconnection. redirectEndpoint is the Redirect endpoint for this
   * one dial ("" when there is none): when following is permitted it is
   * dialed instead of the original URL, which is restored automatically
   * because it is never overwritten.
   */
  private async reconnect(redirectEndpoint = ""): Promise<void> {
    if (this.isClosedFlag || !this.url) {
      this.isReconnecting = false;
      return;
    }

    try {
      // Clean up old transport
      if (this.transport) {
        try {
          await this.transport.close();
        } catch {
          // Ignore cleanup errors
        }
        this.transport = null;
      }

      this.setConnectionState("connecting");

      // Create new transport, dialing the Redirect endpoint when following
      // is allowed (S1M-06); the original URL stays on the client, so the
      // next attempt targets it again.
      const transport = await WebSocketTransport.dial(
        this.redirectDialTarget(redirectEndpoint),
        this.codec,
        {
          timeout: this.options.connectTimeout,
        }
      );

      // The client may have been closed while dialing: do not resurrect it.
      if (this.isClosedFlag) {
        await transport.close();
        this.isReconnecting = false;
        return;
      }

      this.transport = transport;
      this.startMessageLoop();

      // Send connect message and wait for Connected (with timeout); a missing
      // reply falls through to the next retry instead of hanging forever.
      await this.connect();
      await this.waitForConnection();
    } catch {
      this.isReconnecting = false;
      // Schedule next attempt
      if (this.autoReconnectEnabled && !this.isClosedFlag) {
        this.attemptReconnect();
      }
    }
  }

  /**
   * Resubscribe to all channels after reconnection. The session was not
   * resumed, so every channel is re-subscribed with recover=true and the
   * recorded per-channel cursor so the server replays messages missed while
   * disconnected (Go SDK resumeSubscriptions parity).
   */
  private async resubscribeAllChannels(): Promise<void> {
    if (this.subscribedChannels.size === 0) return;

    const channels: ChannelOrSpec[] = Array.from(
      this.subscribedChannels,
      ([channel, token]) => {
        const offset = this.channelOffsets.get(channel);
        return {
          channel,
          token,
          recover: true,
          cursor:
            offset !== undefined
              ? { streamEpoch: this.epoch, offset }
              : undefined,
        };
      }
    );
    try {
      const msg = createSubscribeMessage(channels, this.options.ephemeral);
      await this.send(msg);
    } catch {
      // Ignore resubscribe errors
    }
  }

  /**
   * Start the ping loop.
   */
  private startPingLoop(): void {
    if (this.options.pingInterval === 0) return;

    this.pingTimer = setInterval(() => {
      this.sendPing();
    }, this.options.pingInterval);
  }

  /**
   * Stop the ping loop.
   */
  private stopPingLoop(): void {
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
    if (this.pingTimeoutTimer) {
      clearTimeout(this.pingTimeoutTimer);
      this.pingTimeoutTimer = null;
    }
  }

  /**
   * Send a ping message.
   */
  private async sendPing(): Promise<void> {
    if (!this.transport || !this.isConnectedFlag) return;

    try {
      const pingMsg = createPingMessage();
      await this.transport.send(pingMsg as any);

      // Set up pong timeout: a missed pong means the connection is dead, but
      // the client must survive via reconnection — never close() it (that
      // would set the closed flag and kill the reconnect machinery).
      // Clear the previous arm first (P1-20②): overwriting the field without
      // clearTimeout orphaned the old timer, and an orphan firing killed a
      // healthy connection. pingTimeout <= 0 disables the death line
      // entirely (the Go SDK arm() contract); the pre-fix setTimeout(fn, 0)
      // disconnected after every ping and looped reconnects forever.
      if (this.pingTimeoutTimer) {
        clearTimeout(this.pingTimeoutTimer);
        this.pingTimeoutTimer = null;
      }
      if (this.options.pingTimeout > 0) {
        this.pingTimeoutTimer = setTimeout(() => {
          this.pingTimeoutTimer = null;
          this.notifyError(new Error("Pong timeout"));
          this.handleDisconnect();
        }, this.options.pingTimeout);
      }
    } catch (err) {
      this.handleError(err instanceof Error ? err : new Error(String(err)));
    }
  }

  /**
   * Send a message through the transport.
   */
  private async send(msg: { id: string; channel?: string; method?: string } & Record<string, any>): Promise<void> {
    if (!this.transport || !this.isConnectedFlag) {
      throw new Error("Not connected");
    }
    await this.transport.send(msg as any);
  }

  /**
   * Connect to the server and authenticate.
   */
  async connect(): Promise<void> {
    if (!this.transport) {
      throw new Error("Transport not initialized");
    }

    // Build subscription list with recovery info when reconnecting. recover
    // matches the Go SDK: always true when reconnecting. A recorded
    // per-channel cursor resumes from that point; without one the server
    // falls back to its own recorded delivered position (or skips). No
    // "offset 0 means from the start".
    const subs = Array.from(this.subscribedChannels).map(([channel, token]) => {
      const offset = this.channelOffsets.get(channel);
      return {
        channel,
        ephemeral: this.options.ephemeral,
        token,
        recover: this.isReconnecting,
        cursor:
          this.isReconnecting && offset !== undefined
            ? { streamEpoch: this.epoch, offset }
            : undefined,
      };
    });

    const resumeSessionId = this.isReconnecting
      ? this.sessionId || undefined
      : undefined;
    const connectMsg = createConnectMessage(
      this.options.clientId,
      this.options.clientType,
      this.options.token,
      this.options.version,
      subs,
      resumeSessionId
    );

    // Echo the serving cell back when resuming (S1M-06): Connect.cell_id
    // carries the recorded Connected.cell_id so the server can route the
    // resume to the right cell. Fresh sessions never carry one; the SDK only
    // echoes, never interprets. Set directly on the wire message because the
    // Connect builder has no cellId parameter (protocol arms live in the
    // generated module).
    if (resumeSessionId && this.cellId) {
      const envelope = connectMsg.envelope as {
        case?: string;
        value: { cellId?: string };
      };
      if (envelope.case === "connect") {
        envelope.value.cellId = this.cellId;
      }
    }

    await this.transport.send(connectMsg as any);
  }

  /**
   * Close the client connection.
   */
  async close(): Promise<void> {
    if (this.isClosedFlag) return;
    this.isClosedFlag = true;

    // Stop reconnection
    this.isReconnecting = false;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }

    // Stop ping loop
    this.stopPingLoop();

    // Reject any pending connect waiters
    this.connectWaitReject = null;
    this.connectError = null;

    // Reject pending RPC requests
    for (const [_, pending] of this.pendingRPC) {
      pending.reject(new Error("Connection closed"));
    }
    this.pendingRPC.clear();

    // Reject pending publish acks
    for (const [_, pending] of this.pendingPublish) {
      if (pending.timer) clearTimeout(pending.timer);
      pending.reject(new Error("Connection closed"));
    }
    this.pendingPublish.clear();

    // Reject pending subscribe/unsubscribe acks
    for (const [_, pending] of this.pendingSubAck) {
      if (pending.timer) clearTimeout(pending.timer);
      pending.reject(new Error("Connection closed"));
    }
    this.pendingSubAck.clear();

    // Reject pending presence queries and surveys
    this.rejectPendingPresenceAndSurveys();

    // Close transport
    if (this.transport) {
      await this.transport.close();
      this.transport = null;
    }

    this.isConnectedFlag = false;
    this.sessionId = null;
    this.setConnectionState("disconnected");

    // Notify closed handler
    if (this.closedHandler) {
      this.closedHandler();
    }
  }

  /**
   * Subscribe to one or more channels and wait for the server's SubscribeAck:
   * when the promise resolves the server has registered the subscriptions, so
   * a publish issued afterwards — even from another connection — can no
   * longer race the subscription registration. The wait is bounded by the
   * configured rpcTimeout; a rejected subscribe, a disconnect or close()
   * rejects the promise immediately. subscribeAsync() is the non-blocking
   * variant. Like the other acked calls (rpc, survey, presence) the wait
   * happens on the caller's promise: do not await subscribe() synchronously
   * from receive-loop callbacks.
   *
   * The local subscription bookkeeping (subscribedChannels) is written from
   * the ack, mirroring the Go SDK.
   *
   * @param channels - Channel names, or SubscriptionSpec objects carrying an
   * optional per-channel token and recovery fields (e.g.
   * `{ channel: "ch1", token: "t1", recover: true, offset: 7n, epoch: "ep" }`).
   */
  async subscribe(...channels: ChannelOrSpec[]): Promise<void> {
    const msg = createSubscribeMessage(channels, this.options.ephemeral);
    const id = msg.id;

    await new Promise<void>((resolve, reject) => {
      // Timeout follows the publishWithAck precedent: the configured RPC
      // timeout; <=0 disables it (the wait then resolves on the ack, a
      // disconnect or close).
      const timeout = this.options.rpcTimeout;
      const timer =
        timeout > 0
          ? setTimeout(() => {
              this.pendingSubAck.delete(id);
              reject(new Error(`Subscribe ack timeout after ${timeout}ms`));
            }, timeout)
          : null;

      // Register the pending subscription before sending so the ack can
      // never be missed between the send and the registration.
      this.pendingSubAck.set(id, {
        timer,
        resolve: () => {
          if (timer) clearTimeout(timer);
          resolve();
        },
        reject: (err: Error) => {
          if (timer) clearTimeout(timer);
          reject(err);
        },
      });

      this.send(msg).catch((err) => {
        this.pendingSubAck.delete(id);
        if (timer) clearTimeout(timer);
        reject(err);
      });
    });
  }

  /**
   * Subscribe to one or more channels without waiting for the server's
   * SubscribeAck (best-effort): the request is written to the transport and
   * the promise resolves immediately, so a publish issued right after may
   * still race the subscription registration on the server.
   *
   * @param channels - Channel names, or SubscriptionSpec objects.
   */
  async subscribeAsync(...channels: ChannelOrSpec[]): Promise<void> {
    const msg = createSubscribeMessage(channels, this.options.ephemeral);
    await this.send(msg);

    // Add to subscribed channels
    for (const channel of channels) {
      const spec = typeof channel === "string" ? { channel } : channel;
      this.subscribedChannels.set(spec.channel, spec.token || "");
    }
  }

  /**
   * Unsubscribe from one or more channels and wait for the server's
   * UnsubscribeAck: when the promise resolves the server has removed the
   * subscriptions. Timeout / disconnect / close semantics match subscribe().
   * The local bookkeeping (subscribedChannels and the per-channel recovery
   * offsets) is dropped from the ack, mirroring the Go SDK, so a later
   * resubscribe + reconnect cannot replay stale history. The ack lists only
   * the channels that were really unsubscribed; a channel the session does
   * not hold is rejected with a per-channel error.
   * unsubscribeAsync() is the non-blocking variant.
   *
   * @param channels - Exact channel names (or wildcard patterns exactly as
   * subscribed). The wire message carries no per-channel tokens or flags.
   */
  async unsubscribe(...channels: string[]): Promise<void> {
    const msg = createUnsubscribeMessage(channels);
    const id = msg.id;

    await new Promise<void>((resolve, reject) => {
      const timeout = this.options.rpcTimeout;
      const timer =
        timeout > 0
          ? setTimeout(() => {
              this.pendingSubAck.delete(id);
              reject(new Error(`Unsubscribe ack timeout after ${timeout}ms`));
            }, timeout)
          : null;

      this.pendingSubAck.set(id, {
        timer,
        resolve: () => {
          if (timer) clearTimeout(timer);
          resolve();
        },
        reject: (err: Error) => {
          if (timer) clearTimeout(timer);
          reject(err);
        },
      });

      this.send(msg).catch((err) => {
        this.pendingSubAck.delete(id);
        if (timer) clearTimeout(timer);
        reject(err);
      });
    });
  }

  /**
   * Unsubscribe from one or more channels without waiting for the server's
   * UnsubscribeAck (best-effort).
   *
   * @param channels - Exact channel names (or wildcard patterns exactly as
   * subscribed).
   */
  async unsubscribeAsync(...channels: string[]): Promise<void> {
    const msg = createUnsubscribeMessage(channels);
    await this.send(msg);

    // Remove from subscribed channels and clear per-channel offsets so a
    // later resubscribe + reconnect does not replay stale history.
    for (const name of channels) {
      this.subscribedChannels.delete(name);
      this.channelOffsets.delete(name);
    }
  }

  /**
   * Publish a message to a channel.
   * @param transient - When true, skip persistence and only deliver to currently connected subscribers.
   * @param options.excludeSelf - Skip delivering this publication back to the
   *   publishing session's own subscription; history and other subscribers
   *   are unaffected (PRR-13).
   * @param options.idempotencyKey - Same (channel, key) publishes once inside
   *   the server's 2-minute window; a duplicate still acks with the first
   *   publication's position (PRR-13).
   * @param options.token - Per-publish authorization token forwarded to the
   *   publish ACL proxy (PRR-14, Go SDK WithPublishToken parity).
   */
  async publish(
    channel: string,
    msg: Message,
    transient: boolean = false,
    options?: { excludeSelf?: boolean; idempotencyKey?: string; token?: string }
  ): Promise<void> {
    const pbMsg = createPublishMessage(channel, msg, transient, options);
    await this.send(pbMsg);
  }

  /**
   * Publish a message and await the server's PublishAck.
   * @param options.transient - When true, skip persistence and only deliver to currently connected subscribers.
   * @param options.excludeSelf - Skip delivering this publication back to the publishing session's own subscription (PRR-13).
   * @param options.idempotencyKey - Deduplicate by (channel, key) inside the server's 2-minute window (PRR-13).
   * @param options.token - Per-publish authorization token forwarded to the publish ACL proxy (PRR-14).
   * @param options.timeout - Ack timeout in milliseconds (defaults to the RPC timeout).
   * @returns The publish message id and the channel offset at which it was stored.
   */
  async publishWithAck(
    channel: string,
    msg: Message,
    options?: {
      transient?: boolean;
      excludeSelf?: boolean;
      idempotencyKey?: string;
      token?: string;
      timeout?: number;
    }
  ): Promise<{ id: string; offset: bigint }> {
    const pbMsg = createPublishMessage(channel, msg, options?.transient ?? false, options);
    const id = pbMsg.id;

    return new Promise((resolve, reject) => {
      // Set up timeout: <=0 disables it (same contract as subscribe's
      // rpcTimeout handling — the pre-fix unconditional setTimeout(…, 0)
      // rejected on the next tick before any ack could arrive, P1-20①).
      const timeout = options?.timeout ?? this.options.rpcTimeout;
      const timeoutId =
        timeout > 0
          ? setTimeout(() => {
              this.pendingPublish.delete(id);
              reject(new Error(`Publish ack timeout after ${timeout}ms`));
            }, timeout)
          : null;

      // Store pending request
      this.pendingPublish.set(id, {
        timer: timeoutId,
        resolve: (ack: { id: string; offset: bigint }) => {
          if (timeoutId) clearTimeout(timeoutId);
          resolve(ack);
        },
        reject: (err: Error) => {
          if (timeoutId) clearTimeout(timeoutId);
          reject(err);
        },
      });

      // Send request
      this.send(pbMsg).catch((err) => {
        if (timeoutId) clearTimeout(timeoutId);
        this.pendingPublish.delete(id);
        reject(err);
      });
    });
  }

  /**
   * Make an RPC request to a channel.
   */
  async rpc(
    channel: string,
    method: string,
    request: Message,
    options?: { timeout?: number }
  ): Promise<Message> {
    const msg = createRPCRequestMessage(channel, method, request);
    const id = msg.id;

    return new Promise((resolve, reject) => {
      // Set up timeout: <=0 disables it (same contract as subscribe; the
      // pre-fix unconditional setTimeout(…, 0) fired immediately, P1-20①).
      const timeout = options?.timeout ?? this.options.rpcTimeout;
      const timeoutId =
        timeout > 0
          ? setTimeout(() => {
              this.pendingRPC.delete(id);
              reject(new Error(`RPC timeout after ${timeout}ms`));
            }, timeout)
          : null;

      // Store pending request
      this.pendingRPC.set(id, {
        resolve: (respMsg: Message) => {
          if (timeoutId) clearTimeout(timeoutId);
          resolve(respMsg);
        },
        reject: (err: Error) => {
          if (timeoutId) clearTimeout(timeoutId);
          reject(err);
        },
      });

      // Send request
      this.send(msg).catch((err) => {
        if (timeoutId) clearTimeout(timeoutId);
        this.pendingRPC.delete(id);
        reject(err);
      });
    });
  }

  /**
   * Ask the server to re-validate the subscriptions for the given
   * channel/token items (e.g. after an ACL change on the backend) and wait
   * for the ack (PRR-12). Each item's refreshed token is re-checked by the
   * authorization backend. Resolves with the ack whose revoked list names
   * the channels the server revoked (proxy ACL denials) — those also arrive
   * as an unsubscribed notification with reason ACL_REVOKED (PRR-11). A
   * backend failure keeps the subscription and is reported as a top-level
   * PROXY_ERROR frame on onError, never as revocation. Per-item input
   * rejections (empty, wildcard, cross-namespace, not held) are error frames
   * too; the promise always resolves on the ack. The wait happens on the
   * caller's promise, so it must not be invoked synchronously from
   * receive-loop callbacks. Close and disconnect reject the pending refresh.
   */
  async subRefresh(items: SubRefreshItem[]): Promise<SubRefreshAck> {
    if (!this.transport || !this.isConnectedFlag) {
      throw new Error("Not connected");
    }

    const msg = createSubRefreshMessage(items);
    const id = msg.id;

    return new Promise<SubRefreshAck>((resolve, reject) => {
      // Register the pending refresh before sending so the ack can never be
      // missed between the send and the registration.
      this.pendingSubRefresh.set(id, { resolve, reject });

      this.send(msg).catch((err) => {
        this.pendingSubRefresh.delete(id);
        reject(err);
      });
    });
  }

  /**
   * Query the current presence snapshot of an exact channel. The server
   * replies with a single snapshot matched by this query's id, which is
   * returned and also dispatched to the onPresenceSnapshot handler. An empty
   * or wildcard channel is handed to the server, which rejects it
   * (BAD_REQUEST); failures surface as an error carrying the server
   * code/message. The wait happens on the caller's promise, so it must not
   * be awaited synchronously from receive-loop callbacks (onMessage,
   * onPresence, onSurvey*, onPresenceSnapshot). Close and disconnect reject
   * the pending query.
   */
  presence(channel: string): Promise<PresenceSnapshot> {
    if (!this.transport || !this.isConnectedFlag) {
      return Promise.reject(new Error("Not connected"));
    }

    const msg = createPresenceQueryMessage(channel);
    const id = msg.id;

    return new Promise((resolve, reject) => {
      // Register the pending query before sending so the reply can never be
      // missed between the send and the registration.
      this.pendingPresence.set(id, { resolve, reject });

      this.send(msg).catch((err) => {
        this.pendingPresence.delete(id);
        reject(err);
      });
    });
  }

  /**
   * Replace this client's own presence data on an exact channel (PRR-09) via
   * the inbound presence_update envelope, without leaving and rejoining. The
   * map replaces the member data wholesale; an empty map clears it. The
   * server replies with the channel's fresh post-update snapshot matched by
   * this call's id, which resolves the promise and is also dispatched to the
   * onPresenceSnapshot handler; rejections surface as a rejected promise
   * carrying the server error, with the connection kept up. The wait happens
   * on the caller's promise, so it must not be awaited synchronously from
   * receive-loop callbacks (onMessage, onPresence, onSurvey*,
   * onPresenceSnapshot). Close and disconnect reject the pending update.
   */
  updatePresence(channel: string, data: { [key: string]: string }): Promise<PresenceSnapshot> {
    if (!this.transport || !this.isConnectedFlag) {
      return Promise.reject(new Error("Not connected"));
    }

    const msg = createPresenceUpdateMessage(channel, data);
    const id = msg.id;

    return new Promise((resolve, reject) => {
      // Register the pending update before sending so the reply can never be
      // missed between the send and the registration.
      this.pendingPresence.set(id, { resolve, reject });

      this.send(msg).catch((err) => {
        this.pendingPresence.delete(id);
        reject(err);
      });
    });
  }

  /**
   * Initiate a survey on an exact channel and wait for the aggregated
   * answers. A timeoutMs <= 0 sends 0 and lets the server apply its policy
   * cap. The wait happens on the caller's promise: the receive loop fills
   * the pending result, so this must not be awaited synchronously from
   * receive-loop callbacks (onMessage, onPresence*, onSurvey*).
   *
   * Completion conditions, first match wins:
   * - a SurveyResult carrying the generated request id;
   * - a top-level error whose id equals this request's inbound id
   *   (synchronous rejections such as SURVEY_DISABLED);
   * - a top-level error without a matchable id whose code is a survey
   *   rejection code, when exactly one survey() is in flight (server worker
   *   failures may not echo the request id; the server allows one in-flight
   *   survey per session).
   *
   * When the SurveyResult itself carries an error, the answers (if any) are
   * attached to the rejected error's `answers` property. Close and
   * disconnect reject the pending survey.
   */
  survey(
    channel: string,
    payload: Message | null,
    timeoutMs?: number
  ): Promise<SurveyAnswer[]> {
    if (!this.transport || !this.isConnectedFlag) {
      return Promise.reject(new Error("Not connected"));
    }

    const requestId = generateMessageId();
    const msg = createSurveyRequestMessage(requestId, channel, payload, timeoutMs);
    const id = msg.id;

    return new Promise((resolve, reject) => {
      // Register the pending survey before sending so the result can never
      // be missed between the send and the registration.
      this.pendingSurvey.set(id, { requestId, resolve, reject });

      this.send(msg).catch((err) => {
        this.pendingSurvey.delete(id);
        reject(err);
      });
    });
  }

  /**
   * Register the handler for survey requests from the server. The handler
   * receives the request id and the decoded request message and returns the
   * reply message; the reply is sent back with the request id. When the
   * handler throws (or rejects), an error reply is sent instead. When no
   * handler is registered, the request payload is echoed back unchanged.
   */
  onSurvey(
    handler: (
      requestId: string,
      request: Message
    ) => Message | Promise<Message>
  ): void {
    this.surveyHandler = handler;
  }

  /**
   * Register the handler for survey requests from the server, additionally
   * receiving the request channel. When set it takes precedence over the
   * handler registered with onSurvey. When no handler at all is registered,
   * the request payload is echoed back unchanged.
   */
  onSurveyRequest(
    handler: (
      requestId: string,
      channel: string,
      request: Message
    ) => Message | Promise<Message>
  ): void {
    this.surveyRequestHandler = handler;
  }

  /**
   * Register the handler for presence events (join/leave). Unknown actions
   * are still delivered. When the server has presence batching enabled
   * (server.presence_batching, S1M-22) several events can arrive merged in
   * one wire frame; each event is fed through this handler individually in
   * batch order, so the handler signature and dedup semantics are unchanged
   * — only the delivery frame rate drops (at most one frame per server
   * flush window per subscriber, e.g. ≤10 frames/s at the default 100 ms
   * window). Single-event frames and batch frames can interleave freely on
   * one connection.
   */
  onPresence(handler: (event: PresenceEvent) => void): void {
    this.presenceHandler = handler;
  }

  /**
   * Register the handler for presence snapshots delivered with Connected /
   * SubscribeAck, and for the snapshot returned by a presence() query.
   */
  onPresenceSnapshot(handler: (snap: PresenceSnapshot) => void): void {
    this.presenceSnapshotHandler = handler;
  }

  /**
   * Register the handler for catch-up gap notices (C6). The notice is
   * informational only: it never enters the message stream and never
   * advances the channel recovery cursor.
   */
  onGapNotice(handler: (notice: GapNotice) => void): void {
    this.gapNoticeHandler = handler;
  }

  /**
   * Register the handler for per-channel recovery outcomes (P0-3): one call
   * per RecoverComplete the server sends after replaying a channel. Check
   * gap (coverage not proven) and truncated (the batch hit the cap — more
   * pages may be fetched from offset) to decide whether to re-recover.
   */
  onRecoveryComplete(handler: (info: RecoveryCompleteInfo) => void): void {
    this.recoveryHandler = handler;
  }

  /**
   * Register the handler for server-initiated subscription changes (PRR-11):
   * the Server API subscribed or unsubscribed this session, or a SubRefresh
   * re-validation revoked a subscription. Client-initiated subscribe and
   * unsubscribe never produce one — their own acks cover them. Without a
   * handler the change is silently ignored (the local subscription
   * bookkeeping still stays in sync).
   */
  onSubscribedChange(handler: (change: SubscriptionChange) => void): void {
    this.subscribedChangeHandler = handler;
  }

  /**
   * Process a server-initiated Subscribed envelope (PRR-11): the added
   * subscriptions enter the local bookkeeping before the handler runs, so a
   * later reconnect resubscribes to them like to any held subscription.
   */
  private handleSubscribed(data: {
    subscriptions?: { channel?: string; ephemeral?: boolean }[] | null;
    reason?: SubscriptionChange["reason"];
  }): void {
    for (const sub of data.subscriptions || []) {
      if (sub && typeof sub.channel === "string" && sub.channel.length > 0) {
        // The local map tracks channel → token; a server-side entry carries
        // no token, so keep the locally known one (same rule as the ack
        // path).
        this.subscribedChannels.set(
          sub.channel,
          this.subscribedChannels.get(sub.channel) || ""
        );
      }
    }
    if (this.subscribedChangeHandler) {
      this.subscribedChangeHandler(subscribedChangeFromPB(data));
    }
  }

  /**
   * Process a server-initiated Unsubscribed envelope (PRR-11): a Server API
   * unsubscribe or a SubRefresh ACL revocation. The channels leave the local
   * bookkeeping (mirroring the unsubscribeAck case) before the handler runs.
   */
  private handleUnsubscribed(data: {
    channels?: string[] | null;
    reason?: SubscriptionChange["reason"];
  }): void {
    for (const channel of data.channels || []) {
      this.subscribedChannels.delete(channel);
    }
    if (this.subscribedChangeHandler) {
      this.subscribedChangeHandler(unsubscribedChangeFromPB(data));
    }
  }

  /**
   * Set the message handler.
   * Convenience alias for a single message slot: prefer addMessageHandler,
   * and do not mix both on the same client (messages would be delivered to
   * each, duplicating delivery).
   */
  onMessage(handler: (messages: ReceivedMessage[]) => void): void {
    this.messageHandler = handler;
  }

  /**
   * Set the error handler.
   */
  onError(handler: (error: Error) => void): void {
    this.errorHandler = handler;
  }

  /**
   * Set the connected handler. `resumed` reports whether the server resumed
   * the previous session (Connected.resumed, PRR-14): true means the
   * session's subscriptions and recovery state carried over, false means a
   * fresh session was created.
   */
  onConnected(handler: (sessionId: string, resumed: boolean) => void): void {
    this.connectedHandler = handler;
  }

  /**
   * Set the closed handler.
   */
  onClosed(handler: () => void): void {
    this.closedHandler = handler;
  }

  /**
   * Get the current session ID.
   */
  getSessionId(): string | null {
    return this.sessionId;
  }

  /**
   * Check if the client is connected.
   */
  isConnectedToServer(): boolean {
    return this.isConnectedFlag;
  }

  /**
   * Get subscribed channels.
   */
  getSubscribedChannels(): string[] {
    return Array.from(this.subscribedChannels.keys());
  }

  // ========== Multi-handler API ==========

  /**
   * Add a message handler. Returns a function to remove the handler.
   * Recommended over onMessage: supports multiple handlers and disposers.
   */
  addMessageHandler(
    handler: (messages: ReceivedMessage[]) => void
  ): () => void {
    this.messageHandlers.add(handler);
    return () => this.removeMessageHandler(handler);
  }

  /**
   * Remove a message handler.
   */
  removeMessageHandler(handler: (messages: ReceivedMessage[]) => void): void {
    this.messageHandlers.delete(handler);
  }

  /**
   * Add a state change handler. Returns a function to remove the handler.
   */
  addStateChangeHandler(
    handler: (event: ConnectionStateChangeEvent) => void
  ): () => void {
    this.stateChangeHandlers.add(handler);
    return () => this.stateChangeHandlers.delete(handler);
  }

  /**
   * Get the current connection state.
   */
  getConnectionState(): ConnectionState {
    return this.connectionState;
  }

  /**
   * Disable automatic reconnection.
   */
  disableAutoReconnect(): void {
    this.autoReconnectEnabled = false;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    this.isReconnecting = false;
  }

  /**
   * Enable automatic reconnection.
   */
  enableAutoReconnect(): void {
    this.autoReconnectEnabled = true;
  }

  /**
   * Check if connected (alias for backward compatibility).
   */
  isConnected(): boolean {
    return this.isConnectedFlag;
  }
}

/**
 * Build client options from option setters.
 */
function buildClientOptions(setters: ClientOption[]): ClientOptions {
  const defaults: ClientOptions = {
    encoding: "json",
    clientId: crypto.randomUUID(),
    clientType: "sdk",
    token: "",
    version: "2.0.0",
    autoSubscribe: [],
    pingInterval: 30000,
    pingTimeout: 10000,
    connectTimeout: 30000,
    rpcTimeout: 30000,
    ephemeral: false,
    autoReconnect: true,
    reconnectInitialDelay: 1000,
    reconnectMaxDelay: 30000,
    reconnectMaxAttempts: 0,
    reconnectBackoffMultiplier: 2,
    allowRedirect: true,
    dedupeByPosition: false,
  };

  for (const setter of setters) {
    setter(defaults);
  }

  return defaults;
}
