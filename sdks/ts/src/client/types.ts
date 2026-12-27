import { PresenceAction, SubscriptionReason } from "../proto/messageloop/client/v2/service_pb";

// Re-exported so SDK consumers can compare presence actions without
// importing from the generated proto namespace (PRR-09).
export type { PresenceAction };

// Re-exported so SDK consumers can compare subscription-change reasons
// without importing from the generated proto namespace (PRR-11).
export type { SubscriptionReason };

/**
 * Connection state for the MessageLoop client.
 */
export type ConnectionState =
  | "connecting"
  | "connected"
  | "disconnected"
  | "reconnecting";

/**
 * Event emitted when connection state changes.
 */
export interface ConnectionStateChangeEvent {
  previousState: ConnectionState;
  newState: ConnectionState;
}

/**
 * Per-channel subscription spec: a plain channel name or a channel with an
 * optional subscription token (used for subscription-level authorization)
 * and optional recovery parameters.
 */
export interface SubscriptionSpec {
  /** Channel name */
  channel: string;
  /** Optional subscription token */
  token?: string;
  /**
   * When true, the server replays the channel history as streamed
   * `publication` envelopes (MessageBatch) with `replay=true` delivered through the same
   * onMessage/addMessageHandler path as live messages, followed by a
   * RecoverComplete echoing the authoritative position. The default is
   * false (no recovery).
   */
  recover?: boolean;
  /**
   * Recovery resume hint (a shared.v2 Position). When set, the server
   * replays messages after `cursor.offset`. When omitted with recover=true,
   * the server resumes from its own recorded delivered position (or skips
   * when it has none) instead of flooding full history. There is no
   * `fresh: true` implies `recover: true`（Go WithFresh 契约）：server 仅在 recover 通道内读 fresh 从头重放。
   * "offset 0 means from the start": use `fresh: true` for an explicit
   * from-the-start replay.
   */
  cursor?: { streamEpoch: string; offset?: bigint };
  /**
   * Explicit from-the-start replay: the server replays the whole history
   * regardless of any cursor or server-recorded position. Implies
   * recover=true.
   */
  fresh?: boolean;
  /**
   * Replay the newest N retained messages for a subscription with no
   * recovery position (no cursor, no server-recorded offset), then continue
   * live (PRR-11). Implies recover=true. A recovery position wins over it
   * when one exists and `fresh: true` wins over both; mutually exclusive
   * with `sinceTime` (the server rejects the combination with a
   * per-channel BAD_REQUEST).
   */
  rewind?: number;
  /**
   * Replay messages published at or after this Unix epoch millisecond
   * timestamp, then continue live (PRR-11). Implies recover=true. Same
   * precedence and clamping rules as rewind; a start earlier than the
   * retained head replays from the head with a head-trimmed gap on the
   * RecoverComplete. Mutually exclusive with `rewind`.
   */
  sinceTime?: bigint;
}

/**
 * A channel argument that accepts either a plain channel name or a
 * SubscriptionSpec carrying an optional per-channel token and recovery
 * parameters.
 */
export type ChannelOrSpec = string | SubscriptionSpec;

/**
 * Presence entry of one connected client on a channel.
 */
export interface PresenceInfo {
  /** Session ID of the present client. */
  sessionId: string;
  /** Authenticated user ID; empty when the server did not resolve one. */
  userId: string;
  /** Connect client_id (device/app instance), not the session ID. */
  clientId: string;
  /** Unix millisecond timestamp of the client's connect (int64). */
  connectedAt: bigint;
  /**
   * Member-supplied custom state (PRR-09), set through updatePresence; an
   * empty record means the member never set one.
   */
  data: { [key: string]: string };
}

/**
 * A join/leave/update notification for a channel.
 */
export interface PresenceEvent {
  /** Always the exact channel the event belongs to. */
  channel: string;
  /** One of the PresenceAction values; unknown numeric values are still delivered. */
  action: PresenceAction;
  /** Presence entry of the affected client; for UPDATE it carries the new data. */
  info: PresenceInfo;
}

/**
 * Point-in-time presence view of a channel.
 */
export interface PresenceSnapshot {
  /** The exact channel the snapshot belongs to. */
  channel: string;
  /** Present clients, capped by the server policy. */
  clients: PresenceInfo[];
  /** Whether the clients list was capped by the server. */
  truncated: boolean;
  /** Full member count of the channel. */
  occupancy: number;
}

/**
 * Server notification that reconnect catch-up detected a hole on a channel
 * (C6): a middle hole (dense-seq discontinuity) or a replay batch truncated
 * by the limit while newer stream entries exist. It is a notification only:
 * it never enters the message stream and never advances the channel cursor.
 */
export interface GapNotice {
  /** The exact channel the gap was detected on. */
  channel: string;
  /** Why the gap exists (e.g. GAP_REASON_MIDDLE / GAP_REASON_REPLAY_TRUNCATED). */
  gapReason: import("../proto/messageloop/shared/v2/types_pb").GapReason;
  /** Broker epoch of the last known safe position. */
  streamEpoch: string;
  /** Last known safe offset; undefined when the server did not know one. */
  offset?: bigint;
}

/**
 * One answer of a client-initiated survey.
 */
export interface SurveyAnswer {
  /** Session ID of the answering session. */
  sessionId: string;
  /** Answering user, read from metadata.entries["user_id"]; "" when absent. */
  userId: string;
  /** The answer payload; undefined when the answer carries an error. */
  payload?: import("../message").Message;
  /**
   * Per-answer error (e.g. SURVEY_ANSWER_TOO_LARGE / SURVEY_FAILED);
   * undefined for a healthy answer.
   */
  error?: Error;
}

/**
 * Per-channel recovery outcome echoed in one RecoverComplete envelope
 * (P0-3): the application can use it to learn that a recovery did not
 * prove full coverage. See docs/protocol.md (Recovery) for the exact
 * truncated/gap semantics.
 */
export interface RecoveryCompleteInfo {
  /** The recovered channel. */
  channel: string;
  /** The batch hit the recovery cap: more pages may exist after offset. */
  truncated: boolean;
  /** A history gap was reported: full coverage is not proven. */
  gap: boolean;
  /** Why the gap exists (GAP_REASON_HEAD_TRIMMED / EPOCH_RESET / ...). */
  gapReason: import("../proto/messageloop/shared/v2/types_pb").GapReason;
  /** Broker epoch of the echoed position. */
  streamEpoch: string;
  /** Authoritative echoed offset; undefined when deliberately unset. */
  offset?: bigint;
}

/**
 * One subscription the server added on its own initiative (PRR-11), as the
 * server stores it. Request-time replay hints (recover/cursor/fresh/
 * rewind/sinceTime) are not part of a stored subscription and are absent.
 */
export interface SubscribedEntry {
  /** The subscribed channel, exactly as stored. */
  channel: string;
  /** The stored subscription's ephemeral flag. */
  ephemeral: boolean;
}

/**
 * A server-initiated subscription change (PRR-11): the Server API added or
 * removed a subscription of this session, or a SubRefresh re-validation
 * revoked one. Client-initiated subscribe and unsubscribe never produce one
 * — their own acks cover them.
 */
export interface SubscriptionChange {
  /** True when subscriptions were added (subscribed envelope). */
  subscribed: boolean;
  /** Why the server changed the subscription (SERVER_API / ACL_REVOKED). */
  reason: SubscriptionReason;
  /** The added subscriptions; populated when subscribed is true. */
  subscriptions: SubscribedEntry[];
  /** The removed channels; populated when subscribed is false. */
  channels: string[];
}

/**
 * One channel entry of a SubRefresh request (PRR-12 / D13-A): a channel
 * paired with that channel's refreshed subscription token, which the server
 * forwards to the authorization backend instead of the subscribe-time token.
 */
export interface SubRefreshItem {
  /**
   * Exact channel to re-validate; empty and wildcard names are rejected by
   * the server as per-item soft errors (error frames with metadata.channel).
   */
  channel: string;
  /**
   * The channel's refreshed subscription token; omitted or empty means the
   * client has no token to carry and the re-validation runs without one.
   */
  token?: string;
}

/**
 * The server's answer to a SubRefresh request (PRR-12). The request is
 * always acked: per-item input rejections and backend failures travel as
 * separate error frames (on onError), never as a rejected promise.
 */
export interface SubRefreshAck {
  /**
   * The channels this refresh revoked (proxy ACL denials only); every other
   * channel keeps its subscription, including channels whose re-validation
   * hit a backend failure.
   */
  revoked: string[];
}

/**
 * MessageLoop client type definition.
 */
export interface IClient {
  connect(): Promise<void>;
  close(): Promise<void>;
  /**
   * Subscribe and wait for the server's SubscribeAck: resolves only after
   * the server has registered the subscriptions (bounded by rpcTimeout).
   */
  subscribe(...channels: ChannelOrSpec[]): Promise<void>;
  /** Subscribe without waiting for the server's SubscribeAck (best-effort). */
  subscribeAsync(...channels: ChannelOrSpec[]): Promise<void>;
  /**
   * Unsubscribe and wait for the server's UnsubscribeAck: resolves only
   * after the server has removed the subscriptions (bounded by rpcTimeout).
   * The ack lists only the channels that were really unsubscribed; a channel
   * the session does not hold is rejected with a per-channel error.
   */
  unsubscribe(...channels: string[]): Promise<void>;
  /** Unsubscribe without waiting for the server's UnsubscribeAck (best-effort). */
  unsubscribeAsync(...channels: string[]): Promise<void>;
  publish(
    channel: string,
    msg: import("../message").Message,
    transient?: boolean,
    options?: { excludeSelf?: boolean; idempotencyKey?: string; token?: string }
  ): Promise<void>;
  publishWithAck(
    channel: string,
    msg: import("../message").Message,
    options?: {
      transient?: boolean;
      excludeSelf?: boolean;
      idempotencyKey?: string;
      token?: string;
      timeout?: number;
    }
  ): Promise<{ id: string; offset: bigint }>;
  subRefresh(items: SubRefreshItem[]): Promise<SubRefreshAck>;
  onSurvey(
    handler: (
      requestId: string,
      request: import("../message").Message
    ) => import("../message").Message | Promise<import("../message").Message>
  ): void;
  /**
   * Register the handler for survey requests from the server, additionally
   * receiving the request channel. When set it takes precedence over the
   * handler registered with onSurvey.
   */
  onSurveyRequest(
    handler: (
      requestId: string,
      channel: string,
      request: import("../message").Message
    ) => import("../message").Message | Promise<import("../message").Message>
  ): void;
  /**
   * Initiate a survey on an exact channel and wait for the aggregated
   * answers. The wait happens on the caller's promise; the receive loop
   * fills the pending result, so this must not be awaited synchronously
   * from receive-loop callbacks (onMessage, onPresence*, onSurvey*).
   * A timeoutMs <= 0 sends 0 and lets the server apply its policy cap.
   */
  survey(
    channel: string,
    payload: import("../message").Message | null,
    timeoutMs?: number
  ): Promise<SurveyAnswer[]>;
  /** Register the handler for presence events (join/leave). */
  onPresence(handler: (event: PresenceEvent) => void): void;
  /**
   * Register the handler for catch-up gap notices (C6). The notice is
   * informational: it never enters the message stream and never advances
   * the channel recovery cursor. Without a handler the notice is silently
   * ignored (it never reaches onError).
   */
  onGapNotice(handler: (notice: GapNotice) => void): void;
  /**
   * Register the handler for per-channel recovery outcomes (P0-3): one call
   * per RecoverComplete the server sends after replaying a channel.
   * Check gap/truncated to decide whether to re-recover. Without a handler
   * the outcome is silently ignored (the cursor still advances to the
   * echoed position).
   */
  onRecoveryComplete(handler: (info: RecoveryCompleteInfo) => void): void;
  /**
   * Register the handler for server-initiated subscription changes (PRR-11):
   * the Server API subscribed or unsubscribed this session, or a SubRefresh
   * re-validation revoked a subscription. Client-initiated subscribe and
   * unsubscribe never produce one — their own acks cover them. Without a
   * handler the change is silently ignored.
   */
  onSubscribedChange(handler: (change: SubscriptionChange) => void): void;
  /**
   * Register the handler for presence snapshots delivered with Connected /
   * SubscribeAck, and for the snapshot returned by a presence() query.
   */
  onPresenceSnapshot(handler: (snap: PresenceSnapshot) => void): void;
  /**
   * Query the current presence snapshot of an exact channel. An empty or
   * wildcard channel is handed to the server, which rejects it. The wait
   * happens on the caller's promise: do not await it synchronously from
   * receive-loop callbacks.
   */
  presence(channel: string): Promise<PresenceSnapshot>;
  /**
   * Replace this client's own presence data on an exact channel (PRR-09)
   * without leaving and rejoining. Resolves with the channel's fresh
   * post-update snapshot; rejections surface as a rejected promise carrying
   * the server error, with the connection kept up. The wait happens on the
   * caller's promise: do not await it synchronously from receive-loop
   * callbacks.
   */
  updatePresence(channel: string, data: { [key: string]: string }): Promise<PresenceSnapshot>;
  rpc(
    channel: string,
    method: string,
    request: import("../message").Message,
    options?: { timeout?: number }
  ): Promise<import("../message").Message>;
  /** Single-slot convenience alias; prefer addMessageHandler for new code. */
  onMessage(handler: (messages: import("../message").ReceivedMessage[]) => void): void;
  onError(handler: (error: Error) => void): void;
  /**
   * Set the connected handler. `resumed` reports whether the server resumed
   * the previous session (Connected.resumed, PRR-14): true means the
   * session's subscriptions and recovery state carried over, false means a
   * fresh session was created.
   */
  onConnected(handler: (sessionId: string, resumed: boolean) => void): void;
  onClosed(handler: () => void): void;
  getSessionId(): string | null;
  isConnected(): boolean;
  getSubscribedChannels(): string[];

  // Multi-handler support (recommended over the onXxx aliases)
  /** Register a message handler; returns a disposer. */
  addMessageHandler(
    handler: (messages: import("../message").ReceivedMessage[]) => void
  ): () => void;
  removeMessageHandler(
    handler: (messages: import("../message").ReceivedMessage[]) => void
  ): void;
  addStateChangeHandler(
    handler: (event: ConnectionStateChangeEvent) => void
  ): () => void;

  // Connection state
  getConnectionState(): ConnectionState;

  // Reconnect control
  disableAutoReconnect(): void;
  enableAutoReconnect(): void;
}
