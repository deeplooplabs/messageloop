import { create } from "@bufbuild/protobuf";

// Import Schema constants for create function
import {
  InboundMessageSchema,
  ConnectSchema,
  SubscribeSchema,
  UnsubscribeSchema,
  SubscriptionSchema,
  SubRefreshSchema,
  SubRefreshItemSchema,
  PingSchema,
  PongSchema,
  PublishSchema,
  RpcRequestSchema,
  SurveyReplySchema,
  SurveyRequestSchema,
  PresenceQuerySchema,
  PresenceUpdateSchema,
  SubscriptionReason as SubscriptionReasonProto,
} from "../proto/messageloop/client/v2/service_pb";

import { PayloadSchema, MetadataSchema } from "../proto/messageloop/shared/v2/types_pb";
import { ErrorSchema } from "../proto/messageloop/shared/v2/errors_pb";

import type {
  InboundMessage,
  OutboundMessage,
  Message as ProtoMessage,
  MessageBatch,
  Publish,
  RpcRequest,
  RpcReply,
  PresenceEvent as PresenceEventPB,
  PresenceSnapshot as PresenceSnapshotPB,
  SurveyAnswer as SurveyAnswerPB,
  GapNotice as GapNoticePB,
  RecoverComplete as RecoverCompletePB,
  Subscription,
} from "../proto/messageloop/client/v2/service_pb";
import type { Payload, Metadata, PresenceInfo as PresenceInfoPB } from "../proto/messageloop/shared/v2/types_pb";

import type {
  SubscriptionSpec,
  ChannelOrSpec,
  PresenceEvent,
  PresenceSnapshot,
  PresenceInfo,
  SurveyAnswer,
  GapNotice,
  RecoveryCompleteInfo,
  SubscriptionChange,
} from "../client/types";

import {
  Message,
  Data,
  createMessage,
  createJSONMessage,
  createBinaryMessage,
  createTextMessage,
  createData,
  messageToPayload,
  payloadToMessage,
  ReceivedMessage,
} from "./message";

// Re-export message types
export type {
  Message,
  Data,
  createMessage,
  createJSONMessage,
  createBinaryMessage,
  createTextMessage,
  createData,
  messageToPayload,
  payloadToMessage,
  ReceivedMessage,
};

/**
 * Generate a unique message ID.
 * Format: "{unix_nanoseconds}-{counter}"
 */
let counter = 0;
export function generateMessageId(): string {
  const now = Date.now() * 1_000_000;
  counter = (counter + 1) % 10000;
  return `${now}-${counter}`;
}

/**
 * Wire-level recovery hint for a subscription: a shared.v2 Position. The
 * offset is optional; an unset offset is a deliberate "no hint", never
 * "0 means from the start".
 */
export interface WireCursor {
  /** Broker stream epoch the offset is interpreted in. */
  streamEpoch: string;
  /** Optional offset to resume after. */
  offset?: bigint;
}

/**
 * Input shape for building a wire Subscription: channel plus optional token,
 * ephemeral, recover flag, recovery cursor, explicit fresh flag and the
 * PRR-11 rewind / since_time replay start points.
 */
export interface WireSubscriptionSpec {
  channel: string;
  ephemeral: boolean;
  token: string;
  recover?: boolean;
  /** Recovery resume hint. Omit for a no-hint recover. */
  cursor?: WireCursor;
  /** Explicit from-the-start replay. */
  fresh?: boolean;
  /** Replay the newest N retained messages before continuing live. */
  rewind?: number;
  /** Replay messages published at or after this Unix epoch millisecond. */
  sinceTime?: bigint;
}

/**
 * Create an InboundMessage with Connect envelope.
 */
export function createConnectMessage(
  clientId: string,
  clientType: string,
  token: string,
  version: string,
  autoSubscribe: WireSubscriptionSpec[],
  sessionId?: string
): InboundMessage {
  const connect = create(ConnectSchema, {
    clientId,
    clientType,
    token,
    version,
    sessionId: sessionId || "",
    subscriptions: autoSubscribe.map((sub) =>
      buildWireSubscription(sub)
    ),
  });

  return create(InboundMessageSchema, {
    id: generateMessageId(),
    envelope: { case: "connect", value: connect },
  });
}

/**
 * Build one client-v2 wire Subscription from a spec.
 */
function buildWireSubscription(spec: WireSubscriptionSpec): Subscription {
  const rewind = typeof spec.rewind === "number" && spec.rewind > 0 ? spec.rewind : 0;
  const sinceTime = typeof spec.sinceTime === "bigint" && spec.sinceTime > 0n ? spec.sinceTime : 0n;
  return create(SubscriptionSchema, {
    channel: spec.channel,
    ephemeral: spec.ephemeral,
    token: spec.token || "",
    // fresh 蕴含 recover（Go WithFresh 契约：Recover=true+Fresh=true）——服务端 recover 门只认 recover，单发 fresh 裁决 NONE（2026-09-20 活桥实证）
    // rewind / since_time 同理蕴含 recover（PRR-11：二者本身就是回放起点请求）
    recover:
      spec.recover === true ||
      spec.fresh === true ||
      rewind > 0 ||
      sinceTime > 0n,
    cursor: spec.cursor
      ? {
          streamEpoch: spec.cursor.streamEpoch || "",
          offset: spec.cursor.offset,
        }
      : undefined,
    fresh: spec.fresh === true,
    rewind: rewind > 0 ? rewind : undefined,
    sinceTime: sinceTime > 0n ? sinceTime : undefined,
  });
}

/**
 * Re-export the subscription spec types from the client package so the
 * wire-level builders and the client-facing API share one definition and
 * cannot drift apart.
 */
export type { SubscriptionSpec, ChannelOrSpec } from "../client/types";
export type {
  PresenceEvent,
  PresenceSnapshot,
  PresenceInfo,
  SurveyAnswer,
} from "../client/types";

/**
 * Create an InboundMessage with Subscribe envelope.
 * @param channels - Channel names or SubscriptionSpec objects with optional
 * per-channel tokens and recovery parameters.
 * @param ephemeral - When true, the subscriptions are ephemeral.
 */
export function createSubscribeMessage(
  channels: ChannelOrSpec[],
  ephemeral: boolean = false
): InboundMessage {
  const subscribe = create(SubscribeSchema, {
    subscriptions: channels.map((ch) => {
      const spec = typeof ch === "string" ? { channel: ch } : ch;
      return buildWireSubscription({
        channel: spec.channel,
        ephemeral,
        token: spec.token || "",
        // fresh 蕴含 recover（Go WithFresh 契约：Recover=true+Fresh=true）——服务端 recover 门只认 recover，单发 fresh 裁决 NONE（2026-09-20 活桥实证）
        // rewind / since_time 同理蕴含 recover（PRR-11：二者本身就是回放起点请求）
        recover:
          spec.recover === true ||
          spec.fresh === true ||
          (typeof spec.rewind === "number" && spec.rewind > 0) ||
          (typeof spec.sinceTime === "bigint" && spec.sinceTime > 0n),
        cursor: spec.cursor
          ? {
              streamEpoch: spec.cursor.streamEpoch || "",
              offset: spec.cursor.offset,
            }
          : undefined,
        fresh: spec.fresh === true,
        rewind:
          typeof spec.rewind === "number" && spec.rewind > 0
            ? spec.rewind
            : undefined,
        sinceTime:
          typeof spec.sinceTime === "bigint" && spec.sinceTime > 0n
            ? spec.sinceTime
            : undefined,
      });
    }),
  });

  return create(InboundMessageSchema, {
    id: generateMessageId(),
    envelope: { case: "subscribe", value: subscribe },
  });
}

/**
 * Create an InboundMessage with Unsubscribe envelope.
 * @param channels - Exact channel names (or wildcard patterns exactly as
 * subscribed). The wire message carries no per-channel tokens or flags.
 */
export function createUnsubscribeMessage(channels: string[]): InboundMessage {
  const unsubscribe = create(UnsubscribeSchema, {
    channels,
  });

  return create(InboundMessageSchema, {
    id: generateMessageId(),
    envelope: { case: "unsubscribe", value: unsubscribe },
  });
}

/**
 * Create an InboundMessage with Publish envelope.
 * @param transient - When true, skip persistence and only deliver to currently connected subscribers.
 * @param options.excludeSelf - Ask the server not to deliver this publication
 *   back to the publishing session's own subscription; history and other
 *   subscribers are unaffected, and a resume never replays it back (PRR-13).
 * @param options.idempotencyKey - Deduplicate the publication: the same
 *   (channel, key) pair publishes once inside the server's 2-minute window,
 *   and the duplicate still receives the FIRST publication's ack position.
 *   At most 128 bytes; empty/absent never deduplicates (PRR-13).
 * @param options.token - Per-publish authorization token forwarded to the
 *   publish ACL proxy (PRR-14, Go `WithPublishToken` parity); empty/absent
 *   carries no token.
 */
export function createPublishMessage(
  channel: string,
  msg: Message,
  transient: boolean = false,
  options?: { excludeSelf?: boolean; idempotencyKey?: string; token?: string }
): InboundMessage {
  const payload = messageToPayload(msg);
  const publish = create(PublishSchema, {
    channel,
    payload,
    transient,
    excludeSelf: options?.excludeSelf ?? false,
    idempotencyKey: options?.idempotencyKey ?? "",
    token: options?.token ?? "",
  });
  return create(InboundMessageSchema, {
    id: generateMessageId(),
    envelope: { case: "publish", value: publish },
  });
}

/**
 * Create an InboundMessage with RPC Request envelope.
 */
export function createRPCRequestMessage(
  channel: string,
  method: string,
  msg: Message
): InboundMessage {
  const payload = messageToPayload(msg);
  const rpcRequest = create(RpcRequestSchema, {
    channel,
    method,
    payload,
  });
  return create(InboundMessageSchema, {
    id: generateMessageId(),
    envelope: { case: "rpcRequest", value: rpcRequest },
  });
}

/**
 * Create an InboundMessage with Ping envelope.
 */
export function createPingMessage(): InboundMessage {
  return create(InboundMessageSchema, {
    id: generateMessageId(),
    envelope: { case: "ping", value: create(PingSchema, {}) },
  });
}

/**
 * Create an InboundMessage with Pong envelope answering a server-issued
 * Ping. The id mirrors the outbound Ping's id (an empty id still produces
 * a Pong).
 */
export function createPongMessage(id: string): InboundMessage {
  return create(InboundMessageSchema, {
    id,
    envelope: { case: "pong", value: create(PongSchema, {}) },
  });
}

/**
 * Create an InboundMessage with PresenceQuery envelope for an exact channel.
 * An empty channel is handed to the server, which rejects it.
 */
export function createPresenceQueryMessage(channel: string): InboundMessage {
  const presenceQuery = create(PresenceQuerySchema, { channel });
  return create(InboundMessageSchema, {
    id: generateMessageId(),
    envelope: { case: "presenceQuery", value: presenceQuery },
  });
}

/**
 * Create an InboundMessage with PresenceUpdate envelope (PRR-09): replaces
 * this client's own presence data on one exact channel. The map replaces the
 * member data wholesale; an empty map clears it.
 */
export function createPresenceUpdateMessage(
  channel: string,
  data: { [key: string]: string }
): InboundMessage {
  const presenceUpdate = create(PresenceUpdateSchema, { channel, data });
  return create(InboundMessageSchema, {
    id: generateMessageId(),
    envelope: { case: "presenceUpdate", value: presenceUpdate },
  });
}

/**
 * Create an InboundMessage with SurveyRequest envelope initiating a
 * channel-scoped survey. A timeoutMs <= 0 sends 0 and lets the server apply
 * its policy cap.
 */
export function createSurveyRequestMessage(
  requestId: string,
  channel: string,
  payload: Message | null,
  timeoutMs?: number
): InboundMessage {
  const surveyRequest = create(SurveyRequestSchema, {
    requestId,
    channel,
    payload: payload ? messageToPayload(payload) : undefined,
    timeoutMs: timeoutMs && timeoutMs > 0 ? timeoutMs : 0,
  });

  return create(InboundMessageSchema, {
    id: generateMessageId(),
    envelope: { case: "surveyRequest", value: surveyRequest },
  });
}

/**
 * Create an InboundMessage with SubRefresh envelope. Each item pairs a
 * channel with that channel's refreshed subscription token (PRR-12); an
 * omitted/empty token means the re-validation runs without one.
 */
export function createSubRefreshMessage(
  items: { channel: string; token?: string }[]
): InboundMessage {
  const subRefresh = create(SubRefreshSchema, {
    items: items.map((item) =>
      create(SubRefreshItemSchema, {
        channel: item.channel,
        token: item.token ?? "",
      })
    ),
  });

  return create(InboundMessageSchema, {
    id: generateMessageId(),
    envelope: { case: "subRefresh", value: subRefresh },
  });
}

/**
 * Create an InboundMessage with SurveyReply envelope.
 * @param requestId - ID of the survey request being answered.
 * @param reply - Reply message payload, or null when the reply carries an error.
 * @param err - Optional error carried in the reply instead of the payload.
 */
export function createSurveyReplyMessage(
  requestId: string,
  reply: Message | null,
  err?: { code: string; type: string; message: string }
): InboundMessage {
  const surveyReply = create(SurveyReplySchema, {
    requestId,
    payload: reply ? messageToPayload(reply) : undefined,
    error: err
      ? create(ErrorSchema, {
          code: err.code,
          type: err.type,
          message: err.message,
        })
      : undefined,
  });

  return create(InboundMessageSchema, {
    id: generateMessageId(),
    envelope: { case: "surveyReply", value: surveyReply },
  });
}

/**
 * Extract messages from a MessageBatch (the Publication wire envelope).
 */
export function extractMessages(publication: MessageBatch): ProtoMessage[] {
  return publication.messages || [];
}

/**
 * Convert a proto Message to ReceivedMessage. The server-stamped publish
 * time and publisher identity (PRR-10) surface as publishTime/clientInfo.
 */
export function messageToReceived(msg: ProtoMessage): ReceivedMessage {
  const emptyPayload = create(PayloadSchema, {
    contentType: "",
    data: { case: "binary", value: new Uint8Array(0) },
  });
  const ci = msg.clientInfo;
  return {
    id: msg.id,
    channel: msg.channel,
    offset: msg.position?.offset ?? 0n,
    offsetSet: msg.position?.offset !== undefined,
    replay: msg.replay || false,
    publishTime: msg.publishTime ?? 0n,
    clientInfo: ci
      ? { userId: ci.userId, clientId: ci.clientId, sessionId: ci.sessionId }
      : null,
    message: payloadToMessage(msg.payload ?? emptyPayload, msg.id),
  };
}

/**
 * Parse an outbound message and extract relevant data.
 */
export function parseOutboundMessage(
  msg: OutboundMessage
): {
  type: "connected" | "error" | "subscribeAck" | "unsubscribeAck" | "publishAck" | "publication" | "rpcReply" | "pong" | "subRefreshAck" | "surveyRequest" | "presenceSnapshot" | "presenceEvent" | "presenceBatch" | "ping" | "surveyResult" | "recoverComplete" | "gapNotice" | "subscribed" | "unsubscribed";
  data: any;
  id: string;
} {
  const envelope = msg.envelope;
  const id = msg.id;

  if (envelope.case === "connected") {
    return { type: "connected", data: envelope.value, id };
  } else if (envelope.case === "error") {
    return { type: "error", data: envelope.value, id };
  } else if (envelope.case === "subscribeAck") {
    return { type: "subscribeAck", data: envelope.value, id };
  } else if (envelope.case === "unsubscribeAck") {
    return { type: "unsubscribeAck", data: envelope.value, id };
  } else if (envelope.case === "publishAck") {
    return { type: "publishAck", data: envelope.value, id };
  } else if (envelope.case === "publication") {
    return { type: "publication", data: envelope.value, id };
  } else if (envelope.case === "rpcReply") {
    return { type: "rpcReply", data: envelope.value, id };
  } else if (envelope.case === "pong") {
    return { type: "pong", data: envelope.value, id };
  } else if (envelope.case === "subRefreshAck") {
    return { type: "subRefreshAck", data: envelope.value, id };
  } else if (envelope.case === "surveyRequest") {
    return { type: "surveyRequest", data: envelope.value, id };
  } else if (envelope.case === "presenceSnapshot") {
    // Presence snapshot: pushed after Connected, after SubscribeAck, or as
    // the answer to a presence query.
    return { type: "presenceSnapshot", data: envelope.value, id };
  } else if (envelope.case === "presenceEvent") {
    return { type: "presenceEvent", data: envelope.value, id };
  } else if (envelope.case === "presenceBatch") {
    // A batched presence frame (S1M-22): the server merged one channel's
    // join/leave window into one wire frame. Mapped as first-class data so
    // it never reaches the "Unknown message type" error path; the client
    // fans each event through the regular presence handler.
    return { type: "presenceBatch", data: envelope.value, id };
  } else if (envelope.case === "ping") {
    return { type: "ping", data: envelope.value, id };
  } else if (envelope.case === "surveyResult") {
    return { type: "surveyResult", data: envelope.value, id };
  } else if (envelope.case === "recoverComplete") {
    return { type: "recoverComplete", data: envelope.value, id };
  } else if (envelope.case === "gapNotice") {
    return { type: "gapNotice", data: envelope.value, id };
  } else if (envelope.case === "subscribed") {
    // Server-initiated subscription addition (PRR-11): the Server API
    // subscribed this session. Mapped as first-class data so it never
    // reaches the "Unknown message type" error path.
    return { type: "subscribed", data: envelope.value, id };
  } else if (envelope.case === "unsubscribed") {
    // Server-initiated subscription removal (PRR-11): a Server API
    // unsubscribe or a SubRefresh ACL revocation.
    return { type: "unsubscribed", data: envelope.value, id };
  }

  return { type: "error", data: new Error("Unknown message type"), id };
}

/**
 * Convert a protocol PresenceInfo to the SDK type. The data map is copied,
 * so the SDK type never aliases the wire message.
 */
export function presenceInfoFromPB(info?: PresenceInfoPB): PresenceInfo {
  if (!info) {
    return { sessionId: "", userId: "", clientId: "", connectedAt: BigInt(0), data: {} };
  }
  const data: { [key: string]: string } = {};
  for (const k of Object.keys(info.data ?? {})) {
    data[k] = info.data[k];
  }
  return {
    sessionId: info.sessionId,
    userId: info.userId,
    clientId: info.clientId,
    connectedAt: info.connectedAt,
    data,
  };
}

/**
 * Convert a protocol PresenceEvent to the SDK type. Unknown actions are
 * still delivered.
 */
export function presenceEventFromPB(ev: PresenceEventPB): PresenceEvent {
  return {
    channel: ev.channel,
    action: ev.action,
    info: presenceInfoFromPB(ev.info),
  };
}

/**
 * Convert a protocol PresenceSnapshot to the SDK type.
 */
export function presenceSnapshotFromPB(snap: PresenceSnapshotPB): PresenceSnapshot {
  return {
    channel: snap.channel,
    clients: (snap.clients || []).map(presenceInfoFromPB),
    truncated: snap.truncated,
    occupancy: snap.occupancy,
  };
}

/**
 * Convert a protocol GapNotice to the SDK type (C6). The notice is
 * informational only: it never enters the message stream and never advances
 * the channel cursor. An unset position offset stays undefined (never 0).
 */
export function gapNoticeFromPB(notice: GapNoticePB): GapNotice {
  return {
    channel: notice.channel,
    gapReason: notice.gapReason,
    streamEpoch: notice.position?.streamEpoch ?? "",
    offset: notice.position?.offset,
  };
}

/**
 * Convert a protocol RecoverComplete to the SDK type (P0-3). The outcome
 * (truncated/gap/gap_reason) is surfaced to the application; an unset
 * position offset stays undefined (never 0).
 */
export function recoveryCompleteFromPB(rc: RecoverCompletePB): RecoveryCompleteInfo {
  return {
    channel: rc.channel,
    truncated: rc.truncated,
    gap: rc.gap,
    gapReason: rc.gapReason,
    streamEpoch: rc.position?.streamEpoch ?? "",
    offset: rc.position?.offset,
  };
}

/**
 * Convert a protocol SurveyAnswer to the SDK type. The user id is read from
 * metadata.entries["user_id"] (the proto has no user_id field on answers).
 */
export function surveyAnswerFromPB(answer: SurveyAnswerPB): SurveyAnswer {
  const out: SurveyAnswer = {
    sessionId: answer.sessionId,
    userId: answer.metadata?.entries?.["user_id"] || "",
  };
  if (answer.payload) {
    out.payload = payloadToMessage(answer.payload, "");
  }
  if (answer.error) {
    out.error = new Error(`${answer.error.code}: ${answer.error.message}`);
  }
  return out;
}

/**
 * Convert a protocol Subscribed envelope to the SDK SubscriptionChange type
 * (PRR-11): the subscriptions the Server API added to this session, as the
 * server stores them.
 */
export function subscribedChangeFromPB(s: {
  subscriptions?: { channel?: string; ephemeral?: boolean }[] | null;
  reason?: SubscriptionReasonProto;
}): SubscriptionChange {
  return {
    subscribed: true,
    reason: s.reason ?? SubscriptionReasonProto.UNSPECIFIED,
    subscriptions: (s.subscriptions || []).map((sub) => ({
      channel: sub.channel || "",
      ephemeral: sub.ephemeral || false,
    })),
    channels: [],
  };
}

/**
 * Convert a protocol Unsubscribed envelope to the SDK SubscriptionChange
 * type (PRR-11): the channels a Server API unsubscribe or a SubRefresh ACL
 * revocation removed from this session.
 */
export function unsubscribedChangeFromPB(u: {
  channels?: string[] | null;
  reason?: SubscriptionReasonProto;
}): SubscriptionChange {
  return {
    subscribed: false,
    reason: u.reason ?? SubscriptionReasonProto.UNSPECIFIED,
    subscriptions: [],
    channels: [...(u.channels || [])],
  };
}

/**
 * Extract payload and error from RpcReply. Correlation is by the envelope ID
 * of the frame carrying the reply; the wire RpcReply carries no request id.
 */
export function extractRpcReply(reply: RpcReply): {
  payload: Payload | undefined;
  error: { code: string; message: string } | undefined;
} {
  return {
    payload: reply.payload,
    error: reply.error ? { code: reply.error.code, message: reply.error.message } : undefined,
  };
}

// Re-export types that might be needed
export { create };
export type { InboundMessage, OutboundMessage, Message as ProtoMessage, MessageBatch, Publish, RpcRequest, RpcReply, Subscription } from "../proto/messageloop/client/v2/service_pb";
export type { Payload, Metadata, PresenceInfo as ProtoPresenceInfo } from "../proto/messageloop/shared/v2/types_pb";
