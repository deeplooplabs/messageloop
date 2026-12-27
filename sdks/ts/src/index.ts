// Main exports
export { MessageLoopClient } from "./client";
export type { ClientOptions, ClientOption } from "./client";
export {
  DisconnectError,
  DISCONNECT_INVALID_TOKEN,
  DISCONNECT_FORCE_NO_RECONNECT,
  DISCONNECT_UNSUPPORTED_VERSION,
} from "./client/disconnect";
// DISCONNECT_ERROR envelope parsing (PRR-14): the same DisconnectError the
// WebSocket close-frame path produces, built from an error envelope's
// metadata.
export {
  disconnectFromErrorEnvelope,
  disconnectCodeFromMetadata,
} from "./client/disconnect";
export type {
  IClient,
  ConnectionState,
  ConnectionStateChangeEvent,
  SubscriptionSpec,
  ChannelOrSpec,
  PresenceInfo,
  PresenceEvent,
  PresenceSnapshot,
  SurveyAnswer,
  GapNotice,
  RecoveryCompleteInfo,
  SubscriptionChange,
  SubscribedEntry,
  SubRefreshItem,
  SubRefreshAck,
} from "./client/types";
// The presence action enum is re-exported as a value too, so consumers can
// compare `event.action === PresenceAction.LEAVE` (PRR-09). The subscription
// reason enum likewise (PRR-11): compare `change.reason ===
// SubscriptionReason.ACL_REVOKED`.
export {
  PresenceAction,
  SubscriptionReason,
} from "./proto/messageloop/client/v2/service_pb";

// Transport exports
export type { Transport, TransportFactory } from "./transport/transport";
export { WebSocketTransport } from "./transport/websocket";

// Codec exports
export type { Codec } from "./transport/codec/codec";
export { JSONCodec, jsonCodec, ProtobufCodec, protobufCodec } from "./transport/codec";

// Message exports
export {
  createMessage,
  createJSONMessage,
  createBinaryMessage,
  createTextMessage,
  createData,
  messageToPayload,
  payloadToMessage,
  dataAs,
  isJSONData,
  isBinaryData,
  isTextData,
  type Message,
  type Data,
  type DataType,
  type ReceivedMessage,
  type ClientInfo,
} from "./message";

// Converter exports
export {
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
  generateMessageId,
  parseOutboundMessage,
  extractRpcReply,
  type Payload,
  type Metadata,
} from "./message";

// Option builders
export {
  setEncoding,
  setClientId,
  setClientType,
  setToken,
  setVersion,
  setAutoSubscribe,
  setPingInterval,
  setPingTimeout,
  setConnectTimeout,
  setRPCTimeout,
  setEphemeral,
  setAutoReconnect,
  setReconnectDelay,
  setReconnectBackoff,
  setReconnectMaxAttempts,
  setDedupeByPosition,
} from "./client/options";
