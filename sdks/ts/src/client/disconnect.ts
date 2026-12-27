/**
 * Disconnect codes that carry a reconnect instruction (mirrors the server's
 * internal/wire table). Only the codes the SDK acts on are named here.
 */
export const DISCONNECT_INVALID_TOKEN = 3500;
export const DISCONNECT_FORCE_NO_RECONNECT = 3503;
export const DISCONNECT_UNSUPPORTED_VERSION = 3514;
/** Admission control rejected the connect; follow a preceding Redirect's retry_after_ms. */
export const DISCONNECT_SERVER_BUSY = 3515;
/** Server draining for shutdown or wrong cell; follow a preceding Redirect's retry_after_ms. */
export const DISCONNECT_SERVER_DRAINING = 3516;

/**
 * A server-signalled disconnect, carrying the numeric code from the WebSocket
 * close frame and the server's reason string.
 *
 * Before this type existed the transport surfaced only the bare `code` (the
 * `reason` was dropped and no object was constructed), so applications could
 * not tell an idle timeout from a "do not reconnect" instruction. The
 * transport now rejects its receive iterator with this error and hands it to
 * `onClose` listeners.
 */
export class DisconnectError extends Error {
  /** Numeric disconnect code: 3000, 3500-3516 (0 = no server verdict). */
  readonly code: number;
  /** Server-provided reason, empty when the close frame carried none. */
  readonly reason: string;

  constructor(code: number, reason = "") {
    super(reason ? `disconnected: ${reason} (code: ${code})` : `disconnected (code: ${code})`);
    this.name = "DisconnectError";
    this.code = code;
    this.reason = reason;
  }

  /**
   * Whether the server forbids reconnecting: 3503 (force disconnect) and 3514
   * (unsupported version) are terminal — retrying only burns attempts against
   * a server that already gave its final answer. Every other code, including
   * 3511 idle timeout and 3512 slow consumer, is treated as transient.
   */
  get terminal(): boolean {
    return (
      this.code === DISCONNECT_FORCE_NO_RECONNECT ||
      this.code === DISCONNECT_UNSUPPORTED_VERSION
    );
  }

  /**
   * Whether the disconnect invalidates the current session id. 3500 is
   * returned both for a bad token and for a refused resume (cross-namespace,
   * or another user's session); neither can succeed by presenting the same
   * session id again, so the next attempt starts a fresh session.
   */
  get rejectsResume(): boolean {
    return this.code === DISCONNECT_INVALID_TOKEN;
  }
}

/**
 * Numeric disconnect code carried in an Error envelope's metadata (PRR-14,
 * mirroring the Go SDK's disconnectFromError): on transports without a close
 * frame the server encodes the numeric disconnect code in
 * `metadata.disconnect_code` (pkg/transport/framing). Two runtime shapes can
 * occur and both are accepted:
 * - the canonical plain Struct form the JSON wire format uses (P1-22):
 *   `{ disconnect_code: 3507 }`;
 * - the protobuf message form the binary codec and `create()` produce:
 *   `{ fields: { disconnect_code: { numberValue: 3507 } } }`.
 * Returns null when the metadata is missing or the entry is not a finite
 * number, so callers keep their plain-error behavior.
 */
export function disconnectCodeFromMetadata(metadata: unknown): number | null {
  if (!metadata || typeof metadata !== "object") return null;
  const m = metadata as Record<string, unknown>;
  const plain = m["disconnect_code"];
  if (typeof plain === "number" && Number.isFinite(plain)) return plain;
  const fields = m["fields"];
  if (fields && typeof fields === "object") {
    const v = (fields as Record<string, unknown>)["disconnect_code"];
    if (
      v &&
      typeof v === "object" &&
      typeof (v as Record<string, unknown>).numberValue === "number" &&
      Number.isFinite((v as Record<string, unknown>).numberValue as number)
    ) {
      return (v as Record<string, number>).numberValue;
    }
  }
  return null;
}

/**
 * Build the DisconnectError that a DISCONNECT_ERROR error envelope describes:
 * the numeric code comes from `metadata.disconnect_code` and the reason from
 * the envelope message, so the envelope path yields exactly the same type and
 * value as the WebSocket close-frame path. Returns null for any other error
 * code, or for a DISCONNECT_ERROR without a usable (non-zero) numeric code,
 * leaving the caller's existing error handling untouched.
 */
export function disconnectFromErrorEnvelope(
  err:
    | { code?: string; message?: string; metadata?: unknown }
    | null
    | undefined
): DisconnectError | null {
  if (!err || err.code !== "DISCONNECT_ERROR") return null;
  const code = disconnectCodeFromMetadata(err.metadata);
  if (code === null || code === 0) return null;
  return new DisconnectError(code, err.message || "");
}
