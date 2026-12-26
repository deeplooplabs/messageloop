import { create } from "@bufbuild/protobuf";
import {
  ConnectedSchema,
  OutboundMessageSchema,
  RedirectSchema,
} from "../src/proto/messageloop/client/v2/service_pb";
import {
  MessageLoopClient,
  reconnectDelay,
} from "../src/client/client";
import { buildClientOptions, setAllowRedirect } from "../src/client/options";
import { DisconnectError } from "../src/client/disconnect";

/**
 * Minimal client factory for private-field tests (same style as the
 * regression tests): construct without dialing and poke the internals.
 */
function makeClient(setters: ReturnType<typeof setAllowRedirect>[] = []) {
  return new (MessageLoopClient as any)(
    buildClientOptions(setters as any)
  ) as any;
}

function redirectEnvelope(
  endpoint: string,
  retryAfterMs: number,
  reason = 1
) {
  return create(OutboundMessageSchema, {
    id: "redirect-1",
    envelope: {
      case: "redirect",
      value: create(RedirectSchema, {
        endpoint,
        retryAfterMs,
        reason: reason as any,
      }),
    },
  });
}

describe("S1M-06: reconnectDelay composes jitter with retry_after", () => {
  it("takes retry_after when it exceeds the jittered delay", () => {
    expect(reconnectDelay(1000, 2, 0, 5000, 0.999, { retryAfterMs: 8000 })).toBe(
      8000
    );
  });

  it("keeps the jittered delay when retry_after is smaller", () => {
    // jitteredDelay(1000, 2, 0, 30000, 0.5) = 500
    expect(reconnectDelay(1000, 2, 0, 30000, 0.5, { retryAfterMs: 200 })).toBe(
      500
    );
  });

  it("is pure jitter without a Redirect (behavior-unchanged gate)", () => {
    expect(reconnectDelay(1000, 2, 0, 30000, 0.5, null)).toBe(500);
    expect(reconnectDelay(1000, 2, 0, 30000, 0.5, undefined as any)).toBe(500);
  });

  it("is not capped by reconnectMaxDelay when retry_after is larger", () => {
    // The jitter bound is 5ms but the server asked for 60s.
    expect(reconnectDelay(1, 2, 0, 5, 0.999, { retryAfterMs: 60000 })).toBe(
      60000
    );
  });
});

describe("S1M-06: Redirect envelope is recorded, not an error", () => {
  it("records (endpoint, retry_after_ms, reason) without touching state", () => {
    const client = makeClient();
    client.isConnectedFlag = true;
    client.connectionState = "connected";
    const errorHandler = jest.fn();
    client.onError(errorHandler);

    client.handleMessage(redirectEnvelope("wss://alt.example/mloop", 2500, 1));

    expect(client.redirect).toEqual({
      endpoint: "wss://alt.example/mloop",
      retryAfterMs: 2500,
      reason: 1,
    });
    // Not an error, no connection-state change.
    expect(errorHandler).not.toHaveBeenCalled();
    expect(client.isConnectedFlag).toBe(true);
    expect(client.connectionState).toBe("connected");
    expect(client.isReconnecting).toBe(false);
  });

  it("retains the record when no disconnect follows (abnormal ordering)", () => {
    const client = makeClient();
    client.handleMessage(redirectEnvelope("wss://alt.example", 1000));
    // Nothing else happens: the record is still there for the next reconnect.
    expect(client.redirect).not.toBeNull();
    expect(client.takeRedirect()).toEqual({
      endpoint: "wss://alt.example",
      retryAfterMs: 1000,
      reason: 1,
    });
    // Consumed exactly once.
    expect(client.redirect).toBeNull();
    expect(client.takeRedirect()).toBeNull();
  });
});

describe("S1M-06: endpoint following", () => {
  it("follows a same-scheme endpoint (ws to ws)", () => {
    const client = makeClient();
    client.url = "ws://original.example:8080/ws";
    expect(client.redirectDialTarget("ws://alt.example:8080/ws")).toBe(
      "ws://alt.example:8080/ws"
    );
  });

  it("follows a same-scheme endpoint (wss to wss)", () => {
    const client = makeClient();
    client.url = "wss://original.example/mloop";
    expect(client.redirectDialTarget("wss://alt.example/mloop")).toBe(
      "wss://alt.example/mloop"
    );
  });

  it("refuses a scheme mismatch (ws vs wss) like allowRedirect=false", () => {
    const client = makeClient();
    client.url = "ws://original.example:8080/ws";
    expect(client.redirectDialTarget("wss://alt.example/mloop")).toBe(
      "ws://original.example:8080/ws"
    );
  });

  it("ignores the endpoint when allowRedirect is false", () => {
    const client = makeClient([setAllowRedirect(false)]);
    expect(client.options.allowRedirect).toBe(false);
    client.url = "wss://original.example/mloop";
    expect(client.redirectDialTarget("wss://alt.example/mloop")).toBe(
      "wss://original.example/mloop"
    );
  });

  it("treats an empty endpoint as a no-op", () => {
    const client = makeClient();
    client.url = "wss://original.example/mloop";
    expect(client.redirectDialTarget("")).toBe("wss://original.example/mloop");
  });
});

describe("S1M-06: retry_after scheduling", () => {
  it("waits at least retry_after_ms before the attempt and consumes the record", () => {
    jest.useFakeTimers();
    try {
      const client = makeClient();
      client.options.reconnectInitialDelay = 1;
      client.options.reconnectMaxDelay = 5;
      client.lastDisconnect = new DisconnectError(3515, "busy");
      client.redirect = {
        endpoint: "wss://alt.example/mloop",
        retryAfterMs: 5000,
        reason: 3,
      };
      const spy = jest
        .spyOn(MessageLoopClient.prototype as any, "reconnect")
        .mockResolvedValue(undefined);

      client.attemptReconnect();

      jest.advanceTimersByTime(4999);
      expect(spy).not.toHaveBeenCalled();
      jest.advanceTimersByTime(1);
      expect(spy).toHaveBeenCalledTimes(1);
      // The endpoint rides along to this one dial.
      expect(spy).toHaveBeenLastCalledWith("wss://alt.example/mloop");
      // Consumed by the one attempt.
      expect(client.redirect).toBeNull();

      spy.mockRestore();
    } finally {
      jest.useRealTimers();
    }
  });

  it("schedules a plain jitter attempt when no Redirect is pending", () => {
    jest.useFakeTimers();
    try {
      const client = makeClient();
      client.options.reconnectInitialDelay = 10;
      client.options.reconnectMaxDelay = 20;
      client.lastDisconnect = new DisconnectError(3512, "slow consumer");
      const spy = jest
        .spyOn(MessageLoopClient.prototype as any, "reconnect")
        .mockResolvedValue(undefined);

      client.attemptReconnect();
      // The pure-jitter delay is sampled in [0, 10ms) here, so the attempt
      // must have fired within 19ms — without any retry_after raise.
      jest.advanceTimersByTime(19);
      expect(spy).toHaveBeenCalledTimes(1);
      expect(spy).toHaveBeenLastCalledWith("");

      spy.mockRestore();
    } finally {
      jest.useRealTimers();
    }
  });
});

describe("S1M-06: cell_id echo", () => {
  it("records Connected.cell_id and clears pending Redirect guidance", () => {
    const client = makeClient();
    client.redirect = { endpoint: "wss://alt", retryAfterMs: 5, reason: 1 };

    const connected = create(OutboundMessageSchema, {
      id: "c1",
      envelope: {
        case: "connected",
        value: create(ConnectedSchema, {
          sessionId: "s1",
          streamEpoch: "e1",
          cellId: "cell-a",
        }),
      },
    });
    client.handleMessage(connected);

    expect(client.cellId).toBe("cell-a");
    expect(client.redirect).toBeNull();
  });

  it("echoes cell_id on a resume Connect only", async () => {
    const client = makeClient();
    client.transport = { send: jest.fn().mockResolvedValue(undefined) };
    client.isConnectedFlag = true;
    client.isReconnecting = true;
    client.sessionId = "s1";
    client.cellId = "cell-a";

    await client.connect();

    const sent = (client.transport.send as jest.Mock).mock.calls[0][0];
    expect(sent.envelope.case).toBe("connect");
    expect(sent.envelope.value.sessionId).toBe("s1");
    expect(sent.envelope.value.cellId).toBe("cell-a");
  });

  it("never carries cell_id on a fresh-session Connect", async () => {
    const client = makeClient();
    client.transport = { send: jest.fn().mockResolvedValue(undefined) };
    client.isConnectedFlag = true;
    client.isReconnecting = false;
    client.sessionId = null;
    client.cellId = "cell-a";

    await client.connect();

    const sent = (client.transport.send as jest.Mock).mock.calls[0][0];
    expect(sent.envelope.value.cellId).toBe("");
  });

  it("drops the echo when the resume was refused (fresh session)", async () => {
    const client = makeClient();
    client.transport = { send: jest.fn().mockResolvedValue(undefined) };
    client.isConnectedFlag = true;
    client.isReconnecting = true;
    // 3500 handling cleared the session id before the attempt.
    client.sessionId = null;
    client.cellId = "cell-a";

    await client.connect();

    const sent = (client.transport.send as jest.Mock).mock.calls[0][0];
    expect(sent.envelope.value.sessionId).toBe("");
    expect(sent.envelope.value.cellId).toBe("");
  });
});

describe("S1M-06: 3515 / 3516 reconnect", () => {
  it.each([3515, 3516])(
    "treats %i as transient and schedules a reconnect",
    (code) => {
      jest.useFakeTimers();
      try {
        const client = makeClient();
        client.options.reconnectInitialDelay = 1;
        client.options.reconnectMaxDelay = 2;
        client.connectionState = "disconnected";
        const spy = jest
          .spyOn(MessageLoopClient.prototype as any, "reconnect")
          .mockResolvedValue(undefined);

        client.lastDisconnect = new DisconnectError(code, "test");
        client.attemptReconnect();

        expect(client.isReconnecting).toBe(true);
        jest.advanceTimersByTime(5);
        expect(spy).toHaveBeenCalled();

        spy.mockRestore();
      } finally {
        jest.useRealTimers();
      }
    }
  );
});
