// PRR-14 TS SDK parity: the publish token option reaches the Publish wire
// envelope; a DISCONNECT_ERROR error envelope unifies into the same
// DisconnectError the WebSocket close-frame path produces; the connected
// handler surfaces Connected.resumed; and the opt-in position dedupe
// (dedupeByPosition) suppresses repeated (epoch, channel, offset) triples
// while transient messages and a disabled option pass everything through.

import { create } from "@bufbuild/protobuf";
import {
  OutboundMessageSchema,
} from "../src/proto/messageloop/client/v2/service_pb";
import { MessageLoopClient } from "../src/client/client";
import { buildClientOptions, setDedupeByPosition } from "../src/client/options";
import {
  DisconnectError,
  disconnectFromErrorEnvelope,
  DISCONNECT_UNSUPPORTED_VERSION,
} from "../src/client/disconnect";
import { createTextMessage } from "../src/message";

function makeClient(setters: any[] = []): MessageLoopClient {
  return new (MessageLoopClient as any)(
    buildClientOptions(setters)
  ) as MessageLoopClient;
}

function connectedClient(setters: any[] = []): MessageLoopClient {
  const client = makeClient(setters);
  (client as any).transport = {
    send: jest.fn(async (_msg: any) => {}),
  };
  (client as any).isConnectedFlag = true;
  return client;
}

function publication(msgs: any[]) {
  return create(OutboundMessageSchema, {
    envelope: {
      case: "publication",
      value: { messages: msgs },
    },
  });
}

function textMessage(id: string, channel: string, text: string) {
  return {
    id,
    channel,
    payload: {
      contentType: "text/plain",
      data: { case: "text", value: text },
    },
  };
}

describe("PRR-14: publish token option", () => {
  it("publish() forwards the token into the wire envelope", async () => {
    const client = connectedClient();
    const send = jest.fn(async (_msg: any) => {});
    (client as any).transport = { send };

    await client.publish(
      "ns:chat",
      createTextMessage("chat.text", "hello"),
      false,
      { token: "pub-tok" }
    );

    expect(send).toHaveBeenCalledTimes(1);
    const pbMsg = send.mock.calls[0][0];
    expect(pbMsg.envelope.case).toBe("publish");
    expect(pbMsg.envelope.value.channel).toBe("ns:chat");
    expect(pbMsg.envelope.value.token).toBe("pub-tok");
  });

  it("publishWithAck() forwards the token into the wire envelope", async () => {
    const client = connectedClient();
    const sent: any[] = [];
    (client as any).transport = {
      send: jest.fn(async (msg: any) => {
        sent.push(msg);
      }),
    };

    const pending = client.publishWithAck("ns:chat", createTextMessage("chat.text", "hello"), {
      token: "ack-tok",
    });
    const ack = { id: sent[0].id, offset: 3n };
    (client as any).pendingPublish.get(sent[0].id).resolve(ack);
    await expect(pending).resolves.toEqual(ack);

    expect(sent[0].envelope.case).toBe("publish");
    expect(sent[0].envelope.value.token).toBe("ack-tok");
  });

  it("omitted token stays empty on the wire", async () => {
    const client = connectedClient();
    const send = jest.fn(async (_msg: any) => {});
    (client as any).transport = { send };

    await client.publish("ns:chat", createTextMessage("chat.text", "hello"));
    expect(send.mock.calls[0][0].envelope.value.token).toBe("");

    await client.publish("ns:chat", createTextMessage("chat.text", "hello"), true, {
      excludeSelf: true,
    });
    expect(send.mock.calls[1][0].envelope.value.token).toBe("");
    expect(send.mock.calls[1][0].envelope.value.transient).toBe(true);
  });
});

describe("PRR-14: resumed surfaced on the connected handler", () => {
  it("passes Connected.resumed through in both states", () => {
    const client = makeClient();
    const calls: Array<{ session: string; resumed: boolean }> = [];
    client.onConnected((sessionId, resumed) => calls.push({ session: sessionId, resumed }));

    const fresh = create(OutboundMessageSchema, {
      envelope: {
        case: "connected",
        value: { sessionId: "s1", streamEpoch: "e1", resumed: false, subscriptions: [{ channel: "ch1" }] },
      },
    });
    (client as any).handleMessage(fresh);

    const resumedMsg = create(OutboundMessageSchema, {
      envelope: {
        case: "connected",
        value: { sessionId: "s2", streamEpoch: "e1", resumed: true, subscriptions: [{ channel: "ch1" }] },
      },
    });
    (client as any).handleMessage(resumedMsg);

    expect(calls).toEqual([
      { session: "s1", resumed: false },
      { session: "s2", resumed: true },
    ]);
  });
});

describe("PRR-14: DISCONNECT_ERROR envelope parsing", () => {
  function disconnectEnvelope(metadata: any) {
    return create(OutboundMessageSchema, {
      envelope: {
        case: "error",
        value: {
          code: "DISCONNECT_ERROR",
          type: "transport_error",
          message: "permission denied",
          metadata,
        },
      },
    });
  }

  it("unifies the plain-form metadata (JSON wire path) into a DisconnectError", () => {
    const client = makeClient();
    (client as any).connectionState = "connected";
    const errors: Error[] = [];
    client.onError((err) => errors.push(err));

    // Server protojson emits Struct fields in canonical plain form (P1-22):
    // metadata.disconnect_code is a JSON number.
    (client as any).handleMessage(disconnectEnvelope({ disconnect_code: 3507 }));

    expect(errors).toHaveLength(1);
    expect(errors[0]).toBeInstanceOf(DisconnectError);
    const dis = errors[0] as DisconnectError;
    expect(dis.code).toBe(3507);
    expect(dis.reason).toBe("permission denied");
    // Same value the WebSocket close-frame path produces for the same code.
    expect(dis.code).toBe(
      new DisconnectError(3507, "permission denied").code
    );
    // The reconnect policy can read the verdict.
    expect((client as any).lastDisconnect).toBe(dis);
  });

  it("unifies the message-form metadata (binary proto path) into a DisconnectError", () => {
    const client = makeClient();
    (client as any).connectionState = "connected";
    const errors: Error[] = [];
    client.onError((err) => errors.push(err));

    (client as any).handleMessage(
      disconnectEnvelope({ fields: { disconnect_code: { numberValue: 3514 } } })
    );

    expect(errors).toHaveLength(1);
    const dis = errors[0] as DisconnectError;
    expect(dis.code).toBe(DISCONNECT_UNSUPPORTED_VERSION);
    expect(dis.terminal).toBe(true);
    expect(dis.reason).toBe("permission denied");
  });

  it("runs the reconnect flow instead of treating the verdict as a soft error", () => {
    const client = makeClient([setDedupeByPosition(false)]);
    const c = client as any;
    c.connectionState = "connected";
    const errors: Error[] = [];
    client.onError((err) => errors.push(err));
    const handleDisconnect = jest.spyOn(c, "handleDisconnect");

    c.handleMessage(disconnectEnvelope({ disconnect_code: 3516 }));

    expect(errors).toHaveLength(1);
    expect(errors[0]).toBeInstanceOf(DisconnectError);
    expect(handleDisconnect).toHaveBeenCalledTimes(1);
  });

  it("fails a pending connect with the DisconnectError", () => {
    const client = makeClient();
    const c = client as any;
    c.connectionState = "connecting";
    const errors: Error[] = [];
    client.onError((err) => errors.push(err));
    const rejected: Error[] = [];
    c.connectWaitReject = (err: Error) => rejected.push(err);

    c.handleMessage(disconnectEnvelope({ disconnect_code: 3500 }));

    expect(rejected).toHaveLength(1);
    expect(rejected[0]).toBeInstanceOf(DisconnectError);
    expect((rejected[0] as DisconnectError).code).toBe(3500);
    expect((rejected[0] as DisconnectError).rejectsResume).toBe(true);
    expect((client as any).lastDisconnect).toBe(rejected[0]);
  });

  it("keeps the plain-error behavior for other codes and malformed metadata", () => {
    const client = makeClient();
    const c = client as any;
    c.connectionState = "connected";
    const errors: Error[] = [];
    client.onError((err) => errors.push(err));

    // A non-DISCONNECT_ERROR envelope is untouched.
    const plain = create(OutboundMessageSchema, {
      envelope: {
        case: "error",
        value: {
          code: "PERMISSION_DENIED",
          type: "acl_error",
          message: "publish denied",
        },
      },
    });
    c.handleMessage(plain);

    // DISCONNECT_ERROR with a non-numeric disconnect_code is malformed: it
    // keeps the plain error, same rule as the Go SDK.
    c.handleMessage(disconnectEnvelope({ disconnect_code: "3507" }));
    // ...as is a missing metadata field.
    c.handleMessage(
      create(OutboundMessageSchema, {
        envelope: {
          case: "error",
          value: {
            code: "DISCONNECT_ERROR",
            type: "transport_error",
            message: "no metadata",
          },
        },
      })
    );

    expect(errors).toHaveLength(3);
    for (const err of errors) {
      expect(err).not.toBeInstanceOf(DisconnectError);
    }
    expect((errors[0] as any).code).toBe("PERMISSION_DENIED");
    // The malformed DISCONNECT_ERROR keeps the plain error (its envelope
    // message) and its string code attribute.
    expect((errors[1] as any).code).toBe("DISCONNECT_ERROR");
    expect(errors[1].message).toContain("permission denied");
    expect(errors[2].message).toContain("no metadata");
    // No verdict recorded, no reconnect flow triggered for soft errors.
    expect(c.lastDisconnect).toBeNull();
  });

  it("exposes the parser standalone with null for non-disconnect errors", () => {
    expect(disconnectFromErrorEnvelope({ code: "OTHER", metadata: { disconnect_code: 3507 } })).toBeNull();
    const dis = disconnectFromErrorEnvelope({
      code: "DISCONNECT_ERROR",
      message: "draining",
      metadata: { disconnect_code: 3516 },
    });
    expect(dis).toBeInstanceOf(DisconnectError);
    expect(dis!.code).toBe(3516);
    expect(dis!.reason).toBe("draining");
    expect(disconnectFromErrorEnvelope(null)).toBeNull();
  });
});

describe("PRR-14: position dedupe (dedupeByPosition)", () => {
  it("is disabled by default", () => {
    expect(buildClientOptions([]).dedupeByPosition).toBe(false);
    expect(buildClientOptions([setDedupeByPosition(true)]).dedupeByPosition).toBe(true);
  });

  it("suppresses repeated (epoch, channel, offset) triples when enabled", () => {
    const client = connectedClient([setDedupeByPosition(true)]);
    const handler = jest.fn();
    client.onMessage(handler);

    // One batched frame carrying [offset 1, offset 1, offset 2]: deduped
    // entry by entry, the rest delivered in order.
    (client as any).handleMessage(
      publication([
        { ...textMessage("m1", "ns:chat", "m1"), position: { streamEpoch: "ep1", offset: 1n } },
        { ...textMessage("m1-dup", "ns:chat", "m1-dup"), position: { streamEpoch: "ep1", offset: 1n } },
        { ...textMessage("m2", "ns:chat", "m2"), position: { streamEpoch: "ep1", offset: 2n } },
      ])
    );
    expect(handler).toHaveBeenCalledTimes(1);
    expect(handler.mock.calls[0][0].map((m: any) => m.id)).toEqual(["m1", "m2"]);

    // The same triple again — live — is suppressed.
    (client as any).handleMessage(
      publication([
        { ...textMessage("m1-retry", "ns:chat", "m1-retry"), position: { streamEpoch: "ep1", offset: 1n } },
      ])
    );
    expect(handler).toHaveBeenCalledTimes(1);

    // ...and as a replay too.
    (client as any).handleMessage(
      publication([
        {
          ...textMessage("m1-replay", "ns:chat", "m1-replay"),
          replay: true,
          position: { streamEpoch: "ep1", offset: 1n },
        },
      ])
    );
    expect(handler).toHaveBeenCalledTimes(1);

    // A different channel with the same offset is a different key.
    (client as any).handleMessage(
      publication([
        { ...textMessage("o1", "ns:other", "o1"), position: { streamEpoch: "ep1", offset: 1n } },
      ])
    );
    expect(handler).toHaveBeenCalledTimes(2);
    expect(handler.mock.calls[1][0][0].message.data.text).toBe("o1");

    // A new stream epoch resets the watermark: offset 1 in ep2 is delivered.
    (client as any).handleMessage(
      publication([
        { ...textMessage("m1-ep2", "ns:chat", "m1-ep2"), position: { streamEpoch: "ep2", offset: 1n } },
      ])
    );
    expect(handler).toHaveBeenCalledTimes(3);
    expect(handler.mock.calls[2][0][0].message.data.text).toBe("m1-ep2");

    // Transient messages carry no position and are never deduplicated.
    (client as any).handleMessage(
      publication([
        textMessage("t1", "ns:chat", "t"),
        textMessage("t2", "ns:chat", "t"),
      ])
    );
    expect(handler).toHaveBeenCalledTimes(4);
    expect(handler.mock.calls[3][0]).toHaveLength(2);

    // Nothing else may arrive: the suppressed duplicates stay suppressed.
    expect(handler).toHaveBeenCalledTimes(4);
  });

  it("delivers duplicates unchanged when disabled (default)", () => {
    const client = connectedClient();
    const handler = jest.fn();
    client.onMessage(handler);

    (client as any).handleMessage(
      publication([
        { ...textMessage("m1", "ns:chat", "m1"), position: { streamEpoch: "ep1", offset: 1n } },
        { ...textMessage("m1-dup", "ns:chat", "m1-dup"), position: { streamEpoch: "ep1", offset: 1n } },
      ])
    );
    (client as any).handleMessage(
      publication([
        { ...textMessage("m1-again", "ns:chat", "m1-again"), position: { streamEpoch: "ep1", offset: 1n } },
      ])
    );

    expect(handler).toHaveBeenCalledTimes(2);
    expect(handler.mock.calls[0][0]).toHaveLength(2);
    expect(handler.mock.calls[1][0][0].message.data.text).toBe("m1-again");
  });
});
