// PRR-10 TS SDK tests: the server-stamped publish_time and client_info
// surface on received messages through the shared live/replay consumer path
// (deliverMessages) and the wire-level converters; messages without the
// stamps carry the zero values (never fabricated).

import { create } from "@bufbuild/protobuf";
import { OutboundMessageSchema, MessageSchema } from "../src/proto/messageloop/client/v2/service_pb";
import { MessageLoopClient } from "../src/client/client";
import { buildClientOptions } from "../src/client/options";
import { messageToReceived } from "../src/message/converters";
import { protoToReceivedMessage } from "../src/message/message";

function makeClient(): MessageLoopClient {
  return new (MessageLoopClient as any)(
    buildClientOptions([])
  ) as MessageLoopClient;
}

function connectedClient(): MessageLoopClient {
  const client = makeClient();
  (client as any).transport = {
    send: jest.fn(async (_msg: any) => {}),
  };
  (client as any).isConnectedFlag = true;
  return client;
}

describe("PRR-10: publish_time and client_info", () => {
  it("deliverMessages surfaces both stamps on live and replayed messages", async () => {
    const client = connectedClient();
    const handler = jest.fn();
    client.onMessage(handler);

    const original = 1700000000000n;
    const frame = create(OutboundMessageSchema, {
      envelope: {
        case: "publication",
        value: {
          messages: [
            {
              id: "m1",
              channel: "ch1",
              replay: true,
              position: { streamEpoch: "e", offset: 42n },
              publishTime: original,
              clientInfo: { userId: "u1", clientId: "c1", sessionId: "s1" },
              payload: {
                contentType: "text/plain",
                data: { case: "text", value: "recovered" },
              },
            },
            {
              // Server-side publication: no stamps.
              id: "m2",
              channel: "ch1",
              position: { streamEpoch: "e", offset: 43n },
              payload: {
                contentType: "text/plain",
                data: { case: "text", value: "admin" },
              },
            },
          ],
        },
      },
    });
    (client as any).handleMessage(frame);

    expect(handler).toHaveBeenCalledTimes(1);
    const msgs = handler.mock.calls[0][0];
    expect(msgs).toHaveLength(2);

    expect(msgs[0].publishTime).toBe(original);
    expect(msgs[0].clientInfo).toEqual({ userId: "u1", clientId: "c1", sessionId: "s1" });
    expect(msgs[0].replay).toBe(true);

    expect(msgs[1].publishTime).toBe(0n);
    expect(msgs[1].clientInfo).toBeNull();
  });

  it("messageToReceived maps the stamps and their absence", () => {
    const withStamps = create(MessageSchema, {
      id: "m1",
      channel: "ch",
      publishTime: 1700000000000n,
      clientInfo: { userId: "u", clientId: "c", sessionId: "s" },
    });
    const got = messageToReceived(withStamps);
    expect(got.publishTime).toBe(1700000000000n);
    expect(got.clientInfo).toEqual({ userId: "u", clientId: "c", sessionId: "s" });

    const bare = create(MessageSchema, { id: "m2", channel: "ch" });
    const gotBare = messageToReceived(bare);
    expect(gotBare.publishTime).toBe(0n);
    expect(gotBare.clientInfo).toBeNull();
  });

  it("protoToReceivedMessage (both modules) defaults absent stamps", () => {
    const got = protoToReceivedMessage({ id: "m", channel: "ch", replay: true });
    expect(got.publishTime).toBe(0n);
    expect(got.clientInfo).toBeNull();

    const got2 = protoToReceivedMessage({
      id: "m",
      channel: "ch",
      publishTime: 7n,
      clientInfo: { userId: "u", clientId: "c", sessionId: "s" },
    });
    expect(got2.publishTime).toBe(7n);
    expect(got2.clientInfo).toEqual({ userId: "u", clientId: "c", sessionId: "s" });
  });
});
