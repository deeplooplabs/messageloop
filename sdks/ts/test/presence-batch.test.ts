// S1M-22 TS SDK: a batched presence frame (field 21) is a first-class
// envelope — the converter maps it, the client fans each event through the
// regular onPresence handler in batch order, and it never reaches the
// "Unknown message type" error path. Batching is transparent to the
// application: only the frame rate drops.

import { create } from "@bufbuild/protobuf";
import { OutboundMessageSchema } from "../src/proto/messageloop/client/v2/service_pb";
import { MessageLoopClient } from "../src/client/client";
import { buildClientOptions } from "../src/client/options";
import { parseOutboundMessage } from "../src/message/converters";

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

function batchFrame(events: any[]) {
  return create(OutboundMessageSchema, {
    envelope: { case: "presenceBatch", value: { events } },
  });
}

function presenceEvent(sessionId: string, action: string) {
  return { info: { sessionId }, action };
}

describe("S1M-22: presence batch", () => {
  it("parseOutboundMessage maps presenceBatch instead of the unknown-type error", () => {
    const msg = batchFrame([presenceEvent("s1", "join")]);
    const parsed = parseOutboundMessage(msg);
    expect(parsed.type).toBe("presenceBatch");
    expect(parsed.data.events).toHaveLength(1);
  });

  it("each batch event reaches onPresence in batch order; an empty batch calls nothing", () => {
    const client = connectedClient();
    const handler = jest.fn();
    const errorHandler = jest.fn();
    client.onPresence(handler);
    client.onError(errorHandler);

    (client as any).handleMessage(
      batchFrame([
        presenceEvent("s1", "join"),
        presenceEvent("s2", "join"),
        presenceEvent("s3", "leave"),
      ])
    );

    expect(handler).toHaveBeenCalledTimes(3);
    const sessions = handler.mock.calls.map((c: any) => c[0].info.sessionId);
    expect(sessions).toEqual(["s1", "s2", "s3"]);
    const actions = handler.mock.calls.map((c: any) => c[0].action);
    expect(actions).toEqual(["join", "join", "leave"]);
    expect(errorHandler).not.toHaveBeenCalled();

    // An empty batch calls nothing.
    handler.mockClear();
    (client as any).handleMessage(batchFrame([]));
    expect(handler).not.toHaveBeenCalled();
  });

  it("mixed single-event and batch frames are indistinguishable at the handler level", () => {
    const client = connectedClient();
    const handler = jest.fn();
    client.onPresence(handler);

    (client as any).handleMessage(
      batchFrame([presenceEvent("s1", "join"), presenceEvent("s2", "join")])
    );
    (client as any).handleMessage(
      create(OutboundMessageSchema, {
        envelope: {
          case: "presenceEvent",
          value: presenceEvent("s3", "join"),
        },
      })
    );
    (client as any).handleMessage(
      batchFrame([presenceEvent("s4", "leave")])
    );

    expect(handler).toHaveBeenCalledTimes(4);
    const sessions = handler.mock.calls.map((c: any) => c[0].info.sessionId);
    expect(sessions).toEqual(["s1", "s2", "s3", "s4"]);
  });

  it("nil/missing event entries are skipped without calling the handler", () => {
    const client = connectedClient();
    const handler = jest.fn();
    client.onPresence(handler);

    (client as any).handleMessage(
      batchFrame([null, presenceEvent("s9", "join"), undefined])
    );

    expect(handler).toHaveBeenCalledTimes(1);
    expect(handler.mock.calls[0][0].info.sessionId).toBe("s9");
  });
});
