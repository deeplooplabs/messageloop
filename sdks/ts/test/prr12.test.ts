// PRR-12 TS SDK: SubRefresh re-shaping (D13-A). The call waits for the ack
// and resolves with the server's revoked list; a backend failure arrives as
// a top-level error frame (onError) while the subscription bookkeeping keeps
// the channel; per-item input rejections are error frames too and never fail
// the call.

import { create } from "@bufbuild/protobuf";
import {
  OutboundMessageSchema,
} from "../src/proto/messageloop/client/v2/service_pb";
import { MessageLoopClient } from "../src/client/client";
import { buildClientOptions } from "../src/client/options";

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

function flush(): Promise<void> {
  return Promise.resolve().then(async () => {
    for (let i = 0; i < 6; i++) {
      await Promise.resolve();
    }
  });
}

describe("PRR-12: subRefresh revocation and backend failure", () => {
  it("resolves with the ack's revoked list (proxy ACL denial)", async () => {
    const client = connectedClient();
    const sent: any[] = [];
    (client as any).transport = {
      send: jest.fn(async (msg: any) => {
        sent.push(msg);
      }),
    };

    const pending = client.subRefresh([{ channel: "ns:chat", token: "tok-2" }]);
    await flush();

    const ack = create(OutboundMessageSchema, {
      id: sent[0].id,
      envelope: {
        case: "subRefreshAck",
        value: { revoked: ["ns:chat"] },
      },
    });
    (client as any).handleMessage(ack);

    await expect(pending).resolves.toEqual({ revoked: ["ns:chat"] });
  });

  it("keeps the subscription on a backend failure: error frame on onError, empty revoked", async () => {
    const client = connectedClient();
    // Seed the local bookkeeping: the channel is subscribed with a token.
    (client as any).subscribedChannels = new Map([["ns:chat", "tok-1"]]);

    const errors: Error[] = [];
    client.onError((err) => errors.push(err));

    const sent: any[] = [];
    (client as any).transport = {
      send: jest.fn(async (msg: any) => {
        sent.push(msg);
      }),
    };

    const pending = client.subRefresh([{ channel: "ns:chat", token: "tok-2" }]);
    await flush();

    // The server reports the failed re-validation as a fixed-message
    // PROXY_ERROR frame naming the channel, then acks with an empty revoked.
    const errFrame = create(OutboundMessageSchema, {
      id: sent[0].id,
      envelope: {
        case: "error",
        value: {
          code: "PROXY_ERROR",
          type: "proxy_error",
          message: "subscription refresh backend failed",
          metadata: { fields: { channel: { stringValue: "ns:chat" } } },
        },
      },
    });
    (client as any).handleMessage(errFrame);

    const ack = create(OutboundMessageSchema, {
      id: sent[0].id,
      envelope: { case: "subRefreshAck", value: { revoked: [] } },
    });
    (client as any).handleMessage(ack);

    // The call resolves on the ack; the failure is informational only.
    await expect(pending).resolves.toEqual({ revoked: [] });
    expect(errors).toHaveLength(1);
    expect((errors[0] as any).code).toBe("PROXY_ERROR");

    // The channel keeps its subscription (and its locally known token).
    expect(client.getSubscribedChannels()).toEqual(["ns:chat"]);
  });

  it("per-item input rejections are error frames; the call still resolves on the ack", async () => {
    const client = connectedClient();
    const errors: Error[] = [];
    client.onError((err) => errors.push(err));

    const sent: any[] = [];
    (client as any).transport = {
      send: jest.fn(async (msg: any) => {
        sent.push(msg);
      }),
    };

    const pending = client.subRefresh([{ channel: "acme:ghost" }]);
    await flush();

    const errFrame = create(OutboundMessageSchema, {
      id: sent[0].id,
      envelope: {
        case: "error",
        value: {
          code: "BAD_REQUEST",
          type: "request_error",
          message: 'not subscribed to channel "acme:ghost"',
          metadata: { fields: { channel: { stringValue: "acme:ghost" } } },
        },
      },
    });
    (client as any).handleMessage(errFrame);

    const ack = create(OutboundMessageSchema, {
      id: sent[0].id,
      envelope: { case: "subRefreshAck", value: { revoked: [] } },
    });
    (client as any).handleMessage(ack);

    await expect(pending).resolves.toEqual({ revoked: [] });
    expect(errors).toHaveLength(1);
    expect((errors[0] as any).code).toBe("BAD_REQUEST");
  });

  it("drops a stale ack without a pending match", async () => {
    const client = connectedClient();

    const ack = create(OutboundMessageSchema, {
      id: "no-such-request",
      envelope: { case: "subRefreshAck", value: { revoked: ["ns:x"] } },
    });
    expect(() => (client as any).handleMessage(ack)).not.toThrow();
  });
});
