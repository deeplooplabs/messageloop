// PRR-11 TS SDK: the server-initiated subscribed / unsubscribed envelopes
// are first-class (converter + onSubscribedChange dispatch + local
// bookkeeping), and the rewind / since_time subscription options carry the
// wire fields (implying recover, like fresh).

import { create } from "@bufbuild/protobuf";
import {
  OutboundMessageSchema,
  SubscriptionReason,
} from "../src/proto/messageloop/client/v2/service_pb";
import { MessageLoopClient } from "../src/client/client";
import { buildClientOptions } from "../src/client/options";
import { createSubscribeMessage, parseOutboundMessage } from "../src/message/converters";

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

describe("PRR-11: server-initiated subscription changes", () => {
  it("parseOutboundMessage maps subscribed/unsubscribed as first-class data", () => {
    const subscribed = create(OutboundMessageSchema, {
      envelope: {
        case: "subscribed",
        value: {
          subscriptions: [{ channel: "ns:ch", ephemeral: true }],
          reason: SubscriptionReason.SERVER_API,
        },
      },
    });
    const parsedSub = parseOutboundMessage(subscribed);
    expect(parsedSub.type).toBe("subscribed");
    expect(parsedSub.data.subscriptions[0].channel).toBe("ns:ch");

    const unsubscribed = create(OutboundMessageSchema, {
      envelope: {
        case: "unsubscribed",
        value: {
          channels: ["ns:ch"],
          reason: SubscriptionReason.ACL_REVOKED,
        },
      },
    });
    const parsedUnsub = parseOutboundMessage(unsubscribed);
    expect(parsedUnsub.type).toBe("unsubscribed");
    expect(parsedUnsub.data.channels).toEqual(["ns:ch"]);
  });

  it("dispatches to onSubscribedChange with the converted change", () => {
    const client = connectedClient();
    const handler = jest.fn();
    const errorHandler = jest.fn();
    client.onSubscribedChange(handler);
    client.onError(errorHandler);

    const msg = create(OutboundMessageSchema, {
      envelope: {
        case: "unsubscribed",
        value: {
          channels: ["ns:revoked"],
          reason: SubscriptionReason.ACL_REVOKED,
        },
      },
    });
    (client as any).handleMessage(msg);

    expect(handler).toHaveBeenCalledTimes(1);
    const change = handler.mock.calls[0][0];
    expect(change.subscribed).toBe(false);
    expect(change.reason).toBe(SubscriptionReason.ACL_REVOKED);
    expect(change.channels).toEqual(["ns:revoked"]);
    expect(errorHandler).not.toHaveBeenCalled();
  });

  it("keeps the local subscription bookkeeping in sync", () => {
    const client = connectedClient();

    const added = create(OutboundMessageSchema, {
      envelope: {
        case: "subscribed",
        value: {
          subscriptions: [{ channel: "ns:added", ephemeral: false }],
          reason: SubscriptionReason.SERVER_API,
        },
      },
    });
    (client as any).handleMessage(added);
    expect((client as any).subscribedChannels.has("ns:added")).toBe(true);

    const removed = create(OutboundMessageSchema, {
      envelope: {
        case: "unsubscribed",
        value: { channels: ["ns:added"], reason: SubscriptionReason.SERVER_API },
      },
    });
    (client as any).handleMessage(removed);
    expect((client as any).subscribedChannels.has("ns:added")).toBe(false);
  });

  it("never surfaces the client's own acks through onSubscribedChange", () => {
    const client = connectedClient();
    const handler = jest.fn();
    client.onSubscribedChange(handler);

    const ack = create(OutboundMessageSchema, {
      id: "req-1",
      envelope: {
        case: "subscribeAck",
        value: { subscriptions: [{ channel: "ns:mine" }] },
      },
    });
    (client as any).handleMessage(ack);
    expect(handler).not.toHaveBeenCalled();
  });
});

describe("PRR-11: rewind / since_time subscribe options", () => {
  it("carries rewind and since_time on the wire and implies recover", () => {
    const msg = createSubscribeMessage([
      { channel: "ns:rewind", rewind: 20 },
      { channel: "ns:since", sinceTime: 1700000000000n },
      { channel: "ns:plain" },
    ]);

    if (msg.envelope.case !== "subscribe") {
      throw new Error(`expected the subscribe envelope, got ${msg.envelope.case}`);
    }
    const subs = msg.envelope.value.subscriptions;
    expect(subs).toHaveLength(3);

    expect(subs[0].rewind).toBe(20);
    expect(subs[0].sinceTime).toBe(0n);
    expect(subs[0].recover).toBe(true); // rewind implies recover=true
    expect(subs[0].fresh).toBe(false);

    expect(subs[1].sinceTime).toBe(1700000000000n);
    expect(subs[1].rewind).toBe(0);
    expect(subs[1].recover).toBe(true); // sinceTime implies recover=true

    expect(subs[2].rewind).toBe(0);
    expect(subs[2].sinceTime).toBe(0n);
    expect(subs[2].recover).toBe(false);
  });
});
