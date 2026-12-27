// PRR-13 TS SDK: publish options exclude_self and idempotency_key reach the
// outbound Publish envelope on both publish() and publishWithAck(), and
// stay at their proto defaults when no option is given.

import { createTextMessage } from "../src/message";
import { MessageLoopClient } from "../src/client/client";
import { buildClientOptions } from "../src/client/options";

function connectedClient(): MessageLoopClient {
  const client = new (MessageLoopClient as any)(
    buildClientOptions([])
  ) as MessageLoopClient;
  (client as any).transport = {
    send: jest.fn(async (_msg: any) => {}),
  };
  (client as any).isConnectedFlag = true;
  return client;
}

describe("PRR-13: publish options exclude_self and idempotency_key", () => {
  it("publish() forwards both options into the wire envelope", async () => {
    const client = connectedClient();
    const send = jest.fn(async (_msg: any) => {});
    (client as any).transport = { send };

    const msg = createTextMessage("messageloop.text", "hello");
    await client.publish("ns:chat", msg, false, {
      excludeSelf: true,
      idempotencyKey: "idem-1",
    });

    expect(send).toHaveBeenCalledTimes(1);
    const pbMsg = send.mock.calls[0][0];
    expect(pbMsg.envelope.case).toBe("publish");
    expect(pbMsg.envelope.value.channel).toBe("ns:chat");
    expect(pbMsg.envelope.value.excludeSelf).toBe(true);
    expect(pbMsg.envelope.value.idempotencyKey).toBe("idem-1");
  });

  it("publishWithAck() forwards both options into the wire envelope", async () => {
    const client = connectedClient();
    const sent: any[] = [];
    (client as any).transport = {
      send: jest.fn(async (msg: any) => {
        sent.push(msg);
      }),
    };

    const msg = createTextMessage("messageloop.text", "hello");
    const pending = client.publishWithAck("ns:chat", msg, {
      excludeSelf: true,
      idempotencyKey: "idem-2",
    });

    const ack = {
      id: sent[0].id,
      offset: 7n,
    };
    (client as any).pendingPublish.get(sent[0].id).resolve(ack);

    await expect(pending).resolves.toEqual(ack);
    expect(sent).toHaveLength(1);
    expect(sent[0].envelope.case).toBe("publish");
    expect(sent[0].envelope.value.excludeSelf).toBe(true);
    expect(sent[0].envelope.value.idempotencyKey).toBe("idem-2");
  });

  it("omitted options leave the fields at their defaults", async () => {
    const client = connectedClient();
    const send = jest.fn(async (_msg: any) => {});
    (client as any).transport = { send };

    const msg = createTextMessage("messageloop.text", "hello");
    await client.publish("ns:chat", msg);
    expect(send.mock.calls[0][0].envelope.value.excludeSelf).toBe(false);
    expect(send.mock.calls[0][0].envelope.value.idempotencyKey).toBe("");

    await client.publish("ns:chat", msg, true);
    expect(send.mock.calls[1][0].envelope.value.transient).toBe(true);
    expect(send.mock.calls[1][0].envelope.value.excludeSelf).toBe(false);
    expect(send.mock.calls[1][0].envelope.value.idempotencyKey).toBe("");

    await client.publishWithAck("ns:chat", msg, { timeout: 1000 }).catch(
      // No ack is fed back here; the call rejecting on its timeout is the
      // expected outcome and still proves the wire fields above.
      () => {}
    );
    expect(send.mock.calls[2][0].envelope.value.excludeSelf).toBe(false);
    expect(send.mock.calls[2][0].envelope.value.idempotencyKey).toBe("");
  });
});
