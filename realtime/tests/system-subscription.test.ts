import assert from "node:assert/strict";
import test from "node:test";

import { FakeTransport, ManualClock, RealtimeSession } from "../index.ts";

test("auth-owned system subscriptions receive events", async () => {
  const transport = new FakeTransport();
  const session = new RealtimeSession({
    transport,
    rules: [],
    topics: { "user:u1": { auth: "required", authOwned: true } },
    clock: new ManualClock(),
    requestIdFactory: (kind) => `${kind}-1`
  });
  const auth = session.auth("token");
  const authFrame = transport.sentFrames[0];
  assert.equal(authFrame.type, "auth");
  transport.receive({ type: "auth_success", userId: "u1" });
  await auth;

  transport.receive({ type: "subscribed", topic: "user:u1", subId: "s-user" });
  const system = session.systemSubscriptions.find((sub) => sub.subId === "s-user");
  assert.ok(system);
  const events: unknown[] = [];
  system.onEvent((event) => events.push(event));

  transport.receive({
    type: "USER_TRADE_UPDATE",
    topic: "user:u1",
    event: "USER_TRADE_UPDATE",
    data: { id: "trade-1" }
  });
  assert.equal(events.length, 1);
  assert.deepEqual((events[0] as { data: unknown }).data, { id: "trade-1" });
});
