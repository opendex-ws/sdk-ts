import assert from "node:assert/strict";
import test from "node:test";

import { FakeTransport, ManualClock, RealtimeSession } from "../index.ts";

test("token provider supplies connect and reconnect auth", async () => {
  const transport = new FakeTransport();
  const clock = new ManualClock();
  let requestCalls = 0;
  let providerCalls = 0;
  const session = new RealtimeSession({
    transport,
    rules: [],
    topics: { "watchlist:wallets": { auth: "required" } },
    clock,
    config: { reconnectDelayMs: 0 },
    requestIdFactory: (kind) => `${kind}-${++requestCalls}`,
    tokenProvider: {
      getToken: () => {
        providerCalls += 1;
        return `token-${providerCalls}`;
      }
    }
  });
  const connected = session.connect();
  await Promise.resolve();
  const authFrame = transport.sentFrames[0];
  assert.equal(authFrame.type, "auth");
  transport.receive({ type: "auth_success", userId: "u1" });
  await connected;
  assert.equal(session.authState, "authenticated");

  const handle = session.subscribe({ topic: "watchlist:wallets" });
  const subscribe = transport.sentFrames[1];
  transport.receive({
    type: "subscribed",
    topic: "watchlist:wallets",
    subId: "s1",
    requestId: subscribe.requestId
  });
  await handle.ready;

  session.transportClose(1006, "network");
  clock.advance(1);
  await Promise.resolve();
  const reconnectAuth = transport.sentFrames[2];
  assert.equal(reconnectAuth.type, "auth");
  assert.equal(reconnectAuth.token, "token-2");
  transport.receive({ type: "auth_success", userId: "u1" });
});

test("oversized and deeply nested frames are rejected", () => {
  const transport = new FakeTransport();
  const session = new RealtimeSession({
    transport,
    rules: [],
    config: { maxFrameBytes: 100, maxJsonDepth: 4 }
  });
  session.receive("x".repeat(101));
  assert.equal(session.protocolEvents.at(-1)?.type, "frame-too-large");

  session.receive(JSON.stringify({ a: { b: { c: { d: { e: 1 } } } } }));
  assert.equal(session.protocolEvents.at(-1)?.type, "frame-too-deep");

  session.receive("not json");
  assert.equal(session.protocolEvents.at(-1)?.type, "malformed");
  session.receive("[1,2,3]");
  assert.equal(session.protocolEvents.at(-1)?.type, "malformed");
});
