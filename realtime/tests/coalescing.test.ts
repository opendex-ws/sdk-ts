import assert from "node:assert/strict";
import test from "node:test";

import { FakeTransport, ManualClock, RealtimeSession, type LiveRule } from "../index.ts";

const RULE: LiveRule = {
  id: "test_snapshot",
  version: 1,
  topics: ["test:snapshot"],
  identity: [],
  auth: "none",
  delivery: {
    default: "ordered",
    events: { SNAPSHOT: { kind: "snapshot", key: "state" } },
    batchWindowMs: 100
  },
  state: { kind: "single" },
  events: [{ event: "SNAPSHOT", op: "replace", value: "$.data" }],
  resync: { strategy: "none" }
};

test("pending snapshots coalesce to the newest value", async () => {
  const transport = new FakeTransport();
  const clock = new ManualClock();
  const session = new RealtimeSession({
    transport,
    rules: [RULE],
    topics: { "test:snapshot": { auth: "none" } },
    clock,
    requestIdFactory: (kind) => `${kind}-1`
  });
  const handle = session.subscribe({ topic: "test:snapshot" });
  transport.receive({
    type: "subscribed",
    topic: "test:snapshot",
    subId: "s1",
    requestId: transport.sentFrames[0].requestId
  });
  await handle.ready;
  const events: unknown[] = [];
  handle.onEvent((event) => events.push(event));

  transport.receive({ type: "SNAPSHOT", topic: "test:snapshot", event: "SNAPSHOT", data: 1 });
  transport.receive({ type: "SNAPSHOT", topic: "test:snapshot", event: "SNAPSHOT", data: 2 });
  clock.advance(100);
  assert.equal(handle.snapshot(), 2);
  assert.equal(events.length, 1);
});
