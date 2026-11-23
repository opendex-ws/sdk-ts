import assert from "node:assert/strict";
import test from "node:test";

import { FakeTransport, ManualClock, RealtimeSession } from "../index.ts";

test("updateSource sends the command and applies source_updated", async () => {
  const transport = new FakeTransport();
  const clock = new ManualClock();
  const session = new RealtimeSession({
    transport,
    rules: [],
    topics: { "page:bots": { auth: "none" } },
    clock,
    requestIdFactory: (kind) => `${kind}-1`
  });
  const handle = session.subscribe({ topic: "page:bots" });
  const subscribe = transport.sentFrames[0];
  transport.receive({
    type: "subscribed",
    topic: "page:bots",
    subId: "s1",
    requestId: subscribe.requestId
  });
  await handle.ready;

  const promise = handle.updateSource("activeTrades", { cursor: "c1" });
  const update = transport.sentFrames[1];
  assert.equal(update.type, "update_source");
  assert.equal(update.subId, "s1");
  assert.equal(update.source, "activeTrades");
  assert.deepEqual(update.params, { cursor: "c1" });

  transport.receive({
    type: "source_updated",
    subId: "s1",
    source: "activeTrades",
    state: { cursor: "c1", items: [] },
    requestId: update.requestId
  });
  await promise;
  assert.deepEqual(handle.entry.sourceStates.activeTrades, { cursor: "c1", items: [] });
  assert.deepEqual(handle.sourceState("activeTrades"), { cursor: "c1", items: [] });
});
