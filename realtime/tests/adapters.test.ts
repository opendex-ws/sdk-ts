import assert from "node:assert/strict";
import test from "node:test";

import {
  FakeTransport,
  ManualClock,
  RealtimeSession,
  bindLiveQuery,
  createEventFeed,
  type LiveRule
} from "../index.ts";

const RULE: LiveRule = {
  id: "test_single",
  version: 1,
  topics: ["test:events"],
  identity: [],
  auth: "none",
  delivery: { default: "ordered", batchWindowMs: 0 },
  state: { kind: "single" },
  events: [{ event: "REPLACE", op: "replace", value: "$.data" }],
  resync: { strategy: "none" }
};

function createSession() {
  const transport = new FakeTransport();
  const clock = new ManualClock();
  const session = new RealtimeSession({
    transport,
    rules: [RULE],
    topics: { "test:events": { auth: "none" } },
    clock,
    requestIdFactory: (kind) => `${kind}-1`
  });
  return { transport, clock, session };
}

async function subscribe(session: RealtimeSession, transport: FakeTransport) {
  const handle = session.subscribe({ topic: "test:events" });
  const sent = transport.sentFrames[0];
  transport.receive({
    type: "subscribed",
    topic: "test:events",
    subId: "s1",
    requestId: sent.requestId
  });
  await handle.ready;
  return handle;
}

test("bindLiveQuery writes the rule state into a query cache", async () => {
  const { transport, session } = createSession();
  const handle = await subscribe(session, transport);
  const cache = {
    data: undefined as unknown,
    getQueryData() {
      return this.data;
    },
    setQueryData(_key: readonly unknown[], updater: (previous: unknown) => unknown) {
      this.data = updater(this.data);
      return this.data;
    }
  };
  const off = bindLiveQuery({
    subscription: handle,
    queryKey: ["test"],
    cache,
    apply: (_current, batch) => batch.state
  });

  transport.receive({ type: "REPLACE", topic: "test:events", event: "REPLACE", data: { value: 7 } });
  assert.deepEqual(cache.data, { value: 7 });
  assert.deepEqual(handle.snapshot(), { value: 7 });
  off();
});

test("createEventFeed maps, dedupes, and caps events", async () => {
  const { transport, session } = createSession();
  const handle = await subscribe(session, transport);
  const feed = createEventFeed(
    handle,
    (event) => (event.event === "REPLACE" ? { id: String((event.data as { id: string }).id) } : undefined),
    (value) => value.id,
    2
  );
  transport.receive({ type: "REPLACE", topic: "test:events", event: "REPLACE", data: { id: "a" } });
  transport.receive({ type: "REPLACE", topic: "test:events", event: "REPLACE", data: { id: "b" } });
  transport.receive({ type: "REPLACE", topic: "test:events", event: "REPLACE", data: { id: "a" } });
  assert.deepEqual(feed.current.map((item) => item.id), ["a", "b"]);
});

test("diagnostics expose queue and subscription state", async () => {
  const { transport, clock, session } = createSession();
  const handle = await subscribe(session, transport);
  const diagnostics = session.diagnostics();
  assert.equal(diagnostics.state, "open");
  assert.equal(diagnostics.desiredSubscriptions, 1);
  assert.equal(diagnostics.activeSubscriptions, 1);
  assert.equal(diagnostics.authState, "anonymous");
  assert.match(diagnostics.protocolFingerprint, /^[0-9a-f]{16}$/);
  assert.equal(diagnostics.protocolVersion, "0.1.0");
  transport.receive({ type: "REPLACE", topic: "test:events", event: "REPLACE", data: { value: 1 } });
  assert.equal(handle.snapshot() !== undefined, true);
  clock.advance(10);
  session.close();
});

test("batches() yields the runtime batch", async () => {
  const { transport, session } = createSession();
  const handle = await subscribe(session, transport);
  const iterator = handle.batches();
  transport.receive({ type: "REPLACE", topic: "test:events", event: "REPLACE", data: { value: 3 } });
  const result = await iterator.next();
  assert.equal(result.done, false);
  assert.equal(result.value?.events.length, 1);
  assert.deepEqual(result.value?.state, { value: 3 });
});
