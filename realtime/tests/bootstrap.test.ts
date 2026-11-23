import assert from "node:assert/strict";
import test from "node:test";

import {
  FakeTransport,
  ManualClock,
  RealtimeSession,
  bootstrapTokenSwaps,
  standardRules
} from "../index.ts";

const ADDRESS = "So11111111111111111111111111111111111111112";

function setup(): { session: RealtimeSession; transport: FakeTransport } {
  const transport = new FakeTransport();
  const session = new RealtimeSession({ transport, rules: standardRules() });
  return { session, transport };
}

function acknowledge(
  transport: FakeTransport,
  subId = "s-1",
  requestId?: unknown
): void {
  const subscribe = transport.sentFrames.at(-1)!;
  transport.receive({
    type: "subscribed",
    topic: subscribe.topic,
    subId,
    requestId: requestId ?? subscribe.requestId
  });
}

test("subscribeWithSnapshot seeds state and replays buffered frames", async () => {
  const { session, transport } = setup();
  const calls: Array<{ operationId?: string; reason?: string }> = [];

  const handle = session.subscribeWithSnapshot(
    {
      topic: `token:SOL:${ADDRESS}:swaps`,
      keyParams: { chain: "SOL", address: ADDRESS },
      params: {}
    },
    {
      fetch: async (operationId, _params, context) => {
        calls.push({ operationId, reason: context.reason });
        return { swaps: [{ id: "snap-1" }], nextCursor: "n1" };
      }
    }
  );

  acknowledge(transport);
  transport.receive({
    type: "TOKEN_SWAPS",
    topic: `token:SOL:${ADDRESS}:swaps`,
    event: "TOKEN_SWAPS",
    data: [{ id: "live-1" }]
  });
  session.flushAll();

  await handle.ready;
  assert.equal(handle.status, "ready");
  assert.deepEqual(calls, [{ operationId: "token_swaps", reason: "initial" }]);
  assert.deepEqual(handle.snapshot(), [{ id: "live-1" }, { id: "snap-1" }]);
  assert.ok(
    session.protocolEvents.some(
      (event) => event.type === "bootstrap" && event.reason === "initial"
    )
  );
});

test("subscribeWithSnapshot rejects when the fetch fails", async () => {
  const { session, transport } = setup();
  const handle = session.subscribeWithSnapshot(
    {
      topic: `token:SOL:${ADDRESS}:swaps`,
      keyParams: { chain: "SOL", address: ADDRESS },
      params: {}
    },
    {
      fetch: async () => {
        throw new Error("rest unavailable");
      },
      retries: 0
    }
  );

  acknowledge(transport);
  await assert.rejects(handle.ready, /initial snapshot fetch failed/);
  assert.equal(handle.status, "error");
  assert.ok(
    session.protocolEvents.some((event) => event.type === "bootstrap-failed")
  );
});

test("subscribeWithSnapshot uses upsertAt rules as seed operations", async () => {
  const { session, transport } = setup();
  const handle = session.subscribeWithSnapshot(
    {
      topic: `token:SOL:${ADDRESS}:candle:1m:price`,
      keyParams: { chain: "SOL", address: ADDRESS, timeframe: "1m", mode: "price" },
      params: {}
    },
    {
      fetch: async () => ({ candles: [{ time: 1, close: 2 }] })
    }
  );

  acknowledge(transport);
  transport.receive({
    type: "TOKEN_CANDLE",
    topic: `token:SOL:${ADDRESS}:candle:1m:price`,
    event: "TOKEN_CANDLE",
    data: { candles: [{ time: 2, close: 3 }] }
  });
  session.flushAll();

  await handle.ready;
  assert.deepEqual(handle.snapshot(), [
    { time: 1, close: 2 },
    { time: 2, close: 3 }
  ]);
});

test("generated bootstrap helper defaults to the session snapshot provider", async () => {
  const transport = new FakeTransport();
  const session = new RealtimeSession({
    transport,
    rules: standardRules(),
    snapshotProvider: async () => ({ swaps: [{ id: "snap-1" }] })
  });
  const handle = bootstrapTokenSwaps(
    session,
    { chain: "SOL", address: ADDRESS },
    { side: "BUY" }
  );

  acknowledge(transport);
  await handle.ready;
  assert.deepEqual(handle.snapshot(), [{ id: "snap-1" }]);
  assert.equal(handle.keyParams.side, "BUY");
});

test("reconnect re-seeds a bootstrapped subscription", async () => {
  const transport = new FakeTransport();
  const clock = new ManualClock();
  const session = new RealtimeSession({
    transport,
    clock,
    rules: standardRules(),
    config: { reconnectDelayMs: 0 }
  });
  const calls: string[] = [];
  const handle = session.subscribeWithSnapshot(
    {
      topic: `token:SOL:${ADDRESS}:swaps`,
      keyParams: { chain: "SOL", address: ADDRESS },
      params: {}
    },
    {
      fetch: async (_operationId, _params, context) => {
        calls.push(context.reason);
        return { swaps: [{ id: `snap-${calls.length}` }] };
      }
    }
  );

  acknowledge(transport);
  await handle.ready;
  assert.deepEqual(calls, ["initial"]);

  session.transportClose(1006, "network");
  clock.advance(1);
  await Promise.resolve();

  const reconnectSubscribe = transport.sentFrames.at(-1)!;
  transport.receive({
    type: "subscribed",
    topic: reconnectSubscribe.topic,
    subId: "s-2",
    requestId: reconnectSubscribe.requestId
  });
  await Promise.resolve();

  assert.deepEqual(calls, ["initial", "reconnect"]);
  assert.deepEqual(handle.snapshot(), [{ id: "snap-2" }]);
});

test("subscribeWithSnapshot validates configuration eagerly", () => {
  const { session } = setup();
  assert.throws(
    () =>
      session.subscribeWithSnapshot({
        topic: `token:SOL:${ADDRESS}:swaps`,
        keyParams: { chain: "SOL", address: ADDRESS },
        params: {}
      }),
    /snapshot fetch is not configured/
  );
  assert.throws(
    () =>
      session.subscribeWithSnapshot(
        {
          topic: `token:SOL:${ADDRESS}:swaps`,
          keyParams: { chain: "SOL", address: ADDRESS },
          params: {}
        },
        { operationId: "token_swaps" }
      ),
    /snapshot fetch is not configured/
  );
});
