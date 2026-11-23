import assert from "node:assert/strict";
import test from "node:test";

import {
  FakeTransport,
  RealtimeSession,
  subscribePageTerminal,
  subscribePegPrices,
  subscribeScannerTokens,
  subscribeTokenCandle,
  subscribeTokenHolders,
  subscribeTokenSwaps,
  subscribeWatchlistWallets
} from "../index.ts";

function sessionWithTransport(): { session: RealtimeSession; transport: FakeTransport } {
  const transport = new FakeTransport();
  return {
    transport,
    session: new RealtimeSession({ transport, rules: [] })
  };
}

test("generated helpers cover standard and non-standard topics", async () => {
  const { session, transport } = sessionWithTransport();
  const address = "So11111111111111111111111111111111111111112";

  subscribePegPrices(session);
  assert.equal(transport.sentFrames.at(-1)?.topic, "peg-prices");

  subscribeScannerTokens(session, { view: "new", timeFrame: "1H" });
  assert.equal(transport.sentFrames.at(-1)?.topic, "scanner:tokens");

  const candles = subscribeTokenCandle(
    session,
    { chain: "SOL", address, timeframe: "1m", mode: "price" },
    {}
  );
  let frame = transport.sentFrames.at(-1);
  assert.equal(frame?.topic, `token:SOL:${address}:candle:1m:price`);
  assert.deepEqual(frame?.params, {});
  assert.deepEqual(candles.keyParams, {
    chain: "SOL",
    address,
    timeframe: "1m",
    mode: "price"
  });

  const swaps = subscribeTokenSwaps(
    session,
    { chain: "SOL", address },
    { side: "BUY", minUsd: "100" }
  );
  frame = transport.sentFrames.at(-1);
  assert.equal(frame?.topic, `token:SOL:${address}:swaps`);
  assert.deepEqual(frame?.params, { side: "BUY", minUsd: "100" });
  assert.deepEqual(swaps.keyParams, {
    chain: "SOL",
    address,
    side: "BUY",
    minUsd: "100"
  });

  const holders = subscribeTokenHolders(
    session,
    { chain: "SOL", address },
    { endCursor: "c1" }
  );
  frame = transport.sentFrames.at(-1);
  assert.equal(frame?.topic, `token:SOL:${address}:holders`);
  assert.deepEqual(frame?.params, { endCursor: "c1" });
  assert.equal(holders.keyParams.endCursor, undefined);

  subscribeWatchlistWallets(session, { endCursor: "c2" });
  frame = transport.sentFrames.at(-1);
  assert.equal(frame?.topic, "watchlist:wallets");
  assert.deepEqual(frame?.params, { endCursor: "c2" });

  subscribePageTerminal(
    session,
    { chain: "SOL", address },
    { sources: { calls: true } }
  );
  frame = transport.sentFrames.at(-1);
  assert.equal(frame?.topic, `page:terminal:SOL:${address}`);
  assert.deepEqual(frame?.params, { sources: { calls: true } });

  await session.close();
});

test("cursor changes reuse the logical subscription and update params", async () => {
  const { session, transport } = sessionWithTransport();
  const first = subscribeScannerTokens(session, {
    view: "new",
    endCursor: "c1"
  });
  const frame = transport.sentFrames.at(-1);
  transport.receive({
    type: "subscribed",
    topic: "scanner:tokens",
    subId: "s1",
    requestId: frame?.requestId
  });
  await first.ready;

  const second = subscribeScannerTokens(session, {
    view: "new",
    endCursor: "c2"
  });
  await Promise.resolve();
  const update = transport.sentFrames.at(-1);
  assert.equal(second.subId, first.subId);
  assert.equal(update?.type, "update_params");
  assert.deepEqual(update?.params, { view: "new", endCursor: "c2" });
  await session.close();
});
