/**
 * Generated helpers for standard and non-standard topics.
 *
 * Run:
 *   node --experimental-strip-types sdks/typescript/realtime/examples/02-topics.ts
 */

import {
  FakeTransport,
  RealtimeSession,
  subscribePageTerminal,
  subscribeTokenCandle,
  subscribeTokenSwaps,
  subscribeWatchlistWallets
} from "../index.ts";

const session = new RealtimeSession({
  transport: new FakeTransport()
});

const address = "So11111111111111111111111111111111111111112";

const candles = subscribeTokenCandle(
  session,
  { chain: "SOL", address, timeframe: "1m", mode: "price" },
  {}
);

const swaps = subscribeTokenSwaps(
  session,
  { chain: "SOL", address },
  { side: "BUY", minUsd: "100" }
);

const terminal = subscribePageTerminal(
  session,
  { chain: "SOL", address },
  { sources: { calls: {}, swaps: {} } }
);

const watchlist = subscribeWatchlistWallets(session, {
  endCursor: "cursor-1"
});

console.log("candle topic", candles.topic);
console.log("candle params", candles.params);
console.log("swap topic", swaps.topic);
console.log("swap key params", swaps.keyParams);
console.log("terminal topic", terminal.topic);
console.log("watchlist topic", watchlist.topic);
console.log("watchlist key params", watchlist.keyParams);

// Every generated helper returns a typed subscription, so event.data is the
// topic's event union at the call site.
candles.onEvent((event) => {
  for (const candle of event.data?.candles ?? []) {
    console.log("candle close", candle.time, candle.close);
  }
});

await session.close();
