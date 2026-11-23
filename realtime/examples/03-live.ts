/**
 * Live example.
 *
 * Run:
 *   cd sdks/typescript/realtime
 *   OPENDEX_WS_URL=wss://... OPENDEX_WS_TOKEN=... \
 *     node --experimental-strip-types examples/03-live.ts
 */

import {
  createRealtimeSession,
  subscribeScannerTokens,
  subscribeTokenCandle,
  subscribeTokenSwaps,
  type TokenProvider
} from "../index.ts";

const processLike = (
  globalThis as {
    process?: {
      env?: Record<string, string | undefined>;
      exit?: (code: number) => void;
    };
  }
).process;
const env = processLike?.env ?? {};
const url = env.OPENDEX_WS_URL;

if (!url) {
  console.log("Set OPENDEX_WS_URL to run the live example.");
  processLike?.exit?.(0);
} else {
  const tokenProvider: TokenProvider = {
    getToken: ({ reason }) => {
      console.log("token requested for", reason);
      return env.OPENDEX_WS_TOKEN ?? null;
    }
  };

  const session = createRealtimeSession({
    url,
    tokenProvider,
    config: {
      reconnectDelayMs: 500,
      maxQueuedEvents: 2_000,
      maxFrameBytes: 8 * 1024 * 1024,
      maxJsonDepth: 64
    }
  });

  session.onProtocolEvent((event) => {
    if (event.type === "disconnect") {
      console.log("disconnect", event);
    }
  });

  await session.connect();
  console.log("connected", session.protocolFingerprint);

  const address = "So11111111111111111111111111111111111111112";

  const scanner = subscribeScannerTokens(session, { view: "new", timeFrame: "1H" });
  await scanner.ready;
  scanner.onEvent((event) => {
    const data = event.data;
    if (!data) return;
    console.log("scanner", event.event, data.tokens.length, "rows");
  });

  const candles = subscribeTokenCandle(
    session,
    { chain: "SOL", address, timeframe: "1m", mode: "price" },
    {}
  );
  await candles.ready;
  candles.onEvent((event) => {
    console.log("candles", event.data?.candles.length, "rows");
  });

  const swaps = subscribeTokenSwaps(
    session,
    { chain: "SOL", address },
    { side: "BUY", minUsd: "100" }
  );
  await swaps.ready;
  swaps.onEvent((event) => {
    console.log("swaps", event.data?.length, "rows");
  });

  await new Promise((resolve) => setTimeout(resolve, 10_000));
  await session.close();
}
