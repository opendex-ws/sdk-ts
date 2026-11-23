import { FakeTransport, RealtimeSession } from "../index.ts";

const session = new RealtimeSession({
  transport: new FakeTransport()
});

const scanner = session.subscribe({
  topic: "scanner:tokens",
  params: { view: "new", timeFrame: "1H" }
});

scanner.onEvent((event) => {
  const tokens = event.data?.tokens;
  if (tokens && tokens.length > 0) {
    const chain: string = tokens[0].chain;
    void chain;
  }
});

const candle = session.subscribe({
  topic: "token:SOL:pair:candle:1m:price"
});

candle.onEvent((event) => {
  const candles = event.data?.candles;
  if (candles && candles.length > 0) {
    const time: number = candles[0].time;
    void time;
  }
});

// @ts-expect-error scanner view must be a string
session.subscribe({ topic: "scanner:tokens", params: { view: 123 } });

// Unknown topics remain generic.
const custom = session.subscribe({ topic: "custom:topic" });
custom.onEvent((event) => {
  const data: unknown = event.data;
  void data;
});

import { createOpenDexSdk } from "../../sdk.ts";

// Tokenless clients are valid for public endpoints and for starting auth.
const tokenless = createOpenDexSdk({
  environment: "https://api.test",
  apiKey: "key"
});
void tokenless;

let dynamicToken: string | null = null;
const dynamic = createOpenDexSdk({
  environment: "https://api.test",
  apiKey: "key",
  token: () => dynamicToken ?? ""
});
void dynamic;
