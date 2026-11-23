/**
 * Basic offline example.
 *
 * Run:
 *   node --experimental-strip-types sdks/typescript/realtime/examples/01-basic.ts
 */

import {
  FakeTransport,
  ManualClock,
  RealtimeSession,
  subscribePegPrices
} from "../index.ts";

const transport = new FakeTransport();
const session = new RealtimeSession({
  transport,
  clock: new ManualClock()
});

const peg = subscribePegPrices(session);
const subscribeFrame = transport.sentFrames[0];

transport.receive({
  type: "subscribed",
  topic: "peg-prices",
  subId: "peg-1",
  requestId: subscribeFrame?.requestId
});
await peg.ready;

peg.onEvent((event) => {
  console.log("event", event.event);
  console.log("SOL", event.data?.prices.SOL?.priceUsdStr);
  console.log("RH", event.data?.prices.RH?.priceUsdStr);
});

transport.receive({
  type: "PEG_PRICES",
  topic: "peg-prices",
  event: "PEG_PRICES",
  data: {
    prices: {
      SOL: { priceUsd: 123.45, priceUsdStr: "123.45" },
      RH: { priceUsd: 1.01, priceUsdStr: "1.01" }
    }
  }
});

console.log("managed state", peg.canonicalSnapshot());
console.log("diagnostics", session.diagnostics());

await session.close();
