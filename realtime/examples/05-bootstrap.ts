/**
 * Fetch a REST snapshot, subscribe, and reduce live events on top of it.
 *
 * Run:
 *   node --experimental-strip-types sdks/typescript/realtime/examples/05-bootstrap.ts
 */

import {
  FakeTransport,
  RealtimeSession,
  bootstrapTokenSwaps,
  standardRules
} from "../index.ts";

const address = "So11111111111111111111111111111111111111112";
const transport = new FakeTransport();
const session = new RealtimeSession({
  transport,
  rules: standardRules(),
  // One REST fetch for every snapshot-backed topic. Per-call `fetch` can
  // override this when a topic needs a different client.
  snapshotProvider: async (operationId, snapshotParams, context) => {
    console.log("fetching", operationId, snapshotParams, context.reason);
    // Replace this with the generated REST client. The token_swaps rule maps
    // the `{swaps}` response through its snapshotSelect.
    return {
      swaps: [{ id: "snapshot-1" }, { id: "snapshot-2" }],
      nextCursor: "cursor-1"
    };
  }
});

const swaps = bootstrapTokenSwaps(
  session,
  { chain: "SOL", address },
  { side: "BUY", minUsd: "100" }
);

// The handle is pending while the REST fetch runs. Acknowledge the subscribe
// and deliver one live event; the bootstrap buffers it and replays it after
// the snapshot is applied.
const subscribeFrame = transport.sentFrames.at(-1);
transport.receive({
  type: "subscribed",
  topic: subscribeFrame?.topic,
  subId: "swaps-1",
  requestId: subscribeFrame?.requestId
});
transport.receive({
  type: "TOKEN_SWAPS",
  topic: `token:SOL:${address}:swaps`,
  event: "TOKEN_SWAPS",
  data: [{ id: "live-1" }]
});
session.flushAll();

await swaps.ready;
console.log("seeded + live", swaps.snapshot());
console.log("canonical", swaps.canonicalSnapshot());
await session.close();
