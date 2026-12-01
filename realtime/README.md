# @opendex-ws/sdk/realtime (TypeScript)

Native TypeScript runtime for the OpenDEX realtime contract. No runtime dependencies.

## Usage

```ts
import {
  RealtimeSession,
  WebSocketTransport,
  standardRules,
  bindLiveQuery,
  type TopicMetadata
} from "@opendex-ws/sdk/realtime";

// Or use connectRealtimeSession({ url, rules, topics }) which connects immediately.

const topics: Record<string, TopicMetadata> = {
  "scanner:tokens": { auth: "optional" },
  "peg-prices": { auth: "none" },
  "user:u1": { auth: "required", authOwned: true }
};

const session = new RealtimeSession({
  // Use a factory so reconnect can create a fresh socket.
  transport: () => new WebSocketTransport("wss://api.example.com/v2/ws"),
  rules: standardRules(),
  topics,
  snapshotProvider: async (operationId, params) => {
    const response = await fetch(`/api/${operationId}?${new URLSearchParams(params as never)}`);
    return response.json();
  }
});

await session.connect();
await session.auth(token);

const scanner = session.subscribe({
  topic: "scanner:tokens",
  keyParams: {
    view: "new",
    timeFrame: "1H",
    rankBy: "volume",
    orderBy: "desc",
    tokenFilter: {}
  },
  params: { view: "new", endCursor: undefined }
});

await scanner.ready;

scanner.onBatch((batch) => {
  console.log(batch.events.length, scanner.snapshot());
});

scanner.onResync((event) => {
  console.log("resynced", event.reason, event.replayed);
});

// Cursor window changed
await scanner.updateParams({ ...scanner.params, endCursor: "next-cursor" });

await scanner.unsubscribe();
await session.close();
```

### Reducers

`standardRules()` covers the reference streams. For app-specific streams, pass your own
rules in the `rules` option or register additional rules in a `RuleRegistry`.

The reducer state is available through `subscription.snapshot()`. The canonical form is
available through `subscription.canonicalSnapshot()` and is used by conformance.

### Query adapters

`bindLiveQuery` binds a subscription to any query cache with `getQueryData` /
`setQueryData`. It works with TanStack Query without importing it:

```ts
import { bindLiveQuery } from "@opendex-ws/sdk/realtime";

const stop = bindLiveQuery({
  subscription: scanner,
  queryKey: ["scanner", "tokens"],
  cache: queryClient,
  apply: (current, batch) => {
    // App-owned merge, or use batch.state from the standard rule.
    return batch.state as ScannerData;
  },
  refresh: () => queryClient.refetchQueries({ queryKey: ["scanner", "tokens"], exact: true })
});
```

`toReadable` converts a subscription to a Svelte-compatible readable store shape without
importing Svelte. `createEventFeed` builds a deduped, capped event feed.

### Typed topics

`types.generated.ts` maps known topic literals to params and event payloads:

```ts
const scanner = session.subscribe({
  topic: "scanner:tokens",
  params: { view: "new", timeFrame: "1H" }
});

scanner.onEvent((event) => {
  // event.data is ScannerTokensData | ScannerUpdateData
  const tokens = event.data?.tokens;
});
```

`token:*:*:candle:*`, `token:*:*:swaps`, `token:*:*:holders`, and watchlist topics are
also mapped. Every generated topic/event is included; unknown topics stay generic.

### Generated subscription helpers

Every topic in the IR gets a generated helper. Helpers build the topic, keep topic
identifiers out of `params`, and return the typed `Subscription`:

```ts
import {
  subscribePageTerminal,
  subscribeScannerTokens,
  subscribeTokenCandle,
  subscribeTokenSwaps
} from "@opendex-ws/sdk/realtime";

const scanner = subscribeScannerTokens(session, { view: "new", timeFrame: "1H" });
const candles = subscribeTokenCandle(
  session,
  { chain: "SOL", address: tokenAddress, timeframe: "1m", mode: "price" },
  {}
);
const swaps = subscribeTokenSwaps(
  session,
  { chain: "SOL", address: tokenAddress },
  { side: "BUY", minUsd: "100" }
);
const terminal = subscribePageTerminal(
  session,
  { chain: "SOL", address: tokenAddress },
  { sources: { calls: true, swaps: true } }
);
```

The same generated pattern applies to holders, watchlists, user topics, trader topics,
bot topics, and every other IR topic.

### Snapshot bootstrap

Topics whose rule declares a snapshot operation also get a typed bootstrap helper:

```ts
import { RealtimeSession, bootstrapTokenSwaps } from "@opendex-ws/sdk/realtime";

const session = new RealtimeSession({
  transport,
  rules,
  // One fetch for every snapshot-backed topic.
  snapshotProvider: (_operationId, params) =>
    rest.tokenSwaps({
      chain,
      address,
      cursor: params.endCursor,
      side: params.side,
      minUsd: params.minUsd
    })
});

const swaps = bootstrapTokenSwaps(
  session,
  { chain: "SOL", address: tokenAddress },
  { side: "BUY", minUsd: "100" }
);

await swaps.ready; // snapshot applied and buffered live frames replayed
console.log(swaps.snapshot());
```

`fetch` is optional per call and defaults to the session's `snapshotProvider`. Pass
`{ fetch }` to `bootstrapTokenSwaps` only when a topic needs a different client.
The fetch starts after the subscribe acknowledgement. Live frames received during the
fetch are buffered and replayed on top of the snapshot, so there is no fetch/subscribe
gap. The callback receives the rule's `operationId`, its derived params, and the reason
(`initial`, `reconnect`, or `auth`). Fetch failure rejects `ready` with
`SNAPSHOT_FAILED`. Reconnects and auth changes re-run the bootstrap for that
subscription. Generated helpers exist for scanner, candles, swaps, holders, and
watchlist topics.

### Token provider

```ts
const session = new RealtimeSession({
  transport: () => new WebSocketTransport(url),
  tokenProvider: {
    getToken: ({ reason }) => tokenStore.get(reason) // "connect" | "reconnect" | "manual"
  }
});
```

The provider is called on `connect()` and on reconnect. It is not an auth framework: no
cross-tab, retry, or refresh orchestration.

### Resource limits

```ts
new RealtimeSession({
  transport,
  config: {
    maxFrameBytes: 8 * 1024 * 1024,
    maxJsonDepth: 64
  }
});
```

Oversized/deep frames are rejected with protocol events, not crashes.

### Diagnostics

```ts
session.diagnostics();
session.onDiagnostics((diagnostics) => console.log(diagnostics));
session.onProtocolEvent((event) => console.log(event));
```

### Testing

```sh
cd sdks/typescript/realtime
node --test tests/*.test.ts
```

The conformance test loads every fixture from `ir/conformance/` and drives the runtime
with a fake transport and a manual clock.
