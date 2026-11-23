import assert from "node:assert/strict";
import test from "node:test";

import { createOpenDexSdk, createRestSnapshotSource } from "../index.ts";

const ADDRESS = "So11111111111111111111111111111111111111112";

function jsonResponse(value: unknown): Response {
  return new Response(JSON.stringify(value), {
    status: 200,
    headers: { "content-type": "application/json" }
  });
}

test("REST snapshot source maps topic params to the operation request", async () => {
  const requests: Array<{ url: string; init: RequestInit }> = [];
  const source = createRestSnapshotSource({
    baseUrl: "https://api.test",
    token: "jwt",
    apiKey: "key",
    fetch: async (input: RequestInfo | URL, init?: RequestInit) => {
      requests.push({ url: String(input), init: init ?? {} });
      return jsonResponse({ swaps: [] });
    }
  });

  await source(
    "token_swaps",
    { endCursor: "c1", side: "BUY", minUsd: "100" },
    {
      topic: `token:SOL:${ADDRESS}:swaps`,
      keyParams: { chain: "SOL", address: ADDRESS },
      reason: "initial"
    }
  );

  assert.equal(requests.length, 1);
  assert.equal(
    requests[0]!.url,
    `https://api.test/v2/token/SOL/${ADDRESS}/swaps?cursor=c1&side=BUY&minUsd=100`
  );
  assert.equal(requests[0]!.init.method, "GET");
  assert.equal(
    (requests[0]!.init.headers as Record<string, string>).Authorization,
    "Bearer jwt"
  );
  assert.equal((requests[0]!.init.headers as Record<string, string>)["X-API-Key"], "key");
});

test("REST snapshot source sends body operations as JSON", async () => {
  const requests: Array<{ url: string; init: RequestInit }> = [];
  const source = createRestSnapshotSource({
    baseUrl: "https://api.test",
    fetch: async (input: RequestInfo | URL, init?: RequestInit) => {
      requests.push({ url: String(input), init: init ?? {} });
      return jsonResponse({ tokens: [], stats: {} });
    }
  });

  await source(
    "scanner_tokens",
    { view: "new", timeFrame: "1H", endCursor: "c1" },
    {
      topic: "scanner:tokens",
      keyParams: {},
      reason: "initial"
    }
  );

  assert.equal(requests[0]!.url, "https://api.test/v2/scanner/tokens");
  assert.equal(requests[0]!.init.method, "POST");
  assert.deepEqual(JSON.parse(String(requests[0]!.init.body)), {
    view: "new",
    timeFrame: "1H",
    endCursor: "c1"
  });
});

test("combined SDK wires bootstrap snapshots to the REST transport", async () => {
  let snapshotCalls = 0;
  const sdk = createOpenDexSdk({
    environment: "https://api.test",
    apiKey: "key",
    token: "jwt",
    fetch: async (input) => {
      const url = String(input);
      if (url.endsWith("/v2/token/SOL/" + ADDRESS + "/swaps")) {
        snapshotCalls += 1;
        return jsonResponse({ swaps: [{ id: "snap-1" }] });
      }
      throw new Error(`unexpected REST request ${url}`);
    }
  });

  const transport = new sdk.realtime.FakeTransport();
  const session = sdk.createSession({
    transport,
    rules: sdk.realtime.standardRules()
  });
  const handle = sdk.realtime.bootstrapTokenSwaps(
    session,
    { chain: "SOL", address: ADDRESS },
    {}
  );

  const subscribe = transport.sentFrames.at(-1)!;
  transport.receive({
    type: "subscribed",
    topic: subscribe.topic,
    subId: "s-1",
    requestId: subscribe.requestId
  });
  await handle.ready;

  assert.equal(snapshotCalls, 1);
  assert.deepEqual(handle.snapshot(), [{ id: "snap-1" }]);
});
