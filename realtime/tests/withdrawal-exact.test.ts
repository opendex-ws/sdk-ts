import assert from "node:assert/strict";
import test from "node:test";

import { createWalletWithdrawalClient } from "../../withdrawals.ts";

const ADDRESS = "So11111111111111111111111111111111111111112";

function jsonResponse(value: unknown): Response {
  return new Response(JSON.stringify(value), {
    status: 200,
    headers: { "content-type": "application/json" }
  });
}

test("exact wallet withdrawal sends amount as an unquoted decimal token", async () => {
  const requests: Array<{ url: string; init: RequestInit }> = [];
  const client = createWalletWithdrawalClient({
    environment: "https://api.test",
    apiKey: "key",
    token: "jwt",
    headers: { "X-Custom": "value" },
    fetch: async (input: RequestInfo | URL, init?: RequestInit) => {
      requests.push({ url: String(input), init: init ?? {} });
      return jsonResponse({
        transactionToSign: "tx",
        sourceAddress: ADDRESS,
        signatureModel: "server"
      });
    }
  });

  const prepared = await client.prepare({
    amount: "0.123456789012345678",
    chain: "RH",
    destinationAddress: ADDRESS,
    withdrawNative: true
  });

  assert.equal(prepared.transactionToSign, "tx");
  assert.equal(requests.length, 1);
  assert.equal(requests[0].url, "https://api.test/v2/user/wallets/withdraw");
  assert.equal(requests[0].init.method, "POST");
  const headers = requests[0].init.headers as Record<string, string>;
  assert.equal(headers.Authorization, "Bearer jwt");
  assert.equal(headers["X-API-Key"], "key");
  assert.equal(headers["X-Custom"], "value");
  assert.equal(headers["Content-Type"], "application/json");

  const body = String(requests[0].init.body);
  assert.match(body, /"amount":0\.123456789012345678(?:,|})/);
  assert.doesNotMatch(body, /__OPENDEX_EXACT_AMOUNT__/);
  assert.doesNotMatch(body, /"amount":"/);
  assert.match(body, /"withdrawNative":true/);
});

test("exact withdrawal uses the injected generated transport", async () => {
  let request:
    | { path: string; method: string; body?: unknown; requestType?: string }
    | undefined;
  const client = createWalletWithdrawalClient({
    environment: "https://api.test",
    apiKey: "key",
    transport: {
      async request<T>(value: {
        path: string;
        method: string;
        body?: unknown;
        requestType?: string;
      }): Promise<T> {
        request = value;
        return {
          transactionToSign: "tx",
          sourceAddress: ADDRESS,
          signatureModel: "server"
        } as T;
      }
    }
  });

  await client.prepare({
    amount: "0.123456789012345678",
    chain: "RH",
    destinationAddress: ADDRESS,
    withdrawNative: true
  });

  assert.equal(request?.path, "/v2/user/wallets/withdraw");
  assert.equal(request?.method, "POST");
  assert.equal(request?.requestType, "other");
  assert.match(String(request?.body), /"amount":0\.123456789012345678/);
});

test("exact token withdrawal sends tokenAddress and no native flag", async () => {
  let body = "";
  const client = createWalletWithdrawalClient({
    environment: "https://api.test",
    apiKey: "key",
    fetch: async (_input, init) => {
      body = String(init?.body ?? "");
      return jsonResponse({
        transactionToSign: "tx",
        sourceAddress: ADDRESS,
        signatureModel: "server"
      });
    }
  });

  await client.prepare({
    amount: "1.25",
    chain: "SOL",
    destinationAddress: ADDRESS,
    tokenAddress: "So11111111111111111111111111111111111111112"
  });

  assert.match(body, /"tokenAddress":"So11111111111111111111111111111111111111112"/);
  assert.doesNotMatch(body, /"withdrawNative"/);
});

test("exact wallet withdrawal rejects a float-shaped amount", async () => {
  let called = false;
  const client = createWalletWithdrawalClient({
    environment: "https://api.test",
    apiKey: "key",
    fetch: async () => {
      called = true;
      return jsonResponse({});
    }
  });

  await assert.rejects(
    client.prepare({
      amount: "1e-9",
      chain: "SOL",
      destinationAddress: ADDRESS,
      withdrawNative: true
    }),
    /Invalid withdrawal amount/
  );
  assert.equal(called, false);
});
