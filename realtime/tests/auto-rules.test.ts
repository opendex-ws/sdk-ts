import assert from "node:assert/strict";
import test from "node:test";

import { FakeTransport, RealtimeSession, standardRules } from "../index.ts";

function session(): { session: RealtimeSession; transport: FakeTransport } {
  const transport = new FakeTransport();
  return {
    transport,
    session: new RealtimeSession({ transport, rules: standardRules() })
  };
}

function acknowledge(transport: FakeTransport, subId = "s-1"): void {
  const frame = transport.sentFrames.at(-1)!;
  transport.receive({
    type: "subscribed",
    topic: frame.topic,
    subId,
    requestId: frame.requestId
  });
}

test("generated single rules keep the latest snapshot", () => {
  const { session: s, transport } = session();
  const handle = s.subscribe({ topic: "scanner:stats" });
  acknowledge(transport);
  transport.receive({
    type: "SCANNER_OVERVIEW",
    topic: "scanner:stats",
    event: "SCANNER_OVERVIEW",
    data: { total: { volumeUsd: 10 } }
  });
  s.flushAll();
  assert.deepEqual(handle.snapshot(), { total: { volumeUsd: 10 } });
});

test("generated page rules replace snapshots and upsert updates", () => {
  const { session: s, transport } = session();
  const auth = s.auth("test-token");
  transport.receive({ type: "auth_success", userId: "u1" });
  void auth;
  const handle = s.subscribe({
    topic: "trades:active",
    keyParams: { scope: "active" }
  });
  acknowledge(transport);
  transport.receive({
    type: "USER_TRADES",
    topic: "trades:active",
    event: "USER_TRADES",
    data: {
      trades: [{ id: "t1", status: "PENDING" }],
      cursor: "c1",
      nextCursor: "c2"
    }
  });
  transport.receive({
    type: "USER_TRADES_UPDATE",
    topic: "trades:active",
    event: "USER_TRADES_UPDATE",
    data: { trades: [{ id: "t2", status: "ACTIVE" }] }
  });
  s.flushAll();
  assert.deepEqual(handle.snapshot(), {
    rows: [
      { id: "t2", status: "ACTIVE" },
      { id: "t1", status: "PENDING" }
    ],
    cursor: "c1",
    nextCursor: "c2",
    prevCursor: null
  });
});

test("generated log rules prepend and dedupe wallet swaps", () => {
  const { session: s, transport } = session();
  const handle = s.subscribe({ topic: "wallets:feed" });
  acknowledge(transport);
  transport.receive({
    type: "LABELED_WALLET_SWAP",
    topic: "wallets:feed",
    event: "LABELED_WALLET_SWAP",
    data: [
      { id: "w1", walletAddress: "a" },
      { id: "w2", walletAddress: "b" }
    ]
  });
  transport.receive({
    type: "LABELED_WALLET_SWAP",
    topic: "wallets:feed",
    event: "LABELED_WALLET_SWAP",
    data: [{ id: "w1", walletAddress: "a", updated: true }]
  });
  s.flushAll();
  assert.deepEqual(handle.snapshot(), [
    { id: "w1", walletAddress: "a", updated: true },
    { id: "w2", walletAddress: "b" }
  ]);
});

test("page metadata patches do not disturb rows", () => {
  const { session: s, transport } = session();
  const handle = s.subscribe({
    topic: "token:SOL:pair:holders",
    keyParams: { chain: "SOL", address: "pair" }
  });
  acknowledge(transport);
  transport.receive({
    type: "TOKEN_HOLDERS",
    topic: "token:SOL:pair:holders",
    event: "TOKEN_HOLDERS",
    data: {
      holders: [{ address: "h1", balanceToken: 1 }],
      cursor: "c1",
      nextCursor: "c2"
    }
  });
  transport.receive({
    type: "TOKEN_HOLDERS_CHANGE",
    topic: "token:SOL:pair:holders",
    event: "TOKEN_HOLDERS_CHANGE",
    data: {
      holders: { holderCount: 10 },
      distribution: { top10Pct: 50 }
    }
  });
  s.flushAll();
  assert.deepEqual(handle.snapshot(), {
    rows: [{ address: "h1", balanceToken: 1 }],
    cursor: "c1",
    nextCursor: "c2",
    prevCursor: null,
    holderCount: 10,
    top10Pct: 50
  });
});
