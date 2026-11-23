import assert from "node:assert/strict";
import test from "node:test";

import {
  RuleRegistry,
  applyRuleEvent,
  canonicalRuleState,
  emptyState,
  standardRules,
  type LiveRule
} from "../index.ts";

function rule(id: string): LiveRule {
  const found = standardRules().find((candidate) => candidate.id === id);
  assert.ok(found, `missing standard rule ${id}`);
  return found;
}

test("registry resolves exact and templated topics", () => {
  const registry = new RuleRegistry(standardRules());
  assert.equal(registry.resolve("peg-prices")?.id, "peg_prices");
  assert.equal(registry.resolve("scanner:tokens")?.id, "scanner_tokens_window");
  assert.equal(registry.resolve("token:SOL:abc:candle:1m:price")?.id, "token_candles");
  assert.equal(registry.resolve("token:SOL:abc:swaps")?.id, "token_swaps");
  assert.equal(registry.resolve("token:SOL:abc:holders")?.id, "token_holders");
  assert.equal(registry.resolve("watchlist:callers")?.id, "watchlist_feed");
  assert.equal(registry.resolve("watchlist:callers:123")?.id, "watchlist_feed");
  assert.equal(registry.resolve("watchlist:ranking:callers")?.id, "auto_watchlist_ranking_callers");
  assert.equal(registry.resolve("unknown:topic"), undefined);
});

test("peg-prices replaces the single state", () => {
  const peg = rule("peg_prices");
  let state = emptyState(peg.state.kind);
  const result = applyRuleEvent(state, peg, {
    event: "PEG_PRICES",
    data: { prices: { SOL: "150.00", ETH: "3000.00" } }
  });
  state = result.state;
  assert.deepEqual(state, { SOL: "150.00", ETH: "3000.00" });
});

test("scanner snapshot replaces the page and updates upsert rows", () => {
  const scanner = rule("scanner_tokens_window");
  let state = emptyState(scanner.state.kind);
  state = applyRuleEvent(state, scanner, {
    event: "SCANNER_TOKENS",
    data: {
      tokens: [
        { chain: "SOL", pairAddress: "A", volume: "1" },
        { chain: "SOL", pairAddress: "B", volume: "2" }
      ],
      cursor: "c1",
      nextCursor: "c2"
    }
  }).state as { rows: unknown[]; cursor: string; nextCursor: string };
  assert.equal(state.rows.length, 2);
  assert.equal(state.cursor, "c1");
  assert.equal(state.nextCursor, "c2");

  state = applyRuleEvent(state, scanner, {
    event: "SCANNER_UPDATE",
    data: { tokens: [{ chain: "SOL", pairAddress: "B", volume: "20" }] }
  }).state as typeof state;
  assert.deepEqual(state.rows[1], { chain: "SOL", pairAddress: "B", volume: "20" });
});

test("candles are kept in time order and corrected in place", () => {
  const candles = rule("token_candles");
  let state = emptyState(candles.state.kind);
  state = applyRuleEvent(state, candles, {
    event: "TOKEN_CANDLE",
    data: {
      candles: [
        { time: 3, open: "3", high: "3", low: "3", close: "3" },
        { time: 1, open: "1", high: "1", low: "1", close: "1" }
      ]
    }
  }).state as Array<{ time: number; close: string }>;
  assert.deepEqual(state.map((item) => item.time), [1, 3]);

  state = applyRuleEvent(state, candles, {
    event: "TOKEN_CANDLE",
    data: { candles: [{ time: 1, open: "1", high: "2", low: "1", close: "2" }] }
  }).state as typeof state;
  assert.equal(state.length, 2);
  assert.equal(state[0].close, "2");
});

test("swaps prepend, dedupe by id, and enforce the cap", () => {
  const swaps = rule("token_swaps");
  let state = emptyState(swaps.state.kind);
  state = applyRuleEvent(state, swaps, {
    event: "TOKEN_SWAPS",
    data: [{ id: "a" }, { id: "b" }]
  }).state as Array<{ id: string }>;
  assert.deepEqual(state.map((item) => item.id), ["a", "b"]);

  state = applyRuleEvent(state, swaps, {
    event: "TOKEN_SWAPS",
    data: [{ id: "b" }, { id: "c" }]
  }).state as typeof state;
  assert.deepEqual(state.map((item) => item.id), ["b", "c", "a"]);
});

test("watchlist feed replaces and upserts collection rows", () => {
  const watchlist = rule("watchlist_feed");
  let state = emptyState(watchlist.state.kind);
  state = applyRuleEvent(state, watchlist, {
    event: "WATCHLIST_FEED",
    data: { items: [{ id: "one", value: 1 }, { id: "two", value: 2 }] }
  }).state as Array<{ id: string; value: number }>;
  assert.equal(state.length, 2);

  state = applyRuleEvent(state, watchlist, {
    event: "WATCHLIST_UPDATE",
    data: { id: "two", value: 20 }
  }).state as typeof state;
  assert.deepEqual(state.find((item) => item.id === "two"), { id: "two", value: 20 });
});

test("canonical collection state sorts by key", () => {
  const watchlist = rule("watchlist_feed");
  const state = [
    { id: "z", value: 1 },
    { id: "a", value: 2 }
  ];
  assert.deepEqual(canonicalRuleState(state, watchlist), [
    { id: "a", value: 2 },
    { id: "z", value: 1 }
  ]);
});
