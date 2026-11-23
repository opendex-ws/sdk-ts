import assert from "node:assert/strict";
import test from "node:test";

import {
  canonicalJson,
  getPath,
  renderKey,
  topicMatches,
  ManualClock
} from "../index.ts";

test("canonicalJson sorts keys by code point", () => {
  assert.equal(canonicalJson({ b: 1, a: 2 }), '{"a":2,"b":1}');
  assert.equal(canonicalJson({ a: [true, null, "x"] }), '{"a":[true,null,"x"]}');
});

test("getPath handles root, dotted, and indexed paths", () => {
  const frame = { data: { tokens: [{ id: "a" }, { id: "b" }] } };
  assert.deepEqual(getPath(frame, "$.data.tokens"), [{ id: "a" }, { id: "b" }]);
  assert.equal(getPath(frame, "$.data.tokens[1].id"), "b");
  assert.equal(getPath(frame, "data.tokens[0].id"), "a");
});

test("renderKey supports canonical templates and literal braces", () => {
  assert.equal(renderKey("{chain}:{pairAddress}", { chain: "SOL", pairAddress: "A" }), "SOL:A");
  assert.equal(renderKey("{{literal}}", { id: "x" }), "{literal}");
  assert.equal(renderKey("id", { id: "x" }), "x");
});

test("topicMatches handles exact, wildcard, and template segments", () => {
  assert.equal(topicMatches("token:*:*:swaps", "token:SOL:A:swaps"), true);
  assert.equal(topicMatches("watchlist:{family}:{id}", "watchlist:callers:123"), true);
  assert.equal(topicMatches("watchlist:{family}", "watchlist:callers:123"), false);
});

test("ManualClock runs timers in order", () => {
  const clock = new ManualClock();
  const seen: string[] = [];
  clock.setTimeout(() => seen.push("late"), 20);
  clock.setTimeout(() => seen.push("early"), 10);
  clock.advance(15);
  assert.deepEqual(seen, ["early"]);
  clock.advance(10);
  assert.deepEqual(seen, ["early", "late"]);
});
