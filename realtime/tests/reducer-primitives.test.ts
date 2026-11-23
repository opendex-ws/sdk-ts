import assert from "node:assert/strict";
import test from "node:test";

import { applyRuleEvent, emptyState, type LiveRule } from "../index.ts";

const COLLECTION: LiveRule = {
  id: "test_collection",
  version: 1,
  topics: ["test:collection"],
  identity: [],
  auth: "none",
  delivery: { default: "ordered", batchWindowMs: 0 },
  state: { kind: "collection", key: "id", rows: "$.data.rows" },
  events: [
    { event: "REPLACE", op: "replace", rows: "$.data.rows" },
    { event: "UPSERT", op: "upsert", rows: "$.data.rows" },
    { event: "INSERT", op: "insert", rows: "$.data.rows" },
    { event: "REMOVE", op: "remove", rows: "$.data.rows" },
    { event: "PATCH", op: "patch", rows: "$.data.rows" }
  ],
  resync: { strategy: "none" }
};

const COUNTER: LiveRule = {
  id: "test_counter",
  version: 1,
  topics: ["test:counter"],
  identity: [],
  auth: "none",
  delivery: { default: "ordered", batchWindowMs: 0 },
  state: { kind: "counter" },
  events: [
    { event: "SET", op: "replace", value: "$.data" },
    { event: "INC", op: "increment", value: "$.data" }
  ],
  resync: { strategy: "none" }
};

test("collection insert, remove, and patch primitives", () => {
  let state = emptyState("collection");
  state = applyRuleEvent(state, COLLECTION, { event: "REPLACE", data: { rows: [{ id: "a", v: 1 }] } }).state;
  state = applyRuleEvent(state, COLLECTION, { event: "UPSERT", data: { rows: [{ id: "a", v: 2 }] } }).state;
  assert.equal((state as Array<{ v: number }>)[0].v, 2);
  state = applyRuleEvent(state, COLLECTION, { event: "INSERT", data: { rows: [{ id: "b" }, { id: "a" }] } }).state;
  assert.deepEqual((state as Array<{ id: string }>).map((row) => row.id), ["b", "a"]);
  state = applyRuleEvent(state, COLLECTION, { event: "PATCH", data: { rows: [{ id: "b", v: 9 }] } }).state;
  assert.equal((state as Array<{ v: number }>)[0].v, 9);
  state = applyRuleEvent(state, COLLECTION, { event: "REMOVE", data: { rows: [{ id: "b" }] } }).state;
  assert.deepEqual((state as Array<{ id: string }>).map((row) => row.id), ["a"]);
});

test("counter increment primitive", () => {
  let state = emptyState("counter");
  state = applyRuleEvent(state, COUNTER, { event: "SET", data: { trades: 1, label: "x" } }).state;
  assert.deepEqual(state, { trades: 1, label: "x" });
  state = applyRuleEvent(state, COUNTER, { event: "INC", data: { trades: 2, label: "y" } }).state;
  assert.deepEqual(state, { trades: 3, label: "y" });
});
