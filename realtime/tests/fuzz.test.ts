import assert from "node:assert/strict";
import test from "node:test";

import { FakeTransport, RealtimeSession, standardRules } from "../index.ts";

function seeded(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (1664525 * state + 1013904223) >>> 0;
    return state / 0xffffffff;
  };
}

test("arbitrary frames do not throw out of receive", () => {
  const random = seeded(7);
  const transport = new FakeTransport();
  const session = new RealtimeSession({ transport, rules: standardRules() });

  for (let index = 0; index < 2000; index++) {
    const kind = Math.floor(random() * 5);
    const frame =
      kind === 0
        ? { type: "ping", nested: { value: random(), list: [index, null] } }
        : kind === 1
          ? { type: "SCANNER_UPDATE", topic: "scanner:tokens", event: "SCANNER_UPDATE", data: { tokens: [] } }
          : kind === 2
            ? { type: "unknown", topic: "scanner:tokens", data: "x" }
            : kind === 3
              ? { type: 42, topic: null }
              : { topic: "scanner:tokens", event: "TOKEN_SWAPS", data: [index] };
    assert.doesNotThrow(() => {
      transport.receive(frame);
      session.flushAll();
    });
  }
  assert.ok(session.protocolEvents.length >= 0);
  void session.close();
});
