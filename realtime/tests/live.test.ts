import assert from "node:assert/strict";
import test from "node:test";

import { RealtimeSession, WebSocketTransport, standardRules } from "../index.ts";

const url = process.env.OPENDEX_WS_URL;
const token = process.env.OPENDEX_WS_TOKEN;

test(
  "live smoke: connect, auth, subscribe, receive peg prices",
  { skip: url === undefined },
  async () => {
    const session = new RealtimeSession({
      transport: () => new WebSocketTransport(url!),
      rules: standardRules(),
      topics: { "peg-prices": { auth: "none" } }
    });
    try {
      await session.connect();
      if (token) await session.auth(token);
      const handle = session.subscribe({ topic: "peg-prices" });
      await handle.ready;
      const message = await Promise.race([
        new Promise((resolve) => {
          handle.onEvent((event) => resolve(event));
        }),
        new Promise((_, reject) => setTimeout(() => reject(new Error("live smoke timeout")), 10_000))
      ]);
      assert.ok(message);
      const pong = await session.ping();
      assert.equal(typeof pong.rttMs, "number");
    } finally {
      await session.close();
    }
  }
);
