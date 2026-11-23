/**
 * Auth lifecycle.
 *
 * Run:
 *   node --experimental-strip-types sdks/typescript/realtime/examples/04-auth.ts
 */

import {
  FakeTransport,
  ManualClock,
  RealtimeSession,
  standardRules
} from "../index.ts";

const transport = new FakeTransport();
const session = new RealtimeSession({
  transport,
  clock: new ManualClock(),
  rules: standardRules()
});

// Manual token auth. The `auth` promise resolves on auth_success; the
// backend does not echo requestId for auth controls, so it is correlated by
// command kind.
const pending = session.auth("jwt-token");
transport.receive({ type: "auth_success", userId: "user-1" });
await pending;

console.log("after auth", session.diagnostics().authState, session.diagnostics().authUserId);

// Or let the session fetch tokens on connect/reconnect:
//   tokenProvider: { getToken: ({ reason }) => tokenStore.get(reason) }

const pendingDeauth = session.deauth();
const unauth = transport.sentFrames.at(-1);
transport.receive({ type: "unauth_success", requestId: unauth?.requestId });
await pendingDeauth;

console.log("after deauth", session.diagnostics().authState);
await session.close();
