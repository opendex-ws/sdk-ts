/**
 * End-to-end agent example.
 *
 * This is the flow a market-making bot, portfolio agent, or signed-in user
 * would run:
 *
 *   1. create one combined REST + realtime SDK
 *   2. read the authenticated profile, wallets, and affiliate balances
 *   3. paginate the scanner and choose a token to watch
 *   4. subscribe to scanner and token-swap topics over WebSocket
 *   5. bootstrap swaps from REST, then merge live events
 *   6. prepare an exact-decimal wallet withdrawal without broadcasting it
 *
 * Required environment:
 *   OPENDEX_BASE_URL   REST base URL
 *   OPENDEX_TOKEN      JWT used by REST and the WebSocket
 *   OPENDEX_WS_URL     WebSocket URL
 *
 * Optional:
 *   OPENDEX_API_KEY, OPENDEX_RUN_SECONDS (default 15)
 *   OPENDEX_WITHDRAW_ADDRESS, OPENDEX_WITHDRAW_AMOUNT, OPENDEX_WITHDRAW_CHAIN
 *   OPENDEX_CONFIRM_WITHDRAWAL=1, OPENDEX_WITHDRAW_SIGNATURE
 *
 * Run:
 *   npx tsx sdks/typescript/realtime/examples/06-agent.ts
 */

import {
  createOpenDexSdk,
  type ExactWalletWithdrawalRequest
} from "../../sdk.ts";

const processLike = (
  globalThis as {
    process?: {
      env?: Record<string, string | undefined>;
      exit?: (code: number) => void;
    };
  }
).process;
const env = processLike?.env ?? {};

function requireEnv(name: string): string {
  const value = env[name];
  if (!value) {
    throw new Error(`Set ${name} before running the agent example.`);
  }
  return value;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function readPortfolio(
  sdk: ReturnType<typeof createOpenDexSdk>
): Promise<void> {
  const profile = await sdk.rest.userV2.userGetProfile();
  console.log(
    `profile ${profile.username} (${profile.id}) level=${profile.level} ` +
      `trades=${profile.totalTrades} pnl=${profile.totalPnlUsdStr}`
  );

  const wallets = await sdk.rest.userV2.userGetWallets();
  console.log(`portfolio total=$${wallets.totalAssetsUsd}`);
  for (const [chain, wallet] of Object.entries(wallets.appWallets)) {
    console.log(
      `  ${chain} managed=${wallet.address} assets=${wallet.assets.length} ` +
        `value=$${wallet.totalValueUsd}`
    );
  }

  // Read-only referral balance check. Creating a coupon is a separate,
  // explicit action (`referralWithdraw` / `referralCashback`).
  const affiliate = await sdk.rest.referralV2.referralWithdrawalSummary();
  console.log(
    `affiliate ${affiliate.status} recipient=${affiliate.recipient} ` +
      `SOL=${affiliate.sol.availableDisplay} USDC=${affiliate.usdc.availableDisplay}`
  );
}

async function readScanner(
  sdk: ReturnType<typeof createOpenDexSdk>
): Promise<{ chain: "SOL" | "RH"; address: string; symbol: string }> {
  const page = await sdk.rest.scannerV2.scannerTokens({
    view: "new",
    timeFrame: "1H"
  });

  // `Page` is async-iterable and fetches the next cursor page on demand.
  // Stop early so a long-running agent does not walk the whole feed.
  const candidates = [];
  for await (const token of page) {
    candidates.push(token);
    if (candidates.length >= 20) break;
  }
  const target = candidates.find((token) => token.chain === "SOL") ?? candidates[0];
  if (!target) throw new Error("scanner returned no tokens");

  console.log(
    `scanner ${candidates.length} candidates; watching ` +
      `${target.tokenSymbol} ${target.tokenAddress} at $${target.quote.priceUsdStr}`
  );
  return {
    chain: target.chain as "SOL" | "RH",
    address: target.tokenAddress,
    symbol: target.tokenSymbol
  };
}

async function runRealtime(
  sdk: ReturnType<typeof createOpenDexSdk>,
  token: string,
  wsUrl: string,
  target: { chain: "SOL" | "RH"; address: string; symbol: string }
): Promise<void> {
  const session = sdk.createSession({
    transport: () => new sdk.realtime.WebSocketTransport(wsUrl),
    tokenProvider: { getToken: () => token },
    rules: sdk.realtime.standardRules(),
    config: {
      maxQueuedEvents: 5_000,
      maxFrameBytes: 8 * 1024 * 1024,
      maxJsonDepth: 64
    }
  });

  session.onProtocolEvent((event) => {
    if (event.type === "disconnect") {
      console.log("realtime disconnected", event.code ?? "", event.reason ?? "");
    }
    if (event.type === "reconnect-failed") {
      console.log("realtime reconnect failed", event.error.message);
    }
  });

  await session.connect();
  console.log(`realtime connected generation=${session.diagnostics().generation}`);

  const scanner = sdk.realtime.subscribeScannerTokens(session, {
    view: "new",
    timeFrame: "1H"
  });
  const swaps = sdk.realtime.bootstrapTokenSwaps(
    session,
    { chain: target.chain, address: target.address },
    { side: "BUY", minUsd: "100" }
  );

  await Promise.all([scanner.ready, swaps.ready]);
  const snapshot = swaps.snapshot();
  console.log(
    `subscribed scanner=${scanner.status} swaps=${swaps.status} ` +
      `snapshot=${Array.isArray(snapshot) ? snapshot.length : "?"}`
  );

  scanner.onEvent((event) => {
    console.log(`scanner ${event.event} rows=${event.data?.tokens.length ?? 0}`);
  });
  swaps.onEvent((event) => {
    console.log(`swaps ${event.event} rows=${event.data?.length ?? 0} topic=${event.topic}`);
  });

  const runSeconds = Number(env.OPENDEX_RUN_SECONDS ?? "15");
  await sleep(runSeconds * 1000);

  console.log(
    `realtime diagnostics reconnects=${session.diagnostics().reconnects} ` +
      `dropped=${session.diagnostics().droppedEvents} ` +
      `auth=${session.diagnostics().authState}`
  );
  await session.close();
}

async function prepareWithdrawal(
  sdk: ReturnType<typeof createOpenDexSdk>
): Promise<void> {
  const destinationAddress = env.OPENDEX_WITHDRAW_ADDRESS;
  if (!destinationAddress) {
    console.log("withdrawal skipped (set OPENDEX_WITHDRAW_ADDRESS to prepare one)");
    return;
  }

  const chain = env.OPENDEX_WITHDRAW_CHAIN === "RH" ? "RH" : "SOL";
  const request: ExactWalletWithdrawalRequest = {
    amount: env.OPENDEX_WITHDRAW_AMOUNT ?? "0.01",
    chain,
    destinationAddress,
    withdrawNative: true
  };

  // The generated prepare method accepts `number` and can round an 18-decimal
  // RH amount. The exact helper writes the decimal string as a raw JSON number.
  const prepared = await sdk.prepareWalletWithdrawalExact(request);
  console.log(
    `prepared withdrawal model=${prepared.signatureModel} ` +
      `source=${prepared.sourceAddress} payloadBytes=${prepared.transactionToSign.length}`
  );
  if (prepared.ownerProof) {
    console.log(`owner proof (${prepared.ownerProof.kind}): ${prepared.ownerProof.message}`);
  }

  const signature = env.OPENDEX_WITHDRAW_SIGNATURE;
  if (env.OPENDEX_CONFIRM_WITHDRAWAL !== "1" || !signature) {
    console.log("withdrawal not broadcast; set OPENDEX_CONFIRM_WITHDRAWAL=1 + signature to confirm");
    return;
  }

  const confirmed = await sdk.rest.userV2.confirmWalletWithdrawal({
    transactionToSign: prepared.transactionToSign,
    ...(prepared.ownerProof && prepared.ownerProof.kind === "wallet"
      ? {
          previewId: prepared.ownerProof.previewId,
          ownerProof: {
            kind: "wallet" as const,
            signature,
            ts: prepared.ownerProof.ts
          }
        }
      : { signature })
  });
  console.log(`withdrawal ${confirmed.status} signature=${confirmed.signature}`);
}

async function main(): Promise<void> {
  const baseUrl = requireEnv("OPENDEX_BASE_URL");
  const token = requireEnv("OPENDEX_TOKEN");
  const wsUrl = requireEnv("OPENDEX_WS_URL");
  const apiKey = env.OPENDEX_API_KEY ?? "";

  const sdk = createOpenDexSdk({
    environment: baseUrl,
    apiKey,
    token,
    headers: { "X-OpenDEX-Client": "agent-example" }
  });

  await readPortfolio(sdk);
  const target = await readScanner(sdk);
  await runRealtime(sdk, token, wsUrl, target);
  await prepareWithdrawal(sdk);
}

main().catch((error: unknown) => {
  console.error(error);
  processLike?.exit?.(1);
});
