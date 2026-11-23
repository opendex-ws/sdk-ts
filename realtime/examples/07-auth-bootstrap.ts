/**
 * Wallet auth bootstrap: start with no JWT.
 *
 * Flow:
 *   1. create the SDK with only the API key
 *   2. POST /v2/auth/challenge
 *   3. sign the exact challenge message with an external wallet command
 *   4. POST /v2/auth/signin and receive the JWT
 *   5. reuse the same SDK through a token supplier
 *   6. refresh the JWT and keep using the same SDK
 *
 * Required environment:
 *   OPENDEX_BASE_URL
 *   OPENDEX_API_KEY
 *   OPENDEX_WALLET_ADDRESS
 *   OPENDEX_SIGN_COMMAND   executable that accepts the message as argv[1]
 *                          and prints the signature on stdout
 *
 * Optional:
 *   OPENDEX_CHAIN=SOL|RH (default SOL)
 *   OPENDEX_SIGNATURE_PROTOCOL=solana_legacy|evm_personal_sign
 *
 * Run:
 *   npx tsx sdks/typescript/realtime/examples/07-auth-bootstrap.ts
 */

import { execFile } from "node:child_process";
import { promisify } from "node:util";

import { createOpenDexSdk } from "../../sdk.ts";

const execFileAsync = promisify(execFile);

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
  if (!value) throw new Error(`Set ${name} before running the auth example.`);
  return value;
}

async function signMessage(message: string): Promise<string> {
  const command = requireEnv("OPENDEX_SIGN_COMMAND");
  const { stdout } = await execFileAsync(command, [message], { maxBuffer: 1024 * 1024 });
  const signature = stdout.trim();
  if (!signature) throw new Error("The signer command returned an empty signature.");
  return signature;
}

async function main(): Promise<void> {
  const baseUrl = requireEnv("OPENDEX_BASE_URL");
  const apiKey = requireEnv("OPENDEX_API_KEY");
  const address = requireEnv("OPENDEX_WALLET_ADDRESS");
  const chain = env.OPENDEX_CHAIN === "RH" ? "RH" : "SOL";
  const signatureProtocol = (env.OPENDEX_SIGNATURE_PROTOCOL ??
    (chain === "RH" ? "evm_personal_sign" : "solana_legacy")) as
    | "evm_personal_sign"
    | "solana_legacy"
    | "solana_siws";

  if (signatureProtocol === "solana_siws") {
    throw new Error(
      "This example covers solana_legacy and evm_personal_sign. SIWS also needs siwsInput/siwsOutput."
    );
  }

  let token: string | null = null;
  const sdk = createOpenDexSdk({
    environment: baseUrl,
    apiKey,
    token: () => token ?? ""
  });

  const challenge = await sdk.rest.authV2.authChallenge({
    method: "web3",
    web3: {
      address,
      chain,
      signatureProtocol
    }
  });

  console.log(`challenge for ${challenge.address} domain=${challenge.domain}`);
  console.log("sign this exact message with the wallet:");
  console.log(challenge.message);

  const signature = await signMessage(challenge.message);
  const signin = await sdk.rest.authV2.authSignin({
    method: "web3",
    web3: {
      address: challenge.address,
      chain,
      chainId: challenge.chainId,
      challengeId: challenge.challengeId ?? "",
      domain: challenge.domain,
      message: challenge.message,
      signature,
      signatureProtocol
    }
  });

  token = signin.token;
  console.log(
    `signed in token=${token.slice(0, 12)}... wallets=${signin.authedWallets.length}`
  );

  // The same SDK now sends the new bearer token on every request.
  const profile = await sdk.rest.userV2.userGetProfile();
  console.log(`authenticated profile ${profile.username} (${profile.id})`);

  // Refresh rotates the JWT without rebuilding the client.
  const refreshed = await sdk.rest.authV2.authRefresh();
  token = refreshed.token;
  console.log(`refreshed token=${token.slice(0, 12)}...`);
}

main().catch((error: unknown) => {
  console.error(error);
  processLike?.exit?.(1);
});
