import type { BaseClientOptions } from "./BaseClient.js";
import { OpendexApiClient } from "./Client.js";
import * as realtime from "./realtime.js";
import { createRestSnapshotSource } from "./realtime.js";
import { createRestTransport } from "./rest-transport.js";
import { createWalletWithdrawalClient } from "./withdrawals.js";
export { createRestSnapshotSource } from "./realtime.js";
export { createWalletWithdrawalClient } from "./withdrawals.js";
export type {
  ExactWalletWithdrawalRequest,
  WalletWithdrawalClient
} from "./withdrawals.js";

export type RestSnapshotOptions = realtime.RestSnapshotOptions;

type Supplier<T> = T | (() => T | Promise<T>);

async function resolve<T>(value: Supplier<T> | undefined | null): Promise<T | undefined> {
  if (value == null) return undefined;
  return typeof value === "function" ? await (value as () => T | Promise<T>)() : await value;
}

export interface OpenDexSdkOptions extends BaseClientOptions {
  realtime?: Omit<realtime.SessionOptions, "transport" | "snapshotProvider"> & {
    transport?: realtime.SessionOptions["transport"];
  };
}

/**
 * Create one SDK surface with the generated REST client and the realtime
 * runtime. Snapshot bootstrap uses the REST transport by default.
 */
export function createOpenDexSdk(options: OpenDexSdkOptions) {
  // A missing token must not make public endpoints unusable. The generated
  // client calls the auth provider before every request, so use a supplier that
  // returns no Authorization header until a token is available. This also lets
  // the same client go from `authChallenge` to authenticated calls in place.
  const auth =
    options.auth ??
    (async () => {
      const token = await resolve(options.token);
      const headers: Record<string, string> = {};
      if (token) headers.Authorization = `Bearer ${token}`;
      return { headers };
    });
  const rest = new OpendexApiClient({ ...options, auth });
  const transport = createRestTransport({ ...options, auth });
  const snapshots = createRestSnapshotSource({
    baseUrl: options.baseUrl,
    environment: options.environment,
    apiKey: options.apiKey,
    token: options.token,
    headers: options.headers,
    fetch: options.fetch,
    timeoutInSeconds: options.timeoutInSeconds,
    maxRetries: options.maxRetries,
    transport
  });

  const withdrawals = createWalletWithdrawalClient({ ...options, transport });

  const createSession = (
    sessionOptions: realtime.SessionOptions
  ): realtime.RealtimeSession =>
    new realtime.RealtimeSession({
      ...(options.realtime ?? {}),
      ...sessionOptions,
      snapshotProvider: sessionOptions.snapshotProvider ?? snapshots
    });

  return {
    rest,
    realtime,
    snapshots,
    withdrawals,
    prepareWalletWithdrawalExact: (request: Parameters<typeof withdrawals.prepare>[0]) =>
      withdrawals.prepare(request),
    createSession
  };
}
