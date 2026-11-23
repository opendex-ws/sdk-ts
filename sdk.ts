import type { BaseClientOptions } from "./BaseClient.js";
import { OpendexApiClient } from "./Client.js";
import * as realtime from "./realtime.js";
import { createRestSnapshotSource } from "./realtime.js";
import { createWalletWithdrawalClient } from "./withdrawals.js";
export { createRestSnapshotSource } from "./realtime.js";
export { createWalletWithdrawalClient } from "./withdrawals.js";
export type {
  ExactWalletWithdrawalRequest,
  WalletWithdrawalClient
} from "./withdrawals.js";

export type RestSnapshotOptions = realtime.RestSnapshotOptions;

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
  const rest = new OpendexApiClient(options);
  const snapshots = createRestSnapshotSource({
    baseUrl: options.baseUrl,
    environment: options.environment,
    apiKey: options.apiKey,
    token: options.token,
    headers: options.headers,
    fetch: options.fetch
  });

  const withdrawals = createWalletWithdrawalClient(options);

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
