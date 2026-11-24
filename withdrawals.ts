import type * as OpendexApi from "./api/index.js";
import type { BaseClientOptions } from "./BaseClient.js";
import type { RestTransport } from "./rest-transport.js";
import { asOpendexError, OpendexApiError, OpendexValidationError } from "./errors/index.ts";

/**
 * A wallet-withdrawal request whose amount is an exact decimal string.
 *
 * The generated request models use `number` for `amount`. That is fine for
 * display, but a binary float cannot represent every 9-decimal SOL or
 * 18-decimal RH amount. This client writes the amount into the JSON body as an
 * unquoted decimal token, matching what the wallet UI sends.
 */
export type ExactWalletWithdrawalRequest =
  | {
      amount: string;
      chain: OpendexApi.Chain;
      destinationAddress: string;
      fundingOperationId?: string | null;
      tokenAddress?: never;
      withdrawNative: true;
    }
  | {
      amount: string;
      chain: OpendexApi.Chain;
      destinationAddress: string;
      fundingOperationId?: string | null;
      tokenAddress: string;
      withdrawNative?: never;
    };

export interface WalletWithdrawalOptions extends BaseClientOptions {
  transport?: RestTransport;
}

export interface WalletWithdrawalClient {
  /** Prepare a native or token withdrawal without losing decimal precision. */
  prepare(request: ExactWalletWithdrawalRequest): Promise<OpendexApi.WalletWithdrawResponse>;
}

const AMOUNT_PATTERN = /^(?:0|[1-9]\d*)(?:\.\d+)?$/;
const EXACT_AMOUNT_SENTINEL = "__OPENDEX_EXACT_AMOUNT__";
const WITHDRAW_PATH = "/v2/user/wallets/withdraw";

type Supplier<T> = T | (() => T | Promise<T>);

async function resolve<T>(value: Supplier<T> | undefined | null): Promise<T | undefined> {
  if (value == null) return undefined;
  return typeof value === "function" ? await (value as () => T | Promise<T>)() : await value;
}

async function resolveHeaders(options: BaseClientOptions): Promise<Record<string, string>> {
  const headers: Record<string, string> = {};
  for (const [name, value] of Object.entries(options.headers ?? {})) {
    const resolved = await resolve(value ?? undefined);
    if (resolved != null) headers[name] = resolved;
  }
  return headers;
}

function validateAmount(amount: string): void {
  if (!AMOUNT_PATTERN.test(amount) || !/[1-9]/.test(amount)) {
    throw new OpendexValidationError({
      code: "INVALID_AMOUNT",
      message: `Invalid withdrawal amount: ${JSON.stringify(amount)}`
    });
  }
}

function exactBody(request: ExactWalletWithdrawalRequest): string {
  validateAmount(request.amount);
  const payload: Record<string, unknown> = {
    amount: EXACT_AMOUNT_SENTINEL,
    chain: request.chain,
    destinationAddress: request.destinationAddress
  };
  if ("tokenAddress" in request && request.tokenAddress != null) {
    payload.tokenAddress = request.tokenAddress;
  } else {
    if (request.withdrawNative !== true) {
      throw new OpendexValidationError({
        code: "INVALID_WITHDRAWAL",
        message: "withdrawNative must be true for a native withdrawal"
      });
    }
    payload.withdrawNative = true;
  }
  if (request.fundingOperationId != null) {
    payload.fundingOperationId = request.fundingOperationId;
  }
  return JSON.stringify(payload).replace(`"${EXACT_AMOUNT_SENTINEL}"`, request.amount);
}

/**
 * Create an authenticated exact-amount withdrawal client.
 *
 * The combined SDK supplies a transport built from the generated client
 * options, so auth, API key, timeout, retries, logging, and fetch are shared
 * with REST. When no transport is supplied, a standalone fetch fallback keeps
 * the helper usable in isolation.
 */
export function createWalletWithdrawalClient(
  options: WalletWithdrawalOptions
): WalletWithdrawalClient {
  return {
    async prepare(request) {
      const body = exactBody(request);

      if (options.transport) {
        return options.transport.request<OpendexApi.WalletWithdrawResponse>({
          path: WITHDRAW_PATH,
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body,
          requestType: "other"
        });
      }

      const baseUrl = (await resolve(options.baseUrl)) ?? (await resolve(options.environment));
      if (!baseUrl) {
        throw new OpendexValidationError({
          code: "BASE_URL_MISSING",
          message: "withdrawal base URL is not configured"
        });
      }
      const headers = await resolveHeaders(options);
      headers["Content-Type"] = "application/json";
      const token = await resolve(options.token);
      if (token) headers.Authorization = `Bearer ${token}`;
      const apiKey = await resolve(options.apiKey);
      if (apiKey) headers["X-API-Key"] = apiKey;

      let response: Response;
      try {
        response = await (options.fetch ?? fetch)(
          `${String(baseUrl).replace(/\/$/, "")}${WITHDRAW_PATH}`,
          {
            method: "POST",
            headers,
            body,
            signal: options.timeoutInSeconds
              ? AbortSignal.timeout(options.timeoutInSeconds * 1000)
              : undefined
          }
        );
      } catch (error) {
        throw asOpendexError(error, {
          layer: "transport",
          code: "TRANSPORT_REQUEST_FAILED",
          retryable: true
        });
      }
      const text = await response.text();
      if (!response.ok) {
        let message = text;
        try {
          const parsed = JSON.parse(text) as { message?: unknown };
          if (typeof parsed.message === "string" && parsed.message.trim()) {
            message = parsed.message;
          }
        } catch {
          // Keep the raw response text.
        }
        throw new OpendexApiError({
          message: message || `withdrawal prepare failed with ${response.status}`,
          statusCode: response.status,
          body: text
        });
      }
      return JSON.parse(text) as OpendexApi.WalletWithdrawResponse;
    }
  };
}
