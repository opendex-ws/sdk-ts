import { normalizeClientOptionsWithAuth, type BaseClientOptions } from "./BaseClient.js";
import * as core from "./core/index.js";
import { OpendexApiError, OpendexValidationError } from "./errors/index.ts";

export interface RestTransportRequest {
  path: string;
  method: string;
  headers?: Record<string, string>;
  body?: unknown;
  requestType?: "json" | "other";
  query?: Record<string, string | number | boolean | Array<string | number | boolean> | null | undefined>;
  timeoutInSeconds?: number;
  maxRetries?: number;
  abortSignal?: AbortSignal;
}

export interface RestTransport {
  request<T>(request: RestTransportRequest): Promise<T>;
}

type Supplier<T> = T | (() => T | Promise<T>);

async function resolve<T>(value: Supplier<T> | undefined | null): Promise<T | undefined> {
  if (value == null) return undefined;
  return typeof value === "function" ? await (value as () => T | Promise<T>)() : await value;
}

function queryString(query: RestTransportRequest["query"]): string | undefined {
  if (!query) return undefined;
  const search = new URLSearchParams();
  for (const [name, value] of Object.entries(query)) {
    if (value == null) continue;
    if (Array.isArray(value)) {
      for (const item of value) search.append(name, String(item));
    } else {
      search.append(name, String(value));
    }
  }
  const encoded = search.toString();
  return encoded.length > 0 ? encoded : undefined;
}

/**
 * A small request surface over the generated `core.fetcher`.
 *
 * It exists for the two endpoints the generated request models cannot express
 * exactly: the legacy decimal withdrawal amount and rule-driven snapshots. Auth,
 * API key, custom headers, timeout, retries, logging, and the configured fetch
 * implementation all come from the generated client options.
 */
export function createRestTransport(options: BaseClientOptions): RestTransport {
  const auth =
    options.auth ??
    (async () => {
      const token = await resolve(options.token);
      const headers: Record<string, string> = {};
      if (token) headers.Authorization = `Bearer ${token}`;
      return { headers };
    });
  const normalized = normalizeClientOptionsWithAuth({ ...options, auth });

  return {
    async request<T>(request: RestTransportRequest): Promise<T> {
      const baseUrl =
        (await core.Supplier.get(options.baseUrl)) ??
        (await core.Supplier.get(options.environment));
      if (!baseUrl) {
        throw new OpendexValidationError({
          code: "BASE_URL_MISSING",
          message: "REST base URL is not configured"
        });
      }

      const authRequest = await normalized.authProvider.getAuthRequest();
      const headers = {
        ...normalized.headers,
        ...authRequest.headers,
        ...request.headers
      };
      const response = await core.fetcher<T>({
        url: core.url.join(String(baseUrl).replace(/\/$/, ""), request.path.replace(/^\//, "")),
        method: request.method,
        headers,
        body: request.body,
        requestType: request.requestType ?? "json",
        contentType: request.requestType === "other" ? "application/json" : undefined,
        queryString: queryString(request.query),
        timeoutMs: (request.timeoutInSeconds ?? options.timeoutInSeconds ?? 60) * 1000,
        maxRetries: request.maxRetries ?? options.maxRetries,
        abortSignal: request.abortSignal,
        fetchFn: options.fetch,
        logging: options.logging
      });

      if (response.ok) return response.body;

      if (response.error.reason === "status-code") {
        throw new OpendexApiError({
          statusCode: response.error.statusCode,
          body: response.error.body,
          rawResponse: response.rawResponse
        });
      }
      if (response.error.reason === "non-json") {
        throw new OpendexApiError({
          statusCode: response.error.statusCode,
          body: response.error.rawBody,
          rawResponse: response.rawResponse
        });
      }
      if (response.error.reason === "timeout") {
        throw new OpendexApiError({
          message: "REST request timed out",
          cause: response.error.cause,
          rawResponse: response.rawResponse
        });
      }
      throw new OpendexApiError({
        message:
          response.error.reason === "unknown"
            ? response.error.errorMessage
            : "REST request failed",
        rawResponse: response.rawResponse
      });
    }
  };
}
