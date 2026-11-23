import type { RestTransport } from "../rest-transport.js";
import { REST_OPERATIONS } from "./rest-operations.generated.ts";
import type { SnapshotFetch } from "./session.ts";

export type SnapshotSupplier<T> = T | Promise<T> | (() => T | Promise<T>);

export interface RestSnapshotOptions {
  baseUrl?: SnapshotSupplier<string | undefined>;
  environment?: SnapshotSupplier<string | undefined>;
  apiKey?: SnapshotSupplier<string | undefined>;
  token?: SnapshotSupplier<string | null | undefined>;
  headers?: Record<string, SnapshotSupplier<string | null | undefined> | null | undefined>;
  fetch?: typeof fetch;
  timeoutInSeconds?: number;
  maxRetries?: number;
  transport?: RestTransport;
}

async function resolve<T>(value: SnapshotSupplier<T> | undefined): Promise<T | undefined> {
  if (value == null) return undefined;
  return typeof value === "function" ? await (value as () => T | Promise<T>)() : await value;
}

async function resolveHeaders(
  headers: RestSnapshotOptions["headers"]
): Promise<Record<string, string>> {
  const resolved: Record<string, string> = {};
  for (const [name, value] of Object.entries(headers ?? {})) {
    const actual = await resolve(value ?? undefined);
    if (actual != null) resolved[name] = actual;
  }
  return resolved;
}

/**
 * Execute a snapshot by OpenAPI operation id through the REST transport.
 *
 * This is the bridge between live rules and the REST client: rules name an
 * operation, the runtime supplies topic params + derived params, and the
 * combined SDK performs the same authenticated HTTP request the typed REST
 * client would perform.
 */
export function createRestSnapshotSource(options: RestSnapshotOptions): SnapshotFetch {
  return async (operationId, params, context) => {
    if (!operationId) throw new Error("snapshot operation id is required");
    const operation = REST_OPERATIONS[operationId];
    if (!operation) throw new Error(`unknown snapshot operation ${operationId}`);

    const merged: Record<string, unknown> = {
      ...(context.keyParams ?? {}),
      ...params
    };
    // Rules use WebSocket names (`endCursor`) while REST uses `cursor`.
    if (merged.cursor == null && merged.endCursor != null) merged.cursor = merged.endCursor;
    delete merged.endCursor;
    if (merged.startCursor == null && merged.start_cursor != null) {
      merged.startCursor = merged.start_cursor;
    }

    let path = operation.path;
    for (const name of operation.pathParams) {
      const value = merged[name] ?? context.keyParams?.[name];
      if (value == null) {
        throw new Error(`snapshot ${operationId} is missing path param ${name}`);
      }
      path = path.replace(`{${name}}`, encodeURIComponent(String(value)));
      delete merged[name];
    }

    const search = new URLSearchParams();
    for (const name of operation.queryParams) {
      const value = merged[name];
      if (value == null) continue;
      if (Array.isArray(value)) {
        for (const item of value) search.append(name, String(item));
      } else {
        search.set(name, String(value));
      }
    }
    const query = search.size > 0 ? `?${search.toString()}` : "";

    let body: string | undefined;
    if (operation.body) {
      const payload: Record<string, unknown> = { ...merged };
      for (const name of operation.queryParams) delete payload[name];
      body = JSON.stringify(payload);
    }

    if (options.transport) {
      const snapshotQuery: Record<string, string | string[]> = {};
      for (const name of operation.queryParams) {
        const value = merged[name];
        if (value == null) continue;
        snapshotQuery[name] = Array.isArray(value)
          ? value.filter((item) => item != null).map((item) => String(item))
          : String(value);
      }
      return options.transport.request<unknown>({
        path,
        method: operation.method,
        query: snapshotQuery,
        body: operation.body ? body : undefined,
        requestType: "other",
        headers: body ? { "Content-Type": operation.contentType ?? "application/json" } : undefined,
        timeoutInSeconds: options.timeoutInSeconds,
        maxRetries: options.maxRetries
      });
    }

    const baseUrl = (await resolve(options.baseUrl)) ?? (await resolve(options.environment));
    if (!baseUrl) throw new Error("snapshot base URL is not configured");
    const headers: Record<string, string> = { ...(await resolveHeaders(options.headers)) };
    const token = await resolve(options.token);
    if (token) headers.Authorization = `Bearer ${token}`;
    const apiKey = await resolve(options.apiKey);
    if (apiKey) headers["X-API-Key"] = apiKey;
    if (body) headers["Content-Type"] = operation.contentType ?? "application/json";

    const response = await (options.fetch ?? fetch)(
      `${String(baseUrl).replace(/\/$/, "")}${path}${query}`,
      {
        method: operation.method,
        headers,
        body,
        signal: options.timeoutInSeconds
          ? AbortSignal.timeout(options.timeoutInSeconds * 1000)
          : undefined
      }
    );
    if (!response.ok) {
      const detail = await response.text().catch(() => "");
      throw new Error(
        `snapshot ${operationId} failed with ${response.status}${detail ? `: ${detail}` : ""}`
      );
    }
    return response.json();
  };
}
