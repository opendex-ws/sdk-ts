/**
 * Shared error envelope for REST, realtime, and local validation failures.
 *
 * Concrete SDK errors keep their existing classes and fields, but every one of
 * them also exposes the same `layer`, `code`, `retryable`, `statusCode`,
 * `details`, and `cause` fields. Callers can therefore handle cross-cutting
 * concerns (retry, display, logging) without branching on three unrelated
 * error hierarchies.
 */
export type OpendexErrorLayer = "rest" | "realtime" | "validation" | "transport";

export interface OpendexErrorOptions {
  layer: OpendexErrorLayer;
  code: string;
  message?: string;
  retryable?: boolean;
  statusCode?: number;
  details?: unknown;
  cause?: unknown;
}

export class OpendexError extends Error {
  public readonly layer: OpendexErrorLayer;
  public readonly code: string;
  public readonly retryable: boolean;
  public readonly statusCode?: number;
  public readonly details?: unknown;
  public declare cause?: unknown;

  constructor(options: OpendexErrorOptions) {
    super(options.message ?? options.code);
    Object.setPrototypeOf(this, new.target.prototype);
    if (Error.captureStackTrace) {
      Error.captureStackTrace(this, this.constructor);
    }
    this.name = new.target.name;
    this.layer = options.layer;
    this.code = options.code;
    this.retryable = options.retryable ?? false;
    this.statusCode = options.statusCode;
    this.details = options.details;
    if (options.cause !== undefined) {
      this.cause = options.cause;
    }
  }
}

export class OpendexValidationError extends OpendexError {
  constructor(options: Omit<OpendexErrorOptions, "layer"> & { layer?: never }) {
    super({ ...options, layer: "validation" });
  }
}

export class OpendexTransportError extends OpendexError {
  constructor(options: Omit<OpendexErrorOptions, "layer"> & { layer?: never }) {
    super({ ...options, layer: "transport" });
  }
}

/** Normalize an arbitrary thrown value into the shared envelope. */
export function asOpendexError(
  error: unknown,
  fallback: { code: string; message?: string; retryable?: boolean; layer?: OpendexErrorLayer }
): OpendexError {
  if (error instanceof OpendexError) return error;
  const message =
    error instanceof Error ? error.message : typeof error === "string" ? error : fallback.message;
  return new OpendexError({
    layer: fallback.layer ?? "transport",
    code: fallback.code,
    message: message ?? fallback.code,
    retryable: fallback.retryable,
    cause: error
  });
}
