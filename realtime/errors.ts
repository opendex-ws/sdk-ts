export type ErrorCategory =
  | "transport"
  | "protocol"
  | "lifecycle"
  | "subscription"
  | "auth"
  | "resync"
  | "state"
  | "unsupported";

export type ErrorCode =
  | "TRANSPORT_CONNECT_FAILED"
  | "TRANSPORT_CLOSED"
  | "TRANSPORT_SEND_FAILED"
  | "PROTOCOL_MALFORMED_FRAME"
  | "PROTOCOL_UNKNOWN_CONTROL"
  | "PROTOCOL_UNKNOWN_TOPIC"
  | "PROTOCOL_UNMATCHED_REQUEST_ID"
  | "PROTOCOL_WINDOW_MISMATCH"
  | "COMMAND_TIMEOUT"
  | "COMMAND_REJECTED"
  | "SESSION_CLOSED"
  | "AUTH_REQUIRED"
  | "PARAMS_INVALID"
  | "TOPIC_INVALID"
  | "CURSOR_EXPIRED"
  | "CURSOR_KEY_MISMATCH"
  | "CURSOR_INVALID"
  | "SEED_TIMEOUT"
  | "BACKPRESSURE"
  | "AUTH_FAILED"
  | "AUTH_CHANGED"
  | "RESYNC_FAILED"
  | "SNAPSHOT_FAILED"
  | "REDUCER_FAILED"
  | "STATE_INVALID"
  | "UNSUPPORTED_VALUE"
  | "UNSUPPORTED_TOPIC"
  | "SUBSCRIPTION_ERROR";

export interface RealtimeErrorOptions {
  category: ErrorCategory;
  code: ErrorCode;
  message?: string;
  retryable?: boolean;
  requestId?: string;
  subId?: string;
  topic?: string;
  params?: unknown;
  reason?: string;
  cause?: unknown;
}

export class RealtimeError extends Error {
  public readonly category: ErrorCategory;
  public readonly code: ErrorCode;
  public readonly retryable: boolean;
  public readonly requestId?: string;
  public readonly subId?: string;
  public readonly topic?: string;
  public readonly params?: unknown;
  public readonly reason?: string;
  public readonly cause?: unknown;

  constructor(options: RealtimeErrorOptions) {
    super(options.message ?? options.code);
    this.name = "RealtimeError";
    this.category = options.category;
    this.code = options.code;
    this.retryable = options.retryable ?? false;
    this.requestId = options.requestId;
    this.subId = options.subId;
    this.topic = options.topic;
    this.params = options.params;
    this.reason = options.reason;
    this.cause = options.cause;
  }
}

export function mapReason(reason: string | undefined): ErrorCode {
  switch (reason) {
    case "CURSOR_EXPIRED":
    case "CURSOR_KEY_MISMATCH":
    case "CURSOR_INVALID":
    case "PARAMS_INVALID":
    case "TOPIC_INVALID":
    case "SEED_TIMEOUT":
      return reason;
    case "UNAUTHORIZED":
      return "AUTH_FAILED";
    case "backpressure":
      return "BACKPRESSURE";
    default:
      return reason ? "COMMAND_REJECTED" : "PROTOCOL_UNKNOWN_CONTROL";
  }
}

export function isCursorReason(reason: string | undefined): boolean {
  return (
    reason === "CURSOR_EXPIRED" ||
    reason === "CURSOR_KEY_MISMATCH" ||
    reason === "CURSOR_INVALID" ||
    reason === "PARAMS_INVALID" ||
    reason === "SEED_TIMEOUT"
  );
}
