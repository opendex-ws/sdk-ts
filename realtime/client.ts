import { RealtimeSession, type SessionOptions } from "./session.ts";
import { WebSocketTransport } from "./transport.ts";

export interface WebSocketSessionOptions extends Omit<SessionOptions, "transport"> {
  url: string;
  protocols?: string | string[];
}

/**
 * Create a session backed by a browser/Node WebSocket factory. The factory is used again
 * after a reconnect, so a closed socket is replaced instead of reused.
 */
export function createRealtimeSession(options: WebSocketSessionOptions): RealtimeSession {
  const { url, protocols, ...rest } = options;
  return new RealtimeSession({
    ...rest,
    transport: () => new WebSocketTransport(url, protocols)
  });
}

export async function connectRealtimeSession(
  options: WebSocketSessionOptions
): Promise<RealtimeSession> {
  const session = createRealtimeSession(options);
  await session.connect();
  return session;
}
