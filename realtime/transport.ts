export type Unsubscribe = () => void;

export interface TransportOpenEvent {
  type: "open";
}

export interface TransportMessageEvent {
  type: "message";
  data: unknown;
}

export interface TransportCloseEvent {
  type: "close";
  code: number;
  reason: string;
  wasClean?: boolean;
}

export interface TransportErrorEvent {
  type: "error";
  error: unknown;
}

export type TransportEvent =
  | TransportOpenEvent
  | TransportMessageEvent
  | TransportCloseEvent
  | TransportErrorEvent;

export interface Transport {
  readonly readyState?: number;
  send(data: string): void;
  close(code?: number, reason?: string): void;
  addEventListener(type: "open", listener: (event: TransportOpenEvent) => void): Unsubscribe;
  addEventListener(
    type: "message",
    listener: (event: TransportMessageEvent) => void
  ): Unsubscribe;
  addEventListener(type: "close", listener: (event: TransportCloseEvent) => void): Unsubscribe;
  addEventListener(type: "error", listener: (event: TransportErrorEvent) => void): Unsubscribe;
}

export class FakeTransport implements Transport {
  public readonly sent: string[] = [];
  public readonly sentFrames: Array<Record<string, unknown>> = [];
  public closed = false;
  public closeCode: number | undefined;
  public closeReason: string | undefined;
  public readyState = 1;

  private readonly listeners = {
    open: new Set<(event: TransportOpenEvent) => void>(),
    message: new Set<(event: TransportMessageEvent) => void>(),
    close: new Set<(event: TransportCloseEvent) => void>(),
    error: new Set<(event: TransportErrorEvent) => void>()
  };

  send(data: string): void {
    if (this.closed) throw new Error("transport is closed");
    this.sent.push(data);
    this.sentFrames.push(JSON.parse(data) as Record<string, unknown>);
  }

  close(code = 1000, reason = ""): void {
    if (this.closed) return;
    this.closed = true;
    this.readyState = 3;
    this.closeCode = code;
    this.closeReason = reason;
    for (const listener of this.listeners.close) {
      listener({ type: "close", code, reason, wasClean: code === 1000 });
    }
  }

  open(): void {
    this.closed = false;
    this.readyState = 1;
    for (const listener of this.listeners.open) listener({ type: "open" });
  }

  receive(frame: Record<string, unknown> | string): void {
    const data = typeof frame === "string" ? frame : JSON.stringify(frame);
    for (const listener of this.listeners.message) {
      listener({ type: "message", data });
    }
  }

  error(error: unknown): void {
    for (const listener of this.listeners.error) listener({ type: "error", error });
  }

  addEventListener(
    type: "open" | "message" | "close" | "error",
    listener: (event: never) => void
  ): Unsubscribe {
    const set = this.listeners[type] as Set<(event: never) => void>;
    set.add(listener);
    return () => set.delete(listener);
  }
}

export class WebSocketTransport implements Transport {
  private readonly socket: WebSocket;
  private readonly listeners = {
    open: new Set<(event: TransportOpenEvent) => void>(),
    message: new Set<(event: TransportMessageEvent) => void>(),
    close: new Set<(event: TransportCloseEvent) => void>(),
    error: new Set<(event: TransportErrorEvent) => void>()
  };

  constructor(url: string, protocols?: string | string[]) {
    this.socket = new WebSocket(url, protocols);
    this.socket.addEventListener("open", () => {
      for (const listener of this.listeners.open) listener({ type: "open" });
    });
    this.socket.addEventListener("message", (event) => {
      for (const listener of this.listeners.message) {
        listener({ type: "message", data: event.data });
      }
    });
    this.socket.addEventListener("close", (event) => {
      for (const listener of this.listeners.close) {
        listener({
          type: "close",
          code: event.code,
          reason: event.reason,
          wasClean: event.wasClean
        });
      }
    });
    this.socket.addEventListener("error", (event) => {
      for (const listener of this.listeners.error) {
        listener({ type: "error", error: event });
      }
    });
  }

  get readyState(): number | undefined {
    return this.socket.readyState;
  }

  send(data: string): void {
    this.socket.send(data);
  }

  close(code = 1000, reason = ""): void {
    this.socket.close(code, reason);
  }

  addEventListener(
    type: "open" | "message" | "close" | "error",
    listener: (event: never) => void
  ): Unsubscribe {
    const set = this.listeners[type] as Set<(event: never) => void>;
    set.add(listener);
    return () => set.delete(listener);
  }
}
