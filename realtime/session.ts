import {
  canonicalJson,
  clone,
  compareCodePoints,
  emptyState,
  estimateJsonBytes,
  isPlainObject,
  type StateKind
} from "./canonical.ts";
import { SystemClock, type Clock, type TimerHandle } from "./clock.ts";
import { RealtimeError, isCursorReason, mapReason } from "./errors.ts";
import {
  collectTopics,
  endCursorOf,
  normalizeWindows,
  windowIdOf,
  type AckWindow,
  type Frame
} from "./protocol.ts";
import {
  RuleRegistry,
  applyRuleEvent,
  canonicalRuleState,
  deliveryKind,
  rowKey,
  seedRuleState,
  snapshotKey,
  type LiveRule,
  type ResyncReason
} from "./rules.ts";
import { standardRules } from "./standard-rules.ts";
import type { EventsForTopic, KnownRealtimeTopic, ParamsForTopic } from "./types.generated.ts";
import type { Transport, TransportCloseEvent } from "./transport.ts";

export interface SessionConfig {
  commandTimeoutMs: number;
  reconnectDelayMs: number;
  maxReconnectAttempts: number;
  batchWindowMs: number;
  maxQueuedEvents: number;
  snapshotTimeoutMs: number;
  livenessTimeoutMs: number;
  maxFrameBytes: number;
  maxJsonDepth: number;
}

export type AuthReason = "connect" | "reconnect" | "manual";

export interface TokenProviderContext {
  reason: AuthReason;
}

export interface TokenProvider {
  getToken(context: TokenProviderContext): string | null | Promise<string | null>;
}

export const DEFAULT_CONFIG: SessionConfig = {
  commandTimeoutMs: 10_000,
  reconnectDelayMs: 500,
  maxReconnectAttempts: 5,
  batchWindowMs: 0,
  maxQueuedEvents: 1000,
  snapshotTimeoutMs: 10_000,
  livenessTimeoutMs: 30_000,
  maxFrameBytes: 8 * 1024 * 1024,
  maxJsonDepth: 64
};

export interface TopicMetadata {
  auth?: "none" | "optional" | "required";
  authOwned?: boolean;
}

export type TopicResolver =
  | Record<string, TopicMetadata>
  | ((topic: string) => TopicMetadata | undefined);

export type BootstrapReason = "initial" | "reconnect" | "auth";

export interface SnapshotFetchContext {
  topic: string;
  subId?: string;
  keyParams: Record<string, unknown>;
  reason: BootstrapReason | ResyncReason;
}

export type SnapshotFetch = (
  operationId: string | undefined,
  params: Record<string, unknown>,
  context: SnapshotFetchContext
) => unknown | Promise<unknown>;

export interface SnapshotSubscribeOptions {
  /** Defaults to the session-level `snapshotProvider`. */
  fetch?: SnapshotFetch;
  /** Defaults to the topic rule's `resync.operationId`. */
  operationId?: string;
  /** Overrides the params derived from the rule's `resync.paramsFrom`. */
  snapshotParams?: Record<string, unknown>;
  /** Overrides the rule's `resync.snapshotSelect` mapping. */
  select?: (snapshot: unknown) => unknown;
  /** Extra retries after the first fetch. Defaults to the rule's `resync.retry`. */
  retries?: number;
}

export interface SessionOptions {
  transport: Transport | (() => Transport | Promise<Transport>);
  rules?: readonly LiveRule[];
  topics?: TopicResolver;
  clock?: Clock;
  config?: Partial<SessionConfig>;
  requestIdFactory?: (kind: string) => string;
  tokenProvider?: TokenProvider;
  snapshotProvider?: SnapshotFetch;
}

export interface SubscribeRequest<TTopic extends string = string> {
  topic: TTopic;
  keyParams?: Record<string, unknown>;
  params?: TTopic extends KnownRealtimeTopic
    ? ParamsForTopic<TTopic>
    : Record<string, unknown>;
}

type SubscribeRequestFor<TTopic extends string> = TTopic extends KnownRealtimeTopic
  ? {
      topic: TTopic;
      keyParams?: Record<string, unknown>;
      params?: ParamsForTopic<TTopic>;
    }
  : {
      topic: TTopic;
      keyParams?: Record<string, unknown>;
      params?: Record<string, unknown>;
    };

export interface RealtimeEvent<TData = unknown> {
  topic?: string;
  event?: string;
  eventType?: string;
  data?: TData;
  meta?: unknown;
  raw: Frame;
}

export interface RealtimeBatch<TMessage extends RealtimeEvent = RealtimeEvent> {
  events: TMessage[];
  state: unknown;
}

export interface ResyncEvent {
  type: "resync";
  topic: string;
  reason: ResyncReason;
  strategy: string;
  replayed: number;
  dropped: number;
}

export type ProtocolEvent =
  | { type: "disconnect"; code?: number; reason?: string }
  | { type: "reconnect"; attempt: number }
  | { type: "reconnected"; attempt: number; generation: number }
  | { type: "reconnect-failed"; error: RealtimeError }
  | { type: "malformed"; raw: unknown; error: unknown }
  | { type: "frame-too-large"; bytes: number; limit: number }
  | { type: "frame-too-deep"; depth: number; limit: number }
  | { type: "unknown-control"; frame: Frame }
  | { type: "unmatched-request-id"; frame: Frame }
  | { type: "unknown-topic"; topic: string; frame: Frame }
  | { type: "window-mismatch"; topic: string; windowId?: string; endCursor?: string }
  | { type: "overflow"; topic: string; dropped: number; policy: string }
  | { type: "subscription-error"; topic: string; error: RealtimeError }
  | { type: "source-updated"; topic: string; source: string; state: unknown }
  | { type: "resync"; topic: string; reason: ResyncReason; strategy: string; replayed: number; dropped: number }
  | { type: "resync-failed"; topic: string; error: RealtimeError }
  | {
      type: "bootstrap";
      topic: string;
      operationId?: string;
      reason: BootstrapReason;
      replayed: number;
    }
  | { type: "bootstrap-failed"; topic: string; reason: BootstrapReason; error: RealtimeError }
  | { type: "auth-changed"; previousUserId: string | null; userId: string | null }
  | { type: "system-subscription"; topic: string; subId: string };

export const PROTOCOL_VERSION = "0.1.0";

export function fingerprint(value: unknown): string {
  const input = canonicalJson(value);
  let hash = 0xcbf29ce484222325n;
  for (const character of input) {
    hash ^= BigInt(character.codePointAt(0) ?? 0);
    hash = (hash * 0x100000001b3n) & 0xffffffffffffffffn;
  }
  return hash.toString(16).padStart(16, "0");
}

export interface Diagnostics {
  state: "idle" | "connecting" | "open" | "reconnecting" | "closing" | "closed";
  generation: number;
  protocolVersion: string;
  protocolFingerprint: string;
  protocolFingerprintAlgorithm: string;
  desiredSubscriptions: number;
  activeSubscriptions: number;
  pendingCommands: number;
  reconnects: number;
  reconnectAttempt: number;
  queueDepth: number;
  droppedEvents: number;
  overflowCount: number;
  rejectedWindowFrames: number;
  rejectedRows: number;
  lastPongAtMs: number | null;
  lastPongRttMs: number | null;
  lastServerTimestampMs: number | null;
  livenessState: "ok" | "probing" | "stalled";
  authState: "anonymous" | "authenticating" | "authenticated" | "deauthenticating";
  authUserId: string | null;
  authGeneration: number;
  lastResync: ResyncEvent | null;
}

interface Deferred<T> {
  promise: Promise<T>;
  resolve: (value: T) => void;
  reject: (reason: unknown) => void;
}

function deferred<T>(): Deferred<T> {
  let resolve!: (value: T) => void;
  let reject!: (reason: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  promise.catch(() => undefined);
  return { promise, resolve, reject };
}

const textEncoder = typeof TextEncoder !== "undefined" ? new TextEncoder() : undefined;

function utf8Bytes(text: string): number {
  return textEncoder ? textEncoder.encode(text).length : text.length;
}

function exceedsDepth(value: unknown, limit: number, depth = 0): boolean {
  if (depth > limit) return true;
  if (Array.isArray(value)) {
    return value.some((item) => exceedsDepth(item, limit, depth + 1));
  }
  if (value !== null && typeof value === "object") {
    return Object.values(value as Record<string, unknown>).some((item) =>
      exceedsDepth(item, limit, depth + 1)
    );
  }
  return false;
}

interface BootstrapConfig {
  fetch: SnapshotFetch;
  operationId?: string;
  snapshotParams?: Record<string, unknown>;
  select?: (snapshot: unknown) => unknown;
  retries?: number;
}

interface Entry {
  key: string;
  topic: string;
  keyParams: Record<string, unknown>;
  params: Record<string, unknown>;
  rule?: LiveRule;
  requestId: string | null;
  pendingRequestId: string | null;
  subId: string | null;
  windows: Record<string, AckWindow>;
  routingTopics: Set<string>;
  sourceStates: Record<string, unknown>;
  ready: boolean;
  handles: Set<Subscription<any, any>>;
  state: unknown;
  queue: Array<{ frame: Frame; kind: "ordered" | "snapshot"; snapshotKey?: string }>;
  queueBytes: number;
  flushTimer?: TimerHandle;
  updating?: {
    requestId: string;
    buffer: Frame[];
    previous: Record<string, unknown>;
    deferred: Deferred<void>;
  };
  resyncing: boolean;
  awaitingSnapshot: boolean;
  resyncReason?: ResyncReason;
  replay: Frame[];
  lastResync: ResyncEvent | null;
  error: RealtimeError | null;
  generation: number;
  bootstrap?: BootstrapConfig;
  bootstrapped: boolean;
  bootstrapping: boolean;
  bootstrapEpoch: number;
}

interface PendingCommand {
  kind: "subscribe" | "unsubscribe" | "update_params" | "update_source" | "auth" | "deauth" | "ping";
  requestId: string;
  entry?: Entry;
  timer?: TimerHandle;
  deferred: Deferred<unknown>;
  extra?: Record<string, unknown>;
}

export class SystemSubscription {
  public readonly topic: string;
  public readonly subId: string;
  public readonly routingTopics: Set<string>;
  public readonly windows: Record<string, AckWindow>;
  private readonly handlers = new Set<(event: RealtimeEvent) => void>();
  private readonly closeHandlers = new Set<() => void>();

  constructor(topic: string, subId: string, routingTopics: Set<string>, windows: Record<string, AckWindow>) {
    this.topic = topic;
    this.subId = subId;
    this.routingTopics = routingTopics;
    this.windows = windows;
  }

  onEvent(handler: (event: RealtimeEvent) => void): () => void {
    this.handlers.add(handler);
    return () => this.handlers.delete(handler);
  }

  onClose(handler: () => void): () => void {
    this.closeHandlers.add(handler);
    return () => this.closeHandlers.delete(handler);
  }

  emit(event: RealtimeEvent): void {
    for (const handler of this.handlers) handler(event);
  }

  close(): void {
    for (const handler of this.closeHandlers) handler();
    this.handlers.clear();
    this.closeHandlers.clear();
  }
}

export class Subscription<
  TMessage extends RealtimeEvent = RealtimeEvent,
  TParams extends object = Record<string, unknown>
> {
  public readonly id: string;
  public readonly topic: string;
  public readonly keyParams: Record<string, unknown>;
  public params: TParams;
  public status: "pending" | "ready" | "error" | "closed" = "pending";
  public error: RealtimeError | null = null;
  public closeReason: string | null = null;
  public requestId: string | null = null;
  public subId: string | null = null;
  public readonly ready: Promise<void>;

  private readonly readyDeferred = deferred<void>();
  private readonly eventHandlers = new Set<(event: TMessage) => void>();
  private readonly batchHandlers = new Set<(batch: RealtimeBatch<TMessage>) => void>();
  private readonly resyncHandlers = new Set<(event: ResyncEvent) => void>();
  private readonly closeHandlers = new Set<(reason: string) => void>();
  private readonly iteratorQueue: TMessage[] = [];
  private readonly iteratorWaiters = new Set<(value: IteratorResult<TMessage>) => void>();
  private readonly batchQueue: RealtimeBatch<TMessage>[] = [];
  private readonly batchWaiters = new Set<(value: IteratorResult<RealtimeBatch<TMessage>>) => void>();
  private iteratorClosed = false;

  private readonly session: RealtimeSession;

  constructor(
    session: RealtimeSession,
    entry: Entry,
    id: string,
    request: SubscribeRequest
  ) {
    this.session = session;
    this.id = id;
    this.topic = request.topic;
    this.keyParams = clone(request.keyParams ?? {});
    this.params = clone(request.params ?? {}) as TParams;
    this.entry = entry;
    this.ready = this.readyDeferred.promise;
  }

  public entry: Entry;

  onEvent(handler: (event: TMessage) => void): () => void {
    this.eventHandlers.add(handler);
    return () => this.eventHandlers.delete(handler);
  }

  onBatch(handler: (batch: RealtimeBatch<TMessage>) => void): () => void {
    this.batchHandlers.add(handler);
    return () => this.batchHandlers.delete(handler);
  }

  onResync(handler: (event: ResyncEvent) => void): () => void {
    this.resyncHandlers.add(handler);
    return () => this.resyncHandlers.delete(handler);
  }

  onClose(handler: (reason: string) => void): () => void {
    this.closeHandlers.add(handler);
    return () => this.closeHandlers.delete(handler);
  }

  snapshot(): unknown {
    return clone(this.entry.state);
  }

  canonicalSnapshot(): unknown {
    return canonicalRuleState(this.entry.state, this.entry.rule);
  }

  sourceState(source: string): unknown {
    return clone(this.entry.sourceStates[source]);
  }

  async updateParams(params: TParams): Promise<void> {
    await this.session.updateParams(this as Subscription<any, any>, params);
  }

  async updateSource(source: string, params: Record<string, unknown>): Promise<void> {
    await this.session.updateSource(this as Subscription<any, any>, source, params);
  }

  async unsubscribe(): Promise<void> {
    await this.session.unsubscribe(this as Subscription<any, any>);
  }

  async *[Symbol.asyncIterator](): AsyncIterableIterator<TMessage> {
    while (!this.iteratorClosed || this.iteratorQueue.length > 0) {
      if (this.iteratorQueue.length > 0) {
        yield this.iteratorQueue.shift()!;
        continue;
      }
      const value = await new Promise<IteratorResult<TMessage>>((resolve) => {
        this.iteratorWaiters.add(resolve);
      });
      if (value.done) return;
      yield value.value;
    }
  }

  async *batches(): AsyncIterableIterator<RealtimeBatch<TMessage>> {
    while (!this.iteratorClosed || this.batchQueue.length > 0) {
      if (this.batchQueue.length > 0) {
        yield this.batchQueue.shift()!;
        continue;
      }
      const value = await new Promise<IteratorResult<RealtimeBatch<TMessage>>>((resolve) => {
        this.batchWaiters.add(resolve);
      });
      if (value.done) return;
      yield value.value;
    }
  }

  emitEvent(event: RealtimeEvent): void {
    const typed = event as TMessage;
    for (const handler of this.eventHandlers) handler(typed);
    if (this.iteratorWaiters.size > 0) {
      const waiter = [...this.iteratorWaiters][0];
      this.iteratorWaiters.delete(waiter);
      waiter({ done: false, value: typed });
    } else {
      this.iteratorQueue.push(typed);
    }
  }

  emitBatch(batch: RealtimeBatch): void {
    const typed = batch as RealtimeBatch<TMessage>;
    for (const handler of this.batchHandlers) handler(typed);
    if (this.batchWaiters.size > 0) {
      const waiter = [...this.batchWaiters][0];
      this.batchWaiters.delete(waiter);
      waiter({ done: false, value: typed });
    } else {
      this.batchQueue.push(typed);
    }
  }

  emitResync(event: ResyncEvent): void {
    for (const handler of this.resyncHandlers) handler(event);
  }

  resolveReady(): void {
    if (this.status === "pending") {
      this.status = "ready";
      this.readyDeferred.resolve();
    }
  }

  rejectReady(error: RealtimeError): void {
    if (this.status === "pending") {
      this.status = "error";
      this.error = error;
      this.readyDeferred.reject(error);
    }
  }

  close(reason: string): void {
    if (this.status === "closed") return;
    this.status = "closed";
    this.closeReason = reason;
    for (const handler of this.closeHandlers) handler(reason);
    this.iteratorClosed = true;
    for (const waiter of this.iteratorWaiters) waiter({ done: true, value: undefined });
    this.iteratorWaiters.clear();
    for (const waiter of this.batchWaiters) waiter({ done: true, value: undefined });
    this.batchWaiters.clear();
  }
}

export class RealtimeSession {
  public readonly config: SessionConfig;
  public readonly protocolEvents: ProtocolEvent[] = [];
  public readonly systemSubscriptions: SystemSubscription[] = [];
  public state: Diagnostics["state"] = "idle";
  public generation = 1;
  public readonly protocolVersion = PROTOCOL_VERSION;
  public readonly protocolFingerprint: string;
  public readonly protocolFingerprintAlgorithm = "fnv1a64";
  public reconnects = 0;
  public reconnectAttempt = 0;
  public droppedEvents = 0;
  public overflowCount = 0;
  public rejectedWindowFrames = 0;
  public rejectedRows = 0;
  public lastPongAtMs: number | null = null;
  public lastPongRttMs: number | null = null;
  public lastServerTimestampMs: number | null = null;
  public livenessState: "ok" | "probing" | "stalled" = "ok";
  public authState: Diagnostics["authState"] = "anonymous";
  public authUserId: string | null = null;
  public authToken: string | null = null;
  public authGeneration = 0;
  public lastSnapshotRequest:
    | { operationId?: string; params: Record<string, unknown>; topic: string }
    | undefined;

  private readonly rules: RuleRegistry;
  private readonly clock: Clock;
  private readonly requestIdFactory: (kind: string) => string;
  private readonly snapshotProvider?: SessionOptions["snapshotProvider"];
  private readonly topics?: TopicResolver;
  private readonly tokenProvider?: TokenProvider;
  private transport: Transport | undefined;
  private transportFactory?: () => Transport | Promise<Transport>;
  private transportReady = false;
  private outbound: string[] = [];
  private transportUnsubscribers: Array<() => void> = [];
  private readonly entries = new Map<string, Entry>();
  private readonly handles = new Map<string, Subscription<any, any>>();
  private readonly pending = new Map<string, PendingCommand>();
  private readonly protocolHandlers = new Set<(event: ProtocolEvent) => void>();
  private readonly diagnosticsHandlers = new Set<(diagnostics: Diagnostics) => void>();
  private readonly systemHandlers = new Set<(subscription: SystemSubscription) => void>();
  private requestCounter = 0;
  private subCounter = 0;
  private reconnectTimer?: TimerHandle;
  private connectPromise?: Promise<void>;
  private closed = false;

  constructor(options: SessionOptions) {
    this.config = { ...DEFAULT_CONFIG, ...(options.config ?? {}) };
    this.rules = new RuleRegistry(options.rules ?? standardRules());
    this.protocolFingerprint = fingerprint({
      version: PROTOCOL_VERSION,
      rules: this.rules.all()
    });
    this.clock = options.clock ?? new SystemClock();
    this.requestIdFactory =
      options.requestIdFactory ?? ((kind) => `${kind}-${++this.requestCounter}`);
    this.snapshotProvider = options.snapshotProvider;
    this.topics = options.topics;
    this.tokenProvider = options.tokenProvider;
    if (typeof options.transport === "function") {
      this.transportFactory = options.transport;
    } else {
      this.transport = options.transport;
      this.attachTransport(options.transport);
    }
  }

  async connect(): Promise<void> {
    if (this.closed) throw new Error("session is closed");
    if (this.transport) {
      this.state = this.state === "idle" ? "open" : this.state;
      await this.authenticateWithProvider("connect");
      return;
    }
    if (this.connectPromise) return this.connectPromise;
    this.state = "connecting";
    this.connectPromise = (async () => {
      if (!this.transportFactory) throw new Error("no transport configured");
      const transport = await this.transportFactory();
      this.transport = transport;
      this.attachTransport(transport);
      this.state = "open";
      await this.authenticateWithProvider("connect");
    })();
    try {
      await this.connectPromise;
    } finally {
      this.connectPromise = undefined;
    }
  }

  private async authenticateWithProvider(reason: AuthReason): Promise<void> {
    if (!this.tokenProvider || this.authState === "authenticated") return;
    const token = await this.tokenProvider.getToken({ reason });
    if (token) await this.auth(token);
  }

  onProtocolEvent(handler: (event: ProtocolEvent) => void): () => void {
    this.protocolHandlers.add(handler);
    return () => this.protocolHandlers.delete(handler);
  }

  onDiagnostics(handler: (diagnostics: Diagnostics) => void): () => void {
    this.diagnosticsHandlers.add(handler);
    return () => this.diagnosticsHandlers.delete(handler);
  }

  onSystemSubscription(handler: (subscription: SystemSubscription) => void): () => void {
    this.systemHandlers.add(handler);
    return () => this.systemHandlers.delete(handler);
  }

  subscribe<const TTopic extends string>(
    request: SubscribeRequestFor<TTopic>
  ): Subscription<
    RealtimeEvent<TTopic extends KnownRealtimeTopic ? EventsForTopic<TTopic> : unknown>,
    TTopic extends KnownRealtimeTopic ? ParamsForTopic<TTopic> : Record<string, unknown>
  >;
  subscribe(request: SubscribeRequest): Subscription<any, any> {
    return this.subscribeInternal(request);
  }

  /**
   * Subscribe and seed the rule's reducer from a REST snapshot before the
   * handle becomes ready. WebSocket frames received during the fetch are
   * buffered and replayed on top of the snapshot.
   */
  subscribeWithSnapshot<const TTopic extends string>(
    request: SubscribeRequestFor<TTopic>,
    options?: SnapshotSubscribeOptions
  ): Subscription<
    RealtimeEvent<TTopic extends KnownRealtimeTopic ? EventsForTopic<TTopic> : unknown>,
    TTopic extends KnownRealtimeTopic ? ParamsForTopic<TTopic> : Record<string, unknown>
  >;
  subscribeWithSnapshot(
    request: SubscribeRequest,
    options: SnapshotSubscribeOptions = {}
  ): Subscription<any, any> {
    return this.subscribeInternal(request, options);
  }

  private subscribeInternal(
    request: SubscribeRequest,
    options?: SnapshotSubscribeOptions
  ): Subscription<any, any> {
    if (this.closed) throw new Error("session is closed");
    void this.ensureOpen();
    const handleId = `sub_${++this.subCounter}`;
    const topicMeta = this.resolveTopicMeta(request.topic);
    const rule = this.rules.resolve(request.topic);
    const authRequired =
      topicMeta?.auth === "required" || (topicMeta?.auth !== "none" && rule?.auth === "required");

    if (this.topics && !topicMeta) {
      return this.createFailedHandle(handleId, request, "PROTOCOL_UNKNOWN_TOPIC");
    }
    if (authRequired && this.authState !== "authenticated") {
      return this.createFailedHandle(handleId, request, "AUTH_REQUIRED");
    }

    const bootstrap = options ? this.bootstrapConfig(request.topic, rule, options) : undefined;

    const key = `${request.topic}\u0000${canonicalJson(request.keyParams ?? {})}`;
    let entry = this.entries.get(key);
    if (!entry) {
      entry = {
        key,
        topic: request.topic,
        keyParams: clone(request.keyParams ?? {}),
        params: clone(request.params ?? {}),
        rule,
        requestId: null,
        pendingRequestId: null,
        subId: null,
        windows: {},
        routingTopics: new Set([request.topic]),
        sourceStates: {},
        ready: false,
        handles: new Set(),
        state: emptyState(rule?.state.kind),
        queue: [],
        queueBytes: 0,
        resyncing: false,
        awaitingSnapshot: false,
        replay: [],
        lastResync: null,
        error: null,
        generation: this.generation,
        bootstrap,
        bootstrapped: false,
        bootstrapping: false,
        bootstrapEpoch: 0
      };
      this.entries.set(key, entry);
      this.sendSubscribe(entry);
    } else if (bootstrap && !entry.bootstrap) {
      throw new Error(
        `topic ${request.topic} is already subscribed without snapshot bootstrap; unsubscribe it first`
      );
    }

    const handle = new Subscription(this, entry, handleId, request);
    handle.params = clone(entry.params);
    handle.requestId = entry.requestId;
    handle.subId = entry.subId;
    entry.handles.add(handle);
    this.handles.set(handleId, handle);

    if (entry.error) handle.rejectReady(entry.error);
    else if (entry.ready && !entry.bootstrapping && (!entry.bootstrap || entry.bootstrapped)) {
      handle.resolveReady();
    }

    return handle;
  }

  private bootstrapConfig(
    topic: string,
    rule: LiveRule | undefined,
    options: SnapshotSubscribeOptions
  ): BootstrapConfig {
    const fetch = options.fetch ?? this.snapshotProvider;
    if (!fetch) {
      throw new Error(`snapshot fetch is not configured for topic ${topic}`);
    }
    if (!rule) {
      throw new Error(`topic ${topic} has no reducer rule to seed`);
    }
    if (rule.events.length === 0) {
      throw new Error(`topic ${topic} has no reducer operation to seed`);
    }
    const operationId = options.operationId ?? rule.resync.operationId;
    if (!operationId) {
      throw new Error(`topic ${topic} has no snapshot operation`);
    }
    return {
      fetch,
      operationId,
      snapshotParams: options.snapshotParams ? clone(options.snapshotParams) : undefined,
      select: options.select,
      retries: options.retries
    };
  }

  private createFailedHandle(
    id: string,
    request: SubscribeRequest,
    code: "PROTOCOL_UNKNOWN_TOPIC" | "AUTH_REQUIRED"
  ): Subscription<any, any> {
    const entry: Entry = {
      key: `${request.topic}\u0000${canonicalJson(request.keyParams ?? {})}`,
      topic: request.topic,
      keyParams: clone(request.keyParams ?? {}),
      params: clone(request.params ?? {}),
      rule: this.rules.resolve(request.topic),
      requestId: null,
      pendingRequestId: null,
      subId: null,
      windows: {},
      routingTopics: new Set([request.topic]),
      sourceStates: {},
      ready: false,
      handles: new Set(),
      state: null,
      queue: [],
      queueBytes: 0,
      resyncing: false,
      awaitingSnapshot: false,
      replay: [],
      lastResync: null,
      error: new RealtimeError({
        category: code === "AUTH_REQUIRED" ? "subscription" : "protocol",
        code,
        message:
          code === "AUTH_REQUIRED"
            ? `Topic ${request.topic} requires authentication`
            : `Unknown topic ${request.topic}`
      }),
      generation: this.generation,
      bootstrapped: false,
      bootstrapping: false,
      bootstrapEpoch: 0
    };
    const handle = new Subscription(this, entry, id, request);
    handle.rejectReady(entry.error!);
    this.handles.set(id, handle);
    return handle;
  }

  async updateParams(handle: Subscription, params: object): Promise<void> {
    const entry = handle.entry;
    if (!entry.subId || entry.updating) {
      throw new RealtimeError({
        category: "unsupported",
        code: "UNSUPPORTED_VALUE",
        message: "updateParams requires an active, non-updating backend subscription"
      });
    }
    const previous = clone(entry.params);
    entry.params = clone(params) as Record<string, unknown>;
    const command = this.sendCommand(
      { type: "update_params", subId: entry.subId, params: clone(params) },
      "update_params",
      entry
    );
    const deferredValue = deferred<void>();
    entry.updating = {
      requestId: command.requestId,
      buffer: [],
      previous,
      deferred: deferredValue
    };
    try {
      await command.deferred.promise;
      await deferredValue.promise;
    } catch (error) {
      entry.params = previous;
      throw error;
    }
  }

  async updateSource(handle: Subscription, source: string, params: Record<string, unknown>): Promise<void> {
    const entry = handle.entry;
    if (!entry.subId) {
      throw new RealtimeError({
        category: "unsupported",
        code: "UNSUPPORTED_VALUE",
        message: "updateSource requires an active backend subscription"
      });
    }
    const command = this.sendCommand(
      { type: "update_source", subId: entry.subId, source, params: clone(params) },
      "update_source",
      entry
    );
    await command.deferred.promise;
  }

  async unsubscribe(handle: Subscription): Promise<void> {
    const entry = handle.entry;
    if (handle.status === "closed") return;
    entry.handles.delete(handle);
    handle.close("unsubscribe");
    this.handles.delete(handle.id);
    if (entry.handles.size > 0) return;
    if (!entry.subId) {
      this.closeEntry(entry, "unsubscribe");
      return;
    }
    const command = this.sendCommand(
      { type: "unsubscribe", subId: entry.subId },
      "unsubscribe",
      entry
    );
    await command.deferred.promise;
  }

  auth(token: string): Promise<void> {
    if (this.authState === "authenticating" || this.authState === "deauthenticating") {
      return Promise.reject(new Error("auth already pending"));
    }
    this.authState = "authenticating";
    const requestId = `auth-local-${++this.requestCounter}`;
    const authDeferred = deferred<void>();
    const command: PendingCommand = {
      kind: "auth",
      requestId,
      deferred: authDeferred as unknown as Deferred<unknown>,
      extra: { token }
    };
    command.timer = this.clock.setTimeout(() => {
      if (this.pending.get(requestId) !== command) return;
      this.pending.delete(requestId);
      this.authState = "anonymous";
      authDeferred.reject(
        new RealtimeError({ category: "auth", code: "COMMAND_TIMEOUT", retryable: true })
      );
    }, this.config.commandTimeoutMs);
    this.pending.set(requestId, command);
    this.sendFrame({ type: "auth", token });
    return authDeferred.promise;
  }

  async deauth(): Promise<void> {
    if (this.authState !== "authenticated") {
      throw new RealtimeError({ category: "auth", code: "AUTH_FAILED", message: "not authenticated" });
    }
    this.authState = "deauthenticating";
    const command = this.sendCommand({ type: "unauth" }, "deauth");
    await command.deferred.promise;
    this.authState = "anonymous";
    this.authUserId = null;
    this.authToken = null;
    this.authGeneration += 1;
    for (const subscription of this.systemSubscriptions) subscription.close();
    this.systemSubscriptions.length = 0;
    for (const entry of [...this.entries.values()]) {
      if (entry.rule?.auth === "required" || this.resolveTopicMeta(entry.topic)?.auth === "required") {
        this.closeEntry(entry, "deauth");
      }
    }
  }

  ping(): Promise<{ rttMs: number; serverTimestampMs?: number }> {
    const sentAt = this.clock.now();
    const command = this.sendCommand({ type: "ping" }, "ping");
    command.extra = { sentAt };
    return command.deferred.promise.then((frame) => {
      const message = frame as Frame;
      return {
        rttMs: this.clock.now() - sentAt,
        serverTimestampMs:
          typeof message.serverTimestampMs === "number" ? message.serverTimestampMs : undefined
      };
    });
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.state = "closed";
    this.clock.clearTimeout(this.reconnectTimer);
    for (const entry of [...this.entries.values()]) this.closeEntry(entry, "session-close");
    for (const pending of [...this.pending.values()]) {
      this.clock.clearTimeout(pending.timer);
      pending.deferred.reject(
        new RealtimeError({ category: "lifecycle", code: "SESSION_CLOSED" })
      );
    }
    this.pending.clear();
    for (const unsubscribe of this.transportUnsubscribers) unsubscribe();
    this.transportUnsubscribers = [];
    this.transport?.close(1000, "session close");
  }

  diagnostics(): Diagnostics {
    let queueDepth = 0;
    for (const entry of this.entries.values()) queueDepth += entry.queue.length;
    let active = 0;
    for (const entry of this.entries.values()) if (entry.subId && entry.ready) active += 1;
    let lastResync: ResyncEvent | null = null;
    for (const entry of this.entries.values()) {
      if (entry.lastResync) lastResync = entry.lastResync;
    }
    return {
      state: this.state,
      generation: this.generation,
      protocolVersion: this.protocolVersion,
      protocolFingerprint: this.protocolFingerprint,
      protocolFingerprintAlgorithm: this.protocolFingerprintAlgorithm,
      desiredSubscriptions: this.entries.size,
      activeSubscriptions: active,
      pendingCommands: this.pending.size,
      reconnects: this.reconnects,
      reconnectAttempt: this.reconnectAttempt,
      queueDepth,
      droppedEvents: this.droppedEvents,
      overflowCount: this.overflowCount,
      rejectedWindowFrames: this.rejectedWindowFrames,
      rejectedRows: this.rejectedRows,
      lastPongAtMs: this.lastPongAtMs,
      lastPongRttMs: this.lastPongRttMs,
      lastServerTimestampMs: this.lastServerTimestampMs,
      livenessState: this.livenessState,
      authState: this.authState,
      authUserId: this.authUserId,
      authGeneration: this.authGeneration,
      lastResync
    };
  }

  // ------------------------------------------------------------------
  // transport
  // ------------------------------------------------------------------
  private attachTransport(transport: Transport): void {
    this.transportUnsubscribers.push(
      transport.addEventListener("open", () => {
        this.transportReady = true;
        this.state = "open";
        this.flushOutbound();
      }),
      transport.addEventListener("message", (event) => {
        this.receive(event.data);
      }),
      transport.addEventListener("close", (event) => {
        this.handleTransportClose(event);
      }),
      transport.addEventListener("error", (event) => {
        this.emitProtocol({ type: "malformed", raw: event, error: event.error });
      })
    );
    this.transportReady = transport.readyState === undefined || transport.readyState === 1;
    if (this.transportReady) {
      this.state = "open";
      this.flushOutbound();
    }
  }

  private handleTransportClose(event: TransportCloseEvent): void {
    if (this.closed) return;
    this.transportReady = false;
    this.state = "reconnecting";
    for (const entry of this.entries.values()) {
      entry.ready = false;
      if (entry.bootstrap) {
        entry.bootstrapping = false;
        entry.bootstrapEpoch += 1;
        entry.replay = [];
      }
    }
    this.emitProtocol({ type: "disconnect", code: event.code, reason: event.reason });
    if (this.entries.size === 0 || this.reconnectAttempt >= this.config.maxReconnectAttempts) {
      this.failReconnect();
      return;
    }
    const delay =
      this.config.reconnectDelayMs === 0
        ? 0
        : Math.min(30_000, this.config.reconnectDelayMs * 2 ** this.reconnectAttempt);
    this.reconnectTimer = this.clock.setTimeout(() => {
      this.reconnectTimer = undefined;
      void this.reconnect();
    }, delay);
  }

  /** Test and adapter seam for a transport that closes without a real socket. */
  transportClose(code = 1006, reason = "closed"): void {
    this.handleTransportClose({ type: "close", code, reason });
  }

  private async reconnect(): Promise<void> {
    if (this.closed) return;
    this.reconnectAttempt += 1;
    this.generation += 1;
    this.reconnects += 1;
    this.state = "open";
    this.transportReady = false;
    this.emitProtocol({ type: "reconnect", attempt: this.reconnectAttempt });

    if (this.transportFactory) {
      try {
        const transport = await this.transportFactory();
        this.transport = transport;
        this.attachTransport(transport);
      } catch (error) {
        this.emitProtocol({
          type: "reconnect-failed",
          error: new RealtimeError({
            category: "transport",
            code: "TRANSPORT_CONNECT_FAILED",
            cause: error,
            retryable: true
          })
        });
        this.failReconnect();
        return;
      }
    } else if (this.transport) {
      this.transportReady = this.transport.readyState === undefined || this.transport.readyState === 1;
      if (this.transportReady) this.flushOutbound();
    }

    if (this.tokenProvider) {
      try {
        const token = await this.tokenProvider.getToken({ reason: "reconnect" });
        this.authState = "anonymous";
        if (token) {
          this.authToken = token;
          await this.auth(token);
        }
      } catch (error) {
        this.authState = "anonymous";
        this.emitProtocol({
          type: "reconnect-failed",
          error: new RealtimeError({
            category: "auth",
            code: "AUTH_FAILED",
            cause: error,
            retryable: false
          })
        });
      }
    } else if (this.authToken) {
      this.sendFrame({ type: "auth", token: this.authToken });
    }
    for (const entry of this.entries.values()) {
      if (entry.handles.size === 0) continue;
      entry.ready = false;
      this.sendSubscribe(entry);
    }
    this.emitProtocol({
      type: "reconnected",
      attempt: this.reconnectAttempt,
      generation: this.generation
    });
  }

  private failReconnect(): void {
    this.state = "closed";
    this.emitProtocol({
      type: "reconnect-failed",
      error: new RealtimeError({
        category: "transport",
        code: "TRANSPORT_CLOSED",
        message: "reconnect attempts exhausted"
      })
    });
    for (const pending of [...this.pending.values()]) {
      this.clock.clearTimeout(pending.timer);
      pending.deferred.reject(
        new RealtimeError({ category: "lifecycle", code: "SESSION_CLOSED" })
      );
    }
    this.pending.clear();
    for (const subscription of this.systemSubscriptions) subscription.close();
    this.systemSubscriptions.length = 0;
    for (const entry of [...this.entries.values()]) this.closeEntry(entry, "reconnect");
  }

  private async ensureOpen(): Promise<void> {
    if (this.transport) return;
    try {
      await this.connect();
    } catch (error) {
      this.emitProtocol({
        type: "reconnect-failed",
        error: new RealtimeError({
          category: "transport",
          code: "TRANSPORT_CONNECT_FAILED",
          cause: error
        })
      });
    }
  }

  private sendFrame(frame: Frame): void {
    const serialized = JSON.stringify(frame);
    if (!this.transportReady || !this.transport) {
      this.outbound.push(serialized);
      return;
    }
    try {
      this.transport.send(serialized);
    } catch (error) {
      this.emitProtocol({
        type: "malformed",
        raw: frame,
        error: new RealtimeError({
          category: "transport",
          code: "TRANSPORT_SEND_FAILED",
          cause: error
        })
      });
    }
  }

  private flushOutbound(): void {
    if (!this.transport || !this.transportReady) return;
    const queue = this.outbound;
    this.outbound = [];
    for (const frame of queue) {
      try {
        this.transport.send(frame);
      } catch (error) {
        this.emitProtocol({
          type: "malformed",
          raw: frame,
          error: new RealtimeError({
            category: "transport",
            code: "TRANSPORT_SEND_FAILED",
            cause: error
          })
        });
      }
    }
  }

  // ------------------------------------------------------------------
  // commands
  // ------------------------------------------------------------------
  private sendSubscribe(entry: Entry): void {
    const requestId = this.requestIdFactory("subscribe");
    entry.requestId = requestId;
    entry.pendingRequestId = requestId;
    const command = this.sendCommand(
      { type: "subscribe", topic: entry.topic, params: entry.params },
      "subscribe",
      entry,
      requestId
    );
    if (entry.handles.size === 0) {
      // A reconnect can happen before a handle exists; keep the pending command.
    }
    void command;
  }

  private sendCommand(
    frame: Frame,
    kind: PendingCommand["kind"],
    entry?: Entry,
    requestId = this.requestIdFactory(kind)
  ): PendingCommand {
    const command: PendingCommand = {
      kind,
      requestId,
      entry,
      deferred: deferred<unknown>()
    };
    command.timer = this.clock.setTimeout(() => {
      if (this.pending.get(requestId) !== command) return;
      this.pending.delete(requestId);
      const error = new RealtimeError({
        category: "lifecycle",
        code: "COMMAND_TIMEOUT",
        requestId,
        subId: entry?.subId ?? undefined,
        topic: entry?.topic,
        params: entry?.params,
        retryable: true
      });
      command.deferred.reject(error);
      if (kind === "subscribe" && entry) this.failEntry(entry, error);
      if (kind === "update_params" && entry) {
        if (entry.updating) entry.updating.deferred.reject(error);
        entry.updating = undefined;
      }
    }, this.config.commandTimeoutMs);
    this.pending.set(requestId, command);
    this.sendFrame({ ...frame, requestId });
    return command;
  }

  private resolveCommand(requestId: unknown): PendingCommand | undefined {
    if (typeof requestId !== "string") return undefined;
    const command = this.pending.get(requestId);
    if (!command) return undefined;
    this.pending.delete(requestId);
    this.clock.clearTimeout(command.timer);
    return command;
  }

  private failEntry(entry: Entry, error: RealtimeError): void {
    entry.error = error;
    entry.pendingRequestId = null;
    for (const handle of entry.handles) handle.rejectReady(error);
    this.clock.clearTimeout(entry.flushTimer);
    entry.flushTimer = undefined;
  }

  private closeEntry(entry: Entry, reason: string): void {
    this.clock.clearTimeout(entry.flushTimer);
    entry.flushTimer = undefined;
    for (const handle of entry.handles) handle.close(reason);
    entry.handles.clear();
    this.entries.delete(entry.key);
  }

  // ------------------------------------------------------------------
  // receive
  // ------------------------------------------------------------------
  receive(data: unknown): void {
    if (this.closed) return;
    const frameBytes =
      typeof data === "string" ? utf8Bytes(data) : estimateJsonBytes(data);
    if (frameBytes > this.config.maxFrameBytes) {
      this.emitProtocol({
        type: "frame-too-large",
        bytes: frameBytes,
        limit: this.config.maxFrameBytes
      });
      return;
    }
    let frame: Frame;
    try {
      const parsed = typeof data === "string" ? JSON.parse(data) : data;
      if (!isPlainObject(parsed)) throw new Error("frame is not an object");
      frame = parsed;
    } catch (error) {
      this.emitProtocol({
        type: "malformed",
        raw: data,
        error: new RealtimeError({
          category: "protocol",
          code: "PROTOCOL_MALFORMED_FRAME",
          cause: error
        })
      });
      return;
    }
    if (exceedsDepth(frame, this.config.maxJsonDepth)) {
      this.emitProtocol({
        type: "frame-too-deep",
        depth: this.config.maxJsonDepth + 1,
        limit: this.config.maxJsonDepth
      });
      return;
    }
    if (typeof frame.message === "string") frame.message = frame.message;

    const type = frame.type;
    if (typeof type !== "string") {
      if (typeof frame.topic === "string") this.onBroadcast(frame);
      else this.emitProtocol({ type: "unknown-control", frame: frame });
      return;
    }

    switch (type) {
      case "subscribed":
        this.onSubscribed(frame);
        return;
      case "unsubscribed":
        this.onUnsubscribed(frame);
        return;
      case "params_updated":
        this.onParamsUpdated(frame);
        return;
      case "source_updated":
        this.onSourceUpdated(frame);
        return;
      case "auth_success":
        this.onAuthSuccess(frame);
        return;
      case "auth_error":
        this.onAuthError(frame);
        return;
      case "unauth_success":
        this.onUnauthSuccess(frame);
        return;
      case "pong":
        this.onPong(frame);
        return;
      case "error":
        this.onError(frame);
        return;
      default:
        if (typeof frame.topic === "string") {
          this.onBroadcast({ ...frame, event: frame.event ?? type });
        } else {
          this.emitProtocol({ type: "unknown-control", frame: frame });
        }
    }
  }

  private onSubscribed(frame: Frame): void {
    const command = this.resolveCommand(frame.requestId);
    if (command && command.kind === "subscribe" && command.entry) {
      const entry = command.entry;
      if (typeof frame.subId !== "string") {
        const error = new RealtimeError({
          category: "protocol",
          code: "PROTOCOL_MALFORMED_FRAME",
          message: "subscribed control is missing subId"
        });
        command.deferred.reject(error);
        this.failEntry(entry, error);
        return;
      }
      entry.subId = frame.subId;
      entry.windows = normalizeWindows(frame.windows);
      entry.routingTopics = collectTopics(frame);
      entry.ready = true;
      entry.pendingRequestId = null;
      entry.error = null;
      entry.generation = this.generation;
      if (entry.bootstrap) {
        this.startBootstrap(entry, this.reconnectAttempt > 0 ? "reconnect" : "initial");
      } else {
        for (const handle of entry.handles) {
          handle.requestId = entry.requestId;
          handle.subId = entry.subId;
          handle.resolveReady();
        }
      }
      command.deferred.resolve(frame);
      if (!entry.bootstrap && this.reconnectAttempt > 0 && entry.rule) {
        const resetOn = entry.rule.resync.resetOn ?? [];
        if (resetOn.includes("reconnect")) {
          this.startResync(entry, "reconnect");
        }
      }
      const allReady = [...this.entries.values()].every(
        (candidate) =>
          candidate.handles.size === 0 ||
          (candidate.ready &&
            !candidate.bootstrapping &&
            (!candidate.bootstrap || candidate.bootstrapped))
      );
      if (allReady) this.reconnectAttempt = 0;
      return;
    }

    const topic = frame.topic;
    if (typeof topic === "string" && this.resolveTopicMeta(topic)?.authOwned) {
      if (typeof frame.subId === "string" && !this.systemSubscriptions.some((sub) => sub.subId === frame.subId)) {
        const subscription = new SystemSubscription(
          topic,
          frame.subId,
          collectTopics(frame),
          normalizeWindows(frame.windows)
        );
        this.systemSubscriptions.push(subscription);
        this.emitProtocol({ type: "system-subscription", topic, subId: frame.subId });
        for (const handler of this.systemHandlers) handler(subscription);
      }
      return;
    }

    this.emitProtocol({ type: "unmatched-request-id", frame });
  }

  private onUnsubscribed(frame: Frame): void {
    const command = this.resolveCommand(frame.requestId);
    if (!command || command.kind !== "unsubscribe" || !command.entry) {
      this.emitProtocol({ type: "unmatched-request-id", frame });
      return;
    }
    this.closeEntry(command.entry, "unsubscribe");
    command.deferred.resolve(frame);
  }

  private onParamsUpdated(frame: Frame): void {
    const command = this.resolveCommand(frame.requestId);
    if (!command || command.kind !== "update_params" || !command.entry) {
      this.emitProtocol({ type: "unmatched-request-id", frame });
      return;
    }
    const entry = command.entry;
    entry.windows = normalizeWindows(frame.windows);
    const updating = entry.updating;
    entry.updating = undefined;
    if (updating) {
      for (const buffered of updating.buffer) {
        if (this.acceptsFrame(entry, buffered)) this.enqueueOrDeliver(entry, buffered);
      }
      updating.buffer.length = 0;
      updating.deferred.resolve();
    }
    command.deferred.resolve(frame);
  }

  private onSourceUpdated(frame: Frame): void {
    const command = this.resolveCommand(frame.requestId);
    if (!command || command.kind !== "update_source" || !command.entry) {
      this.emitProtocol({ type: "unmatched-request-id", frame });
      return;
    }
    const entry = command.entry;
    const source = typeof frame.source === "string" ? frame.source : "unknown";
    entry.sourceStates[source] = clone(frame.state);
    this.emitProtocol({ type: "source-updated", topic: entry.topic, source, state: frame.state });
    command.deferred.resolve(frame);
  }

  private onAuthSuccess(frame: Frame): void {
    const authEntry = [...this.pending.entries()].find(([, item]) => item.kind === "auth");
    const previousUserId = this.authUserId;
    if (authEntry) {
      const [key, command] = authEntry;
      this.pending.delete(key);
      this.clock.clearTimeout(command.timer);
      this.authToken = (command.extra?.token as string | undefined) ?? this.authToken;
      command.deferred.resolve(frame);
    }
    this.authState = "authenticated";
    this.authUserId = typeof frame.userId === "string" ? frame.userId : null;
    this.authGeneration += 1;
    if (previousUserId !== null && previousUserId !== this.authUserId) {
      this.emitProtocol({ type: "auth-changed", previousUserId, userId: this.authUserId });
      for (const entry of [...this.entries.values()]) {
        if (!entry.rule?.resync.resetOn?.includes("auth")) continue;
        if (entry.bootstrap) this.startBootstrap(entry, "auth");
        else this.startResync(entry, "auth");
      }
    }
  }

  private onAuthError(frame: Frame): void {
    const authEntry = [...this.pending.entries()].find(([, item]) => item.kind === "auth");
    if (authEntry) {
      const [key, command] = authEntry;
      this.pending.delete(key);
      this.clock.clearTimeout(command.timer);
      command.deferred.reject(
        new RealtimeError({
          category: "auth",
          code: "AUTH_FAILED",
          message: typeof frame.message === "string" ? frame.message : "auth failed"
        })
      );
    }
    this.authState = "anonymous";
    this.authUserId = null;
  }

  private onUnauthSuccess(frame: Frame): void {
    const command = this.resolveCommand(frame.requestId);
    if (command && command.kind === "deauth") command.deferred.resolve(frame);
    this.authState = "anonymous";
    this.authUserId = null;
    this.authToken = null;
    this.authGeneration += 1;
    for (const subscription of this.systemSubscriptions) subscription.close();
    this.systemSubscriptions.length = 0;
    for (const entry of [...this.entries.values()]) {
      if (entry.rule?.auth === "required" || this.resolveTopicMeta(entry.topic)?.auth === "required") {
        this.closeEntry(entry, "deauth");
      }
    }
  }

  private onPong(frame: Frame): void {
    const command = this.resolveCommand(frame.requestId);
    if (!command || command.kind !== "ping") return;
    this.lastPongAtMs = this.clock.now();
    this.lastPongRttMs = this.lastPongAtMs - (command.extra?.sentAt as number | undefined ?? this.lastPongAtMs);
    if (typeof frame.serverTimestampMs === "number") {
      this.lastServerTimestampMs = frame.serverTimestampMs;
    }
    this.livenessState = "ok";
    command.deferred.resolve(frame);
  }

  private onError(frame: Frame): void {
    const command = this.resolveCommand(frame.requestId);
    if (command) {
      const error = new RealtimeError({
        category: command.kind === "subscribe" ? "subscription" : "lifecycle",
        code: mapReason(typeof frame.reason === "string" ? frame.reason : undefined),
        message: typeof frame.message === "string" ? frame.message : undefined,
        requestId: command.requestId,
        subId: command.entry?.subId ?? undefined,
        topic: command.entry?.topic,
        params: command.entry?.params,
        reason: typeof frame.reason === "string" ? frame.reason : undefined,
        retryable: isCursorReason(typeof frame.reason === "string" ? frame.reason : undefined)
      });
      command.deferred.reject(error);
      if (command.kind === "subscribe" && command.entry) this.failEntry(command.entry, error);
      if (command.kind === "update_params" && command.entry) {
        if (command.entry.updating) command.entry.updating.deferred.reject(error);
        command.entry.updating = undefined;
      }
      return;
    }

    const topic = frame.topic;
    if (typeof topic === "string") {
      const entry = this.findEntry(topic, frame.params);
      if (entry) {
        const error = new RealtimeError({
          category: "subscription",
          code: mapReason(typeof frame.reason === "string" ? frame.reason : undefined),
          message: typeof frame.message === "string" ? frame.message : undefined,
          topic,
          params: frame.params,
          reason: typeof frame.reason === "string" ? frame.reason : undefined,
          retryable: isCursorReason(typeof frame.reason === "string" ? frame.reason : undefined)
        });
        entry.error = error;
        this.emitProtocol({ type: "subscription-error", topic, error });
        if (isCursorReason(error.reason) && entry.rule?.resync.resetOn?.includes("cursor-error")) {
          this.startResync(entry, "cursor-error");
        }
        return;
      }
    }
    this.emitProtocol({ type: "unknown-control", frame: frame });
  }

  private findEntry(topic: string, params: unknown): Entry | undefined {
    const target = canonicalJson(params ?? {});
    for (const entry of this.entries.values()) {
      if (entry.topic === topic && canonicalJson(entry.params) === target) return entry;
    }
    return undefined;
  }

  // ------------------------------------------------------------------
  // routing and delivery
  // ------------------------------------------------------------------
  private onBroadcast(frame: Frame): void {
    const topic = frame.topic;
    if (typeof topic !== "string") return;
    const frameWindowId = windowIdOf(frame);
    const frameEndCursor = endCursorOf(frame);
    const systemDelivered = this.deliverToSystemSubscriptions(
      frame,
      topic,
      frameWindowId,
      frameEndCursor
    );
    const candidates: Entry[] = [];
    for (const entry of this.entries.values()) {
      const topicMatch = entry.routingTopics.has(topic);
      const windowMatch =
        frameWindowId !== undefined &&
        Object.values(entry.windows).some((window) => window.windowId === frameWindowId);
      if (topicMatch || windowMatch) candidates.push(entry);
    }
    if (candidates.length === 0) {
      if (!systemDelivered) {
        this.emitProtocol({ type: "unknown-topic", topic, frame });
      }
      return;
    }

    let accepted = false;
    for (const entry of candidates) {
      if (!this.acceptsFrame(entry, frame)) continue;
      accepted = true;
      if (entry.updating) {
        entry.updating.buffer.push(frame);
        continue;
      }
      if (entry.resyncing || entry.bootstrapping) {
        entry.replay.push(frame);
        if (entry.awaitingSnapshot && this.isSnapshotEvent(entry, frame)) {
          this.completeSnapshotResync(entry, frame);
        }
        continue;
      }
      this.enqueueOrDeliver(entry, frame);
    }
    if (!accepted) {
      this.rejectedWindowFrames += 1;
      this.emitProtocol({
        type: "window-mismatch",
        topic,
        windowId: frameWindowId,
        endCursor: frameEndCursor
      });
    }
  }

  private deliverToSystemSubscriptions(
    frame: Frame,
    topic: string,
    frameWindowId: string | undefined,
    frameEndCursor: string | undefined
  ): boolean {
    let delivered = false;
    for (const subscription of this.systemSubscriptions) {
      if (!subscription.routingTopics.has(topic)) continue;
      if (frameWindowId !== undefined) {
        const windows = Object.values(subscription.windows);
        if (windows.length > 0) {
          const window = windows.find((candidate) => candidate.windowId === frameWindowId);
          if (!window) continue;
          if (frameEndCursor && window.endCursor && frameEndCursor !== window.endCursor) continue;
        }
      }
      delivered = true;
      subscription.emit({
        topic,
        event: typeof frame.event === "string" ? frame.event : undefined,
        eventType: typeof frame.eventType === "string" ? frame.eventType : undefined,
        data: frame.data,
        meta: frame.meta,
        raw: frame
      });
    }
    return delivered;
  }

  private acceptsFrame(entry: Entry, frame: Frame): boolean {
    const topic = frame.topic;
    if (typeof topic !== "string") return false;
    const frameWindowId = windowIdOf(frame);
    const frameEndCursor = endCursorOf(frame);
    const topicMatch = entry.routingTopics.has(topic);
    if (!topicMatch) {
      if (frameWindowId === undefined) return false;
      const window = Object.values(entry.windows).find(
        (candidate) => candidate.windowId === frameWindowId
      );
      if (!window) return false;
      if (frameEndCursor && window.endCursor && frameEndCursor !== window.endCursor) return false;
      return true;
    }
    if (frameWindowId === undefined) return true;
    const windows = Object.values(entry.windows);
    if (windows.length === 0) return true;
    const window = windows.find((candidate) => candidate.windowId === frameWindowId);
    if (!window) return false;
    if (frameEndCursor && window.endCursor && frameEndCursor !== window.endCursor) return false;
    return true;
  }

  private enqueueOrDeliver(entry: Entry, frame: Frame): void {
    const kind = deliveryKind(entry.rule, typeof frame.event === "string" ? frame.event : undefined);
    const windowMs = entry.rule?.delivery.batchWindowMs ?? this.config.batchWindowMs;
    if (kind === "immediate" || windowMs === 0) {
      const event = this.applyEvent(entry, frame);
      this.deliverBatch(entry, [event]);
      return;
    }

    const key = kind === "snapshot" ? snapshotKey(entry.rule, frame) : undefined;
    if (kind === "snapshot" && key) {
      const existing = entry.queue.findIndex(
        (item) => item.kind === "snapshot" && item.snapshotKey === key
      );
      if (existing >= 0) {
        entry.queue[existing] = { frame, kind, snapshotKey: key };
        return;
      }
    }

    const max = entry.rule?.delivery.maxQueuedEvents ?? this.config.maxQueuedEvents;
    if (entry.queue.length >= max) {
      const policy = entry.rule?.delivery.overflow ?? "drop-oldest";
      if (policy === "resync") {
        this.droppedEvents += entry.queue.length;
        this.overflowCount += 1;
        entry.queue.length = 0;
        this.emitProtocol({ type: "overflow", topic: entry.topic, dropped: 0, policy });
        this.startResync(entry, "overflow");
        return;
      }
      if (policy === "drop-newest") {
        this.droppedEvents += 1;
        this.overflowCount += 1;
        this.emitProtocol({ type: "overflow", topic: entry.topic, dropped: 1, policy });
        return;
      }
      entry.queue.shift();
      this.droppedEvents += 1;
      this.overflowCount += 1;
      this.emitProtocol({ type: "overflow", topic: entry.topic, dropped: 1, policy });
    }

    entry.queue.push({ frame, kind: kind === "snapshot" ? "snapshot" : "ordered", snapshotKey: key });
    if (!entry.flushTimer) {
      entry.flushTimer = this.clock.setTimeout(() => {
        entry.flushTimer = undefined;
        this.flushEntry(entry);
      }, windowMs);
    }
  }

  private flushEntry(entry: Entry): void {
    this.clock.clearTimeout(entry.flushTimer);
    entry.flushTimer = undefined;
    const queue = entry.queue;
    entry.queue = [];
    if (queue.length === 0) return;
    const events: RealtimeEvent[] = [];
    for (const item of queue) events.push(this.applyEvent(entry, item.frame));
    this.deliverBatch(entry, events);
  }

  flushAll(): void {
    for (const entry of this.entries.values()) this.flushEntry(entry);
  }

  private applyEvent(entry: Entry, frame: Frame): RealtimeEvent {
    const application = applyRuleEvent(entry.state, entry.rule, frame);
    entry.state = application.state;
    if (application.rejected > 0) {
      this.rejectedRows += application.rejected;
      this.emitProtocol({
        type: "subscription-error",
        topic: entry.topic,
        error: new RealtimeError({
          category: "state",
          code: "STATE_INVALID",
          message: `${application.rejected} rows rejected`,
          topic: entry.topic
        })
      });
    }
    return {
      topic: typeof frame.topic === "string" ? frame.topic : undefined,
      event: typeof frame.event === "string" ? frame.event : undefined,
      eventType: typeof frame.eventType === "string" ? frame.eventType : undefined,
      data: frame.data,
      meta: frame.meta,
      raw: frame
    };
  }

  private deliverBatch(entry: Entry, events: RealtimeEvent[]): void {
    if (events.length === 0) return;
    const batch: RealtimeBatch = { events, state: clone(entry.state) };
    for (const handle of entry.handles) {
      for (const event of events) handle.emitEvent(event);
      handle.emitBatch(batch);
    }
  }

  // ------------------------------------------------------------------
  // resync
  // ------------------------------------------------------------------
  private isSnapshotEvent(entry: Entry, frame: Frame): boolean {
    if (!entry.rule) return false;
    if (deliveryKind(entry.rule, typeof frame.event === "string" ? frame.event : undefined) === "snapshot") {
      return true;
    }
    return entry.rule.events.some(
      (operation) => operation.event === frame.event && operation.op === "replace"
    );
  }

  private startBootstrap(entry: Entry, reason: BootstrapReason): void {
    const config = entry.bootstrap;
    if (!config) return;
    if (entry.bootstrapping) return;
    entry.bootstrapping = true;
    entry.bootstrapEpoch += 1;
    const epoch = entry.bootstrapEpoch;
    entry.replay = [];
    const operationId = config.operationId ?? entry.rule?.resync.operationId;
    const params = config.snapshotParams
      ? clone(config.snapshotParams)
      : this.deriveParams(entry);
    this.lastSnapshotRequest = { operationId, params, topic: entry.topic };
    const retries = config.retries ?? entry.rule?.resync.retry ?? 1;
    const attempt = (retry: number): void => {
      let result: unknown;
      try {
        result = config.fetch(operationId, clone(params), {
          topic: entry.topic,
          subId: entry.subId ?? undefined,
          keyParams: clone(entry.keyParams),
          reason
        });
      } catch (error) {
        if (retry < retries) {
          attempt(retry + 1);
          return;
        }
        this.failBootstrap(entry, epoch, reason, error);
        return;
      }
      Promise.resolve(result)
        .then((snapshot) =>
          this.completeBootstrap(entry, epoch, reason, operationId, snapshot)
        )
        .catch((error) => {
          if (retry < retries) {
            attempt(retry + 1);
            return;
          }
          this.failBootstrap(entry, epoch, reason, error);
        });
    };
    attempt(0);
  }

  private completeBootstrap(
    entry: Entry,
    epoch: number,
    reason: BootstrapReason,
    operationId: string | undefined,
    snapshot: unknown
  ): void {
    if (this.closed || this.entries.get(entry.key) !== entry) return;
    if (!entry.bootstrapping || entry.bootstrapEpoch !== epoch) return;
    entry.state = seedRuleState(entry.rule, snapshot, entry.bootstrap?.select);
    const replay = entry.replay;
    entry.replay = [];
    for (const frame of replay) {
      const event = this.applyEvent(entry, frame);
      this.deliverBatch(entry, [event]);
    }
    entry.bootstrapping = false;
    entry.bootstrapped = true;
    this.emitProtocol({
      type: "bootstrap",
      topic: entry.topic,
      operationId,
      reason,
      replayed: replay.length
    });
    for (const handle of entry.handles) handle.resolveReady();
    const allReady = [...this.entries.values()].every(
      (candidate) =>
        candidate.handles.size === 0 ||
        (candidate.ready &&
          !candidate.bootstrapping &&
          (!candidate.bootstrap || candidate.bootstrapped))
    );
    if (allReady) this.reconnectAttempt = 0;
  }

  private failBootstrap(
    entry: Entry,
    epoch: number,
    reason: BootstrapReason,
    cause: unknown
  ): void {
    if (this.closed || this.entries.get(entry.key) !== entry) return;
    if (!entry.bootstrapping || entry.bootstrapEpoch !== epoch) return;
    const replay = entry.replay;
    entry.replay = [];
    entry.bootstrapping = false;
    for (const frame of replay) {
      const event = this.applyEvent(entry, frame);
      this.deliverBatch(entry, [event]);
    }
    const error = new RealtimeError({
      category: "resync",
      code: "SNAPSHOT_FAILED",
      message: "initial snapshot fetch failed",
      cause,
      topic: entry.topic
    });
    this.emitProtocol({ type: "bootstrap-failed", topic: entry.topic, reason, error });
    if (!entry.bootstrapped) this.failEntry(entry, error);
  }

  private startResync(entry: Entry, reason: ResyncReason): void {
    if (!entry.rule || entry.resyncing || entry.bootstrapping) return;
    const strategy = entry.rule.resync.strategy;
    entry.resyncing = true;
    entry.awaitingSnapshot = false;
    entry.resyncReason = reason;
    entry.replay = [];
    if (strategy === "none" || strategy === "resubscribe" || strategy === "reset-only") {
      if (strategy === "reset-only") entry.state = emptyState(entry.rule.state.kind);
      entry.resyncing = false;
      this.finishResync(entry, reason, strategy, 0, 0);
      return;
    }
    if (strategy === "snapshot-then-replay") {
      entry.awaitingSnapshot = true;
      return;
    }
    const params = this.deriveParams(entry);
    const operationId = entry.rule.resync.operationId;
    this.lastSnapshotRequest = { operationId, params, topic: entry.topic };
    if (!this.snapshotProvider) {
      entry.resyncing = false;
      this.emitProtocol({
        type: "resync-failed",
        topic: entry.topic,
        error: new RealtimeError({
          category: "resync",
          code: "SNAPSHOT_FAILED",
          message: "no snapshot provider configured"
        })
      });
      return;
    }
    const attempt = (retries = 0): void => {
      let snapshotPromise: Promise<unknown>;
      try {
        snapshotPromise = Promise.resolve(
          this.snapshotProvider!(operationId, params, {
            topic: entry.topic,
            subId: entry.subId ?? undefined,
            keyParams: clone(entry.keyParams),
            reason
          })
        );
      } catch (error) {
        if (retries < (entry.rule?.resync.retry ?? 1)) {
          attempt(retries + 1);
          return;
        }
        entry.resyncing = false;
        this.emitProtocol({
          type: "resync-failed",
          topic: entry.topic,
          error: new RealtimeError({
            category: "resync",
            code: "SNAPSHOT_FAILED",
            cause: error,
            topic: entry.topic
          })
        });
        return;
      }
      snapshotPromise
        .then((snapshot) => {
          if (!entry.rule) return;
          entry.state = seedRuleState(entry.rule, snapshot);
          const replay = entry.replay;
          entry.replay = [];
          for (const frame of replay) {
            const event = this.applyEvent(entry, frame);
            this.deliverBatch(entry, [event]);
          }
          entry.resyncing = false;
          entry.awaitingSnapshot = false;
          this.finishResync(entry, reason, strategy, replay.length, 0);
        })
        .catch((error) => {
          if (retries < (entry.rule?.resync.retry ?? 1)) {
            attempt(retries + 1);
            return;
          }
          entry.resyncing = false;
          this.emitProtocol({
            type: "resync-failed",
            topic: entry.topic,
            error: new RealtimeError({
              category: "resync",
              code: "SNAPSHOT_FAILED",
              cause: error,
              topic: entry.topic
            })
          });
        });
    };
    attempt();
  }

  private completeSnapshotResync(entry: Entry, frame: Frame): void {
    if (!entry.rule) return;
    const event = this.applyEvent(entry, frame);
    this.deliverBatch(entry, [event]);
    const replay = entry.replay.filter((item) => item !== frame);
    entry.replay = [];
    for (const item of replay) {
      const replayed = this.applyEvent(entry, item);
      this.deliverBatch(entry, [replayed]);
    }
    entry.resyncing = false;
    entry.awaitingSnapshot = false;
    this.finishResync(entry, entry.resyncReason ?? "reconnect", entry.rule.resync.strategy, replay.length, 0);
  }

  private finishResync(
    entry: Entry,
    reason: ResyncReason,
    strategy: string,
    replayed: number,
    dropped: number
  ): void {
    const event: ResyncEvent = {
      type: "resync",
      topic: entry.topic,
      reason,
      strategy,
      replayed,
      dropped
    };
    entry.lastResync = event;
    entry.resyncReason = undefined;
    this.emitProtocol(event);
    for (const handle of entry.handles) handle.emitResync(event);
  }

  private deriveParams(entry: Entry): Record<string, unknown> {
    const params = clone(entry.params);
    const paramsFrom = entry.rule?.resync.paramsFrom ?? {};
    for (const [name, source] of Object.entries(paramsFrom)) {
      if (typeof source !== "string") continue;
      if (source.startsWith("state.")) {
        params[name] = clone(getPathLocal(entry.state, source.slice(6)));
      } else if (source.startsWith("params.")) {
        params[name] = clone(params[source.slice(7)]);
      } else {
        params[name] = clone(source);
      }
    }
    return params;
  }

  private resolveTopicMeta(topic: string): TopicMetadata | undefined {
    if (!this.topics) return undefined;
    if (typeof this.topics === "function") return this.topics(topic);
    const exact = this.topics[topic];
    if (exact) return exact;
    for (const [template, meta] of Object.entries(this.topics)) {
      if (template.includes(":") && template.split(":").length === topic.split(":").length) {
        const parts = template.split(":");
        const topicParts = topic.split(":");
        if (parts.every((part, index) => part === "*" || part.startsWith("{") || part === topicParts[index])) {
          return meta;
        }
      }
    }
    return undefined;
  }

  private emitProtocol(event: ProtocolEvent): void {
    this.protocolEvents.push(event);
    for (const handler of this.protocolHandlers) handler(event);
    for (const handler of this.diagnosticsHandlers) handler(this.diagnostics());
  }
}

function getPathLocal(root: unknown, path: string): unknown {
  if (!root || !path) return undefined;
  let current: unknown = root;
  for (const part of path.split(".")) {
    if (!isPlainObject(current)) return undefined;
    current = current[part];
  }
  return current;
}
