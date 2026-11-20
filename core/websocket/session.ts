import type { CloseEvent, ErrorEvent } from "./events.js";

export type WebSocketSessionMessage = Record<string, unknown>;

export type WebSocketSessionRequestIdFactory = () => string;

export interface WebSocketSessionTransport {
    readyState?: number;
    send(data: string): void;
    close(code?: number, reason?: string): void;
    addEventListener(type: "message", listener: (event: { data: unknown }) => void): void;
    addEventListener(type: "close", listener: (event: CloseEvent) => void): void;
    addEventListener(type: "error", listener: (event: ErrorEvent | Error) => void): void;
    addEventListener(type: "open", listener: () => void): void;
    removeEventListener(type: "message", listener: (event: { data: unknown }) => void): void;
    removeEventListener(type: "close", listener: (event: CloseEvent) => void): void;
    removeEventListener(type: "error", listener: (event: ErrorEvent | Error) => void): void;
    removeEventListener(type: "open", listener: () => void): void;
}

export type WebSocketSessionTransportFactory = () => WebSocketSessionTransport | Promise<WebSocketSessionTransport>;

export interface WebSocketTopicMetadata {
    authRequired?: boolean;
    autoSubscribedBy?: "auth";
}

export type WebSocketTopicMetadataResolver = (topic: string, params?: unknown) => WebSocketTopicMetadata | undefined;

export type SubscriptionCloseReason =
    | { type: "unsubscribe"; subId: string }
    | { type: "deauth"; subId: string }
    | { type: "session-close"; code?: number; reason?: string }
    | { type: "transport-close"; event: CloseEvent }
    | { type: "reconnect" }
    | { type: "error"; error: Error };

export type WebSocketProtocolEvent =
    | { type: "malformed"; raw: unknown; error: Error }
    | { type: "unmatched-control"; message: WebSocketSessionMessage }
    | { type: "unknown"; message: WebSocketSessionMessage }
    | { type: "transport-error"; error: Error }
    | { type: "transport-close"; event: CloseEvent }
    | { type: "reconnect"; attempt: number }
    | { type: "reconnected"; attempt: number }
    | { type: "reconnect-failed"; error: Error };

export type WebSocketParserEvent = { type: "parser-error"; raw: WebSocketSessionMessage; error: Error };

export interface TopicSubscription<TMessage = unknown> {
    readonly topic: string;
    readonly params?: unknown;
    readonly subId: string;
    onMessage(callback: (message: TMessage) => void): () => void;
    onOverflow(callback: (dropped: number) => void): () => void;
    onClose(callback: (reason: SubscriptionCloseReason) => void): () => void;
    unsubscribe(options?: WebSocketSession.CommandOptions): Promise<void>;
    [Symbol.asyncIterator](): AsyncIterableIterator<TMessage>;
}

interface PendingCommand {
    kind: "subscribe" | "unsubscribe" | "deauth";
    resolve: (message: WebSocketSessionMessage) => void;
    reject: (error: Error) => void;
    timeout: ReturnType<typeof setTimeout>;
}

interface BackendSubscription {
    key: string;
    topic: string;
    params?: unknown;
    subId: string;
    refCount: number;
    handles: Set<TopicSubscriptionImpl<any>>;
    authOwned: boolean;
    routingTopics: Set<string>;
    windowIds: Set<string>;
}

export declare namespace WebSocketSession {
    export interface Args {
        transportFactory: WebSocketSessionTransportFactory;
        requestIdFactory?: WebSocketSessionRequestIdFactory;
        topicMetadata?: WebSocketTopicMetadataResolver | Record<string, WebSocketTopicMetadata>;
        commandTimeoutMs?: number;
        subscriptionQueueSize?: number;
    }

    export interface SubscribeRequest {
        topic: string;
        params?: unknown;
    }

    export interface CommandOptions {
        timeoutMs?: number;
    }
}

const DEFAULT_COMMAND_TIMEOUT_MS = 30_000;

export class WebSocketSession {
    private readonly transportFactory: WebSocketSessionTransportFactory;
    private readonly requestIdFactory: WebSocketSessionRequestIdFactory;
    private readonly commandTimeoutMs: number;
    private readonly subscriptionQueueSize: number;
    private readonly resolveTopicMetadata: WebSocketTopicMetadataResolver;
    private readonly pendingCommands = new Map<string, PendingCommand>();
    private readonly subscriptionsByKey = new Map<string, BackendSubscription>();
    private readonly subscriptionsBySubId = new Map<string, BackendSubscription>();
    private readonly authOwnedHandles = new Map<string, TopicSubscriptionImpl<any>>();
    private readonly pendingSubscribesByKey = new Map<string, Promise<BackendSubscription>>();
    private readonly protocolCallbacks = new Set<(event: WebSocketProtocolEvent) => void>();
    private readonly parserCallbacks = new Set<(event: WebSocketParserEvent) => void>();
    private readonly closeCallbacks = new Set<(reason: SubscriptionCloseReason) => void>();
    private transport: WebSocketSessionTransport | undefined;
    private requestCounter = 0;
    private authState: "anonymous" | "authenticating" | "authenticated" | "deauthenticating" = "anonymous";
    private authUserId: string | undefined;
    private authToken: string | undefined;
    private closing = false;
    private reconnectPromise: Promise<void> | undefined;
    private reconnectAttempts = 0;
    private authOperation:
        | {
              resolve: () => void;
              reject: (error: Error) => void;
              timeout: ReturnType<typeof setTimeout>;
          }
        | undefined;

    constructor({
        transportFactory,
        requestIdFactory,
        topicMetadata,
        commandTimeoutMs,
        subscriptionQueueSize,
    }: WebSocketSession.Args) {
        this.transportFactory = transportFactory;
        this.requestIdFactory =
            requestIdFactory ??
            (() => {
                this.requestCounter += 1;
                return `ws-${Date.now()}-${this.requestCounter}`;
            });
        this.commandTimeoutMs = commandTimeoutMs ?? DEFAULT_COMMAND_TIMEOUT_MS;
        this.subscriptionQueueSize = subscriptionQueueSize ?? 1000;
        this.resolveTopicMetadata =
            typeof topicMetadata === "function"
                ? topicMetadata
                : (topic) => (topicMetadata == null ? undefined : topicMetadata[topic]);
    }

    public onProtocolEvent(callback: (event: WebSocketProtocolEvent) => void): () => void {
        this.protocolCallbacks.add(callback);
        return () => {
            this.protocolCallbacks.delete(callback);
        };
    }

    public onParserEvent(callback: (event: WebSocketParserEvent) => void): () => void {
        this.parserCallbacks.add(callback);
        return () => {
            this.parserCallbacks.delete(callback);
        };
    }

    public get systemSubscriptions(): readonly TopicSubscription<any>[] {
        return Array.from(this.authOwnedHandles.values());
    }

    public onClose(callback: (reason: SubscriptionCloseReason) => void): () => void {
        this.closeCallbacks.add(callback);
        return () => {
            this.closeCallbacks.delete(callback);
        };
    }

    public async auth(token: string, options: WebSocketSession.CommandOptions = {}): Promise<void> {
        if (this.authOperation != null) {
            throw new Error("A WebSocket auth operation is already pending.");
        }
        const transport = await this.getTransport();
        const timeout = this.createTimeout(options.timeoutMs, () => {
            this.authOperation = undefined;
            this.authState = "anonymous";
            rejectAuth(new Error("Timed out waiting for WebSocket auth response."));
        });
        let rejectAuth: (error: Error) => void = () => undefined;
        const promise = new Promise<void>((resolve, reject) => {
            rejectAuth = reject;
            this.authOperation = { resolve, reject, timeout };
        });
        this.authState = "authenticating";
        this.authToken = token;
        transport.send(JSON.stringify({ type: "auth", token }));
        return promise;
    }

    public async deauth(options: WebSocketSession.CommandOptions = {}): Promise<void> {
        if (this.authOperation != null || this.authState === "deauthenticating") {
            throw new Error("A WebSocket auth operation is already pending.");
        }
        const requestId = this.requestIdFactory();
        this.authState = "deauthenticating";
        const responsePromise = this.waitForCommand("deauth", requestId, options.timeoutMs);
        await this.sendJson({ type: "unauth", requestId });
        await responsePromise;
        this.authState = "anonymous";
        this.authUserId = undefined;
        this.authToken = undefined;
        this.closeAuthOwnedSubscriptions();
    }

    public async subscribe<TMessage = unknown>(
        request: WebSocketSession.SubscribeRequest,
        options: WebSocketSession.CommandOptions = {},
    ): Promise<TopicSubscription<TMessage>> {
        const metadata = this.resolveTopicMetadata(request.topic, request.params);
        if (metadata?.authRequired === true && this.authState !== "authenticated") {
            throw new Error(`Topic ${request.topic} requires an authenticated WebSocket session.`);
        }

        const key = getWebSocketSubscriptionKey(request.topic, request.params);
        const existing = this.subscriptionsByKey.get(key);
        if (existing != null) {
            existing.refCount += 1;
            return this.createLogicalHandle<TMessage>(existing);
        }

        let pending = this.pendingSubscribesByKey.get(key);
        if (pending == null) {
            pending = this.openBackendSubscription(request, key, metadata, options);
            this.pendingSubscribesByKey.set(key, pending);
        }

        const backend = await pending;
        backend.refCount += 1;
        return this.createLogicalHandle<TMessage>(backend);
    }

    public async close(code = 1000, reason?: string): Promise<void> {
        this.closing = true;
        const closeReason: SubscriptionCloseReason = { type: "session-close", code, reason };
        const transport = this.transport;
        this.rejectPendingCommands(new Error("WebSocket session closed before lifecycle command completed."));
        this.pendingSubscribesByKey.clear();
        this.rejectAuthOperation(new Error("WebSocket session closed before auth completed."));
        this.closeAllSubscriptions(closeReason);
        this.closeCallbacks.forEach((callback) => callback(closeReason));
        if (transport != null) {
            this.detachTransport(transport);
            transport.close(code, reason);
        }
        this.transport = undefined;
        this.authState = "anonymous";
        this.authToken = undefined;
        this.authUserId = undefined;
        this.closing = false;
    }

    private async openBackendSubscription(
        request: WebSocketSession.SubscribeRequest,
        key: string,
        metadata: WebSocketTopicMetadata | undefined,
        options: WebSocketSession.CommandOptions,
    ): Promise<BackendSubscription> {
        const requestId = this.requestIdFactory();
        const responsePromise = this.waitForCommand("subscribe", requestId, options.timeoutMs);
        await this.sendJson({ type: "subscribe", topic: request.topic, params: request.params, requestId });
        try {
            const response = await responsePromise;
            const subId = response.subId;
            if (typeof subId !== "string" || subId.length === 0) {
                throw new Error("WebSocket subscribe response did not include subId.");
            }
            const topic = typeof response.topic === "string" ? response.topic : request.topic;
            const routingTopics = new Set<string>([request.topic, topic]);
            const windowIds = new Set<string>();
            collectRoutingMetadata(response, routingTopics, windowIds);
            addDerivedRoutingTopics(request.topic, this.authUserId, routingTopics);
            addDerivedRoutingTopics(topic, this.authUserId, routingTopics);
            const backend: BackendSubscription = {
                key,
                topic,
                params: request.params,
                subId,
                refCount: 0,
                handles: new Set(),
                authOwned: metadata?.authRequired === true || metadata?.autoSubscribedBy === "auth",
                routingTopics,
                windowIds,
            };
            this.subscriptionsByKey.set(key, backend);
            this.subscriptionsBySubId.set(subId, backend);
            return backend;
        } finally {
            this.pendingSubscribesByKey.delete(key);
        }
    }

    private createLogicalHandle<TMessage>(backend: BackendSubscription): TopicSubscription<TMessage> {
        const handle = new TopicSubscriptionImpl<TMessage>(
            backend,
            this.subscriptionQueueSize,
            (logicalHandle, releaseOptions) => this.releaseLogicalHandle(backend, logicalHandle, releaseOptions),
        );
        backend.handles.add(handle);
        return handle;
    }

    private async releaseLogicalHandle(
        backend: BackendSubscription,
        handle: TopicSubscriptionImpl<any>,
        options: WebSocketSession.CommandOptions,
    ): Promise<void> {
        if (!backend.handles.delete(handle)) {
            return;
        }
        backend.refCount -= 1;
        if (backend.refCount > 0) {
            handle.close({ type: "unsubscribe", subId: backend.subId });
            return;
        }
        const requestId = this.requestIdFactory();
        const responsePromise = this.waitForCommand("unsubscribe", requestId, options.timeoutMs);
        await this.sendJson({ type: "unsubscribe", subId: backend.subId, requestId });
        await responsePromise;
        this.subscriptionsByKey.delete(backend.key);
        this.subscriptionsBySubId.delete(backend.subId);
        handle.close({ type: "unsubscribe", subId: backend.subId });
        this.closeBackendSubscription(backend, { type: "unsubscribe", subId: backend.subId });
    }

    private closeAuthOwnedSubscriptions(): void {
        for (const backend of Array.from(this.subscriptionsByKey.values())) {
            if (!backend.authOwned) {
                continue;
            }
            this.subscriptionsByKey.delete(backend.key);
            this.subscriptionsBySubId.delete(backend.subId);
            this.closeBackendSubscription(backend, { type: "deauth", subId: backend.subId });
        }
    }

    private closeBackendSubscription(backend: BackendSubscription, reason: SubscriptionCloseReason): void {
        for (const handle of backend.handles) {
            handle.close(reason);
        }
        backend.handles.clear();
        backend.refCount = 0;
        const authOwnedHandle = this.authOwnedHandles.get(backend.subId);
        if (authOwnedHandle != null) {
            authOwnedHandle.close(reason);
            this.authOwnedHandles.delete(backend.subId);
        }
    }

    private async sendJson(message: WebSocketSessionMessage): Promise<void> {
        const transport = await this.getTransport();
        transport.send(JSON.stringify(dropUndefinedProperties(message)));
    }

    private waitForCommand(
        kind: PendingCommand["kind"],
        requestId: string,
        timeoutMs: number | undefined,
    ): Promise<WebSocketSessionMessage> {
        return new Promise((resolve, reject) => {
            const timeout = this.createTimeout(timeoutMs, () => {
                this.pendingCommands.delete(requestId);
                reject(new Error(`Timed out waiting for WebSocket ${kind} response ${requestId}.`));
            });
            this.pendingCommands.set(requestId, { kind, resolve, reject, timeout });
        });
    }

    private createTimeout(timeoutMs: number | undefined, callback: () => void): ReturnType<typeof setTimeout> {
        return setTimeout(callback, timeoutMs ?? this.commandTimeoutMs);
    }

    private async getTransport(): Promise<WebSocketSessionTransport> {
        if (this.transport != null) {
            return this.transport;
        }
        const transport = await this.transportFactory();
        this.transport = transport;
        transport.addEventListener("message", this.handleMessage);
        transport.addEventListener("close", this.handleClose);
        transport.addEventListener("error", this.handleError);
        return transport;
    }

    private handleMessage = (event: { data: unknown }): void => {
        let message: WebSocketSessionMessage;
        try {
            message = parseSessionMessage(event.data);
        } catch (error) {
            this.emitProtocol({ type: "malformed", raw: event.data, error: asError(error) });
            return;
        }

        const messageType = message.type;
        if (typeof messageType !== "string") {
            this.routeTopicMessage(message);
            return;
        }

        if (this.handleAuthControl(messageType, message)) {
            return;
        }
        if (this.handleCorrelatedControl(messageType, message)) {
            return;
        }
        if (isLifecycleControl(messageType)) {
            this.handleUnmatchedLifecycleControl(messageType, message);
            return;
        }
        this.routeTopicMessage(message);
    };

    private handleAuthControl(messageType: string, message: WebSocketSessionMessage): boolean {
        if (messageType !== "auth_success" && messageType !== "auth_error") {
            return false;
        }
        if (this.authOperation == null) {
            this.handleUnmatchedLifecycleControl(messageType, message);
            return true;
        }
        const operation = this.authOperation;
        this.authOperation = undefined;
        clearTimeout(operation.timeout);
        if (messageType === "auth_success") {
            this.authState = "authenticated";
            if (typeof message.userId === "string") {
                this.authUserId = message.userId;
            }
            operation.resolve();
        } else {
            this.authState = "anonymous";
            this.authUserId = undefined;
            operation.reject(new Error(readErrorMessage(message)));
        }
        return true;
    }

    private handleCorrelatedControl(messageType: string, message: WebSocketSessionMessage): boolean {
        const requestId = message.requestId;
        if (typeof requestId !== "string") {
            return false;
        }
        const pending = this.pendingCommands.get(requestId);
        if (pending == null) {
            return false;
        }
        this.pendingCommands.delete(requestId);
        clearTimeout(pending.timeout);
        if (messageType === "error") {
            pending.reject(new Error(readErrorMessage(message)));
            return true;
        }
        if (
            (pending.kind === "subscribe" && messageType === "subscribed") ||
            (pending.kind === "unsubscribe" && messageType === "unsubscribed") ||
            (pending.kind === "deauth" && messageType === "unauth_success")
        ) {
            pending.resolve(message);
            return true;
        }
        this.emitProtocol({ type: "unmatched-control", message });
        return true;
    }

    private handleUnmatchedLifecycleControl(messageType: string, message: WebSocketSessionMessage): void {
        if (messageType === "subscribed" && this.registerAuthOwnedSubscription(message)) {
            return;
        }
        this.emitProtocol({ type: "unmatched-control", message });
    }

    private registerAuthOwnedSubscription(message: WebSocketSessionMessage): boolean {
        const subId = message.subId;
        const topic = message.topic;
        if (typeof subId !== "string" || typeof topic !== "string") {
            return false;
        }
        const metadata = this.resolveTopicMetadata(topic);
        if (metadata?.autoSubscribedBy !== "auth" && metadata?.authRequired !== true) {
            return false;
        }
        const key = getWebSocketSubscriptionKey(topic);
        if (this.subscriptionsByKey.has(key) || this.subscriptionsBySubId.has(subId)) {
            return true;
        }
        const routingTopics = new Set<string>([topic]);
        const windowIds = new Set<string>();
        collectRoutingMetadata(message, routingTopics, windowIds);
        addDerivedRoutingTopics(topic, this.authUserId, routingTopics);
        const backend: BackendSubscription = {
            key,
            topic,
            subId,
            refCount: 0,
            handles: new Set(),
            authOwned: true,
            routingTopics,
            windowIds,
        };
        const handle = new TopicSubscriptionImpl<any>(backend, this.subscriptionQueueSize, async (logicalHandle) => {
            logicalHandle.close({ type: "deauth", subId });
        });
        this.authOwnedHandles.set(subId, handle);
        this.subscriptionsByKey.set(key, backend);
        this.subscriptionsBySubId.set(subId, backend);
        return true;
    }

    private routeTopicMessage(message: WebSocketSessionMessage): void {
        const topic = message.topic;
        if (typeof topic !== "string") {
            this.emitProtocol({ type: "unknown", message });
            return;
        }
        const windowId = readWindowId(message);
        let routed = false;
        for (const backend of this.subscriptionsByKey.values()) {
            const topicMatches = backend.routingTopics.has(topic);
            const windowMatches = windowId != null && backend.windowIds.has(windowId);
            if (!topicMatches && !windowMatches) {
                continue;
            }
            routed = true;
            for (const handle of backend.handles) {
                handle.deliver(message);
            }
            const authOwnedHandle = this.authOwnedHandles.get(backend.subId);
            if (authOwnedHandle != null) {
                authOwnedHandle.deliver(message);
            }
        }
        if (!routed) {
            this.emitProtocol({ type: "unknown", message });
        }
    }

    private handleClose = (event: CloseEvent): void => {
        const reason: SubscriptionCloseReason = { type: "transport-close", event };
        this.rejectPendingCommands(new Error("WebSocket transport closed before lifecycle command completed."));
        this.pendingSubscribesByKey.clear();
        this.rejectAuthOperation(new Error("WebSocket transport closed before auth completed."));
        if (this.transport != null) {
            this.detachTransport(this.transport);
        }
        this.transport = undefined;
        this.authState = "anonymous";
        this.authUserId = undefined;
        if (this.closing) {
            this.closeAllSubscriptions(reason);
            this.closeCallbacks.forEach((callback) => callback(reason));
            return;
        }
        this.emitProtocol({ type: "transport-close", event });
        void this.reconnect();
    };

    private async reconnect(): Promise<void> {
        if (this.reconnectPromise != null) {
            return this.reconnectPromise;
        }
        this.reconnectPromise = this.reconnectOnce().finally(() => {
            this.reconnectPromise = undefined;
        });
        return this.reconnectPromise;
    }

    private async reconnectOnce(): Promise<void> {
        this.reconnectAttempts += 1;
        if (this.reconnectAttempts > 5) {
            const error = new Error("WebSocket reconnect attempts exhausted.");
            this.emitProtocol({ type: "reconnect-failed", error });
            this.closeAllSubscriptions({ type: "error", error });
            this.closeCallbacks.forEach((callback) => callback({ type: "error", error }));
            return;
        }
        this.emitProtocol({ type: "reconnect", attempt: this.reconnectAttempts });
        try {
            const transport = await this.getTransport();
            await this.waitForTransportOpen(transport);
            if (this.authToken != null) {
                await this.auth(this.authToken);
            }
            await this.resubscribeAll();
            this.emitProtocol({ type: "reconnected", attempt: this.reconnectAttempts });
            this.reconnectAttempts = 0;
        } catch (error) {
            this.emitProtocol({ type: "reconnect-failed", error: asError(error) });
            if (this.reconnectAttempts <= 5) {
                await this.reconnectOnce();
            }
        }
    }

    private async waitForTransportOpen(transport: WebSocketSessionTransport): Promise<void> {
        if (transport.readyState == null || transport.readyState === 1) {
            return;
        }
        await new Promise<void>((resolve, reject) => {
            const timeout = setTimeout(() => {
                reject(new Error("Timed out waiting for the WebSocket transport to reopen."));
            }, this.commandTimeoutMs);
            const onOpen = () => {
                clearTimeout(timeout);
                resolve();
            };
            const onClose = () => {
                clearTimeout(timeout);
                reject(new Error("WebSocket transport closed while reconnecting."));
            };
            transport.addEventListener("open", onOpen);
            transport.addEventListener("close", onClose);
        });
    }

    private async resubscribeAll(): Promise<void> {
        for (const backend of Array.from(this.subscriptionsByKey.values())) {
            if (backend.authOwned) {
                this.subscriptionsByKey.delete(backend.key);
                this.subscriptionsBySubId.delete(backend.subId);
                this.closeBackendSubscription(backend, { type: "reconnect" });
                continue;
            }
            const requestId = this.requestIdFactory();
            const responsePromise = this.waitForCommand("subscribe", requestId, undefined);
            await this.sendJson({ type: "subscribe", topic: backend.topic, params: backend.params, requestId });
            const response = await responsePromise;
            const subId = response.subId;
            if (typeof subId !== "string" || subId.length === 0) {
                throw new Error("WebSocket resubscribe response did not include subId.");
            }
            this.subscriptionsBySubId.delete(backend.subId);
            backend.subId = subId;
            const routingTopics = new Set<string>([backend.topic]);
            const windowIds = new Set<string>();
            collectRoutingMetadata(response, routingTopics, windowIds);
            addDerivedRoutingTopics(backend.topic, this.authUserId, routingTopics);
            for (const handle of backend.handles) {
                handle.subId = subId;
            }
            for (const handle of this.authOwnedHandles.values()) {
                if (handle.subId === subId) {
                    handle.subId = subId;
                }
            }
            this.subscriptionsBySubId.set(subId, backend);
        }
    }

    private handleError = (event: ErrorEvent | Error): void => {
        const error = event instanceof Error ? event : (event.error ?? new Error(event.message));
        this.emitProtocol({ type: "transport-error", error });
    };

    private emitProtocol(event: WebSocketProtocolEvent): void {
        this.protocolCallbacks.forEach((callback) => callback(event));
    }

    private rejectPendingCommands(error: Error): void {
        for (const pending of this.pendingCommands.values()) {
            clearTimeout(pending.timeout);
            pending.reject(error);
        }
        this.pendingCommands.clear();
    }

    private rejectAuthOperation(error: Error): void {
        if (this.authOperation == null) {
            return;
        }
        clearTimeout(this.authOperation.timeout);
        this.authOperation.reject(error);
        this.authOperation = undefined;
    }

    private closeAllSubscriptions(reason: SubscriptionCloseReason): void {
        for (const backend of this.subscriptionsByKey.values()) {
            this.closeBackendSubscription(backend, reason);
        }
        this.subscriptionsByKey.clear();
        this.subscriptionsBySubId.clear();
    }

    private detachTransport(transport: WebSocketSessionTransport): void {
        transport.removeEventListener("message", this.handleMessage);
        transport.removeEventListener("close", this.handleClose);
        transport.removeEventListener("error", this.handleError);
    }
}

class TopicSubscriptionImpl<TMessage = unknown> implements TopicSubscription<TMessage> {
    public readonly topic: string;
    public readonly params?: unknown;
    public subId: string;
    private readonly messageCallbacks = new Set<(message: TMessage) => void>();
    private readonly overflowCallbacks = new Set<(dropped: number) => void>();
    private readonly closeCallbacks = new Set<(reason: SubscriptionCloseReason) => void>();
    private readonly queue: TMessage[] = [];
    private readonly waiters: Array<(result: IteratorResult<TMessage>) => void> = [];
    private dropped = 0;
    private closed = false;

    constructor(
        readonly backend: BackendSubscription,
        private readonly maxQueueSize: number,
        private readonly release: (
            handle: TopicSubscriptionImpl<any>,
            options: WebSocketSession.CommandOptions,
        ) => Promise<void>,
    ) {
        this.topic = backend.topic;
        this.params = backend.params;
        this.subId = backend.subId;
    }

    public onMessage(callback: (message: TMessage) => void): () => void {
        if (this.closed) {
            return () => undefined;
        }
        this.messageCallbacks.add(callback);
        return () => {
            this.messageCallbacks.delete(callback);
        };
    }

    public onOverflow(callback: (dropped: number) => void): () => void {
        this.overflowCallbacks.add(callback);
        return () => {
            this.overflowCallbacks.delete(callback);
        };
    }

    public onClose(callback: (reason: SubscriptionCloseReason) => void): () => void {
        if (this.closed) {
            return () => undefined;
        }
        this.closeCallbacks.add(callback);
        return () => {
            this.closeCallbacks.delete(callback);
        };
    }

    public [Symbol.asyncIterator](): AsyncIterableIterator<TMessage> {
        const iterator: AsyncIterableIterator<TMessage> = {
            next: async () => {
                if (this.queue.length > 0) {
                    return { value: this.queue.shift() as TMessage, done: false };
                }
                if (this.closed) {
                    return { value: undefined, done: true };
                }
                return await new Promise<IteratorResult<TMessage>>((resolve) => {
                    this.waiters.push(resolve);
                });
            },
            return: async () => ({ value: undefined, done: true }),
            [Symbol.asyncIterator]: () => iterator,
        };
        return iterator;
    }

    public async unsubscribe(options: WebSocketSession.CommandOptions = {}): Promise<void> {
        if (this.closed) {
            return;
        }
        await this.release(this, options);
    }

    public deliver(message: WebSocketSessionMessage): void {
        if (this.closed) {
            return;
        }
        const waiter = this.waiters.shift();
        if (waiter != null) {
            waiter({ value: message as TMessage, done: false });
        } else {
            this.queue.push(message as TMessage);
            if (this.queue.length > this.maxQueueSize) {
                this.queue.shift();
                this.dropped += 1;
                for (const callback of this.overflowCallbacks) {
                    callback(this.dropped);
                }
            }
        }
        for (const callback of this.messageCallbacks) {
            callback(message as TMessage);
        }
    }

    public close(reason: SubscriptionCloseReason): void {
        if (this.closed) {
            return;
        }
        this.closed = true;
        for (const waiter of this.waiters.splice(0)) {
            waiter({ value: undefined, done: true });
        }
        this.queue.length = 0;
        for (const callback of this.closeCallbacks) {
            callback(reason);
        }
        this.messageCallbacks.clear();
        this.overflowCallbacks.clear();
        this.closeCallbacks.clear();
    }
}

export function getWebSocketSubscriptionKey(topic: string, params?: unknown): string {
    return `${topic}:${params === undefined ? "" : stableStringifyJsonValue(params)}`;
}

export function stableStringifyJsonValue(value: unknown): string {
    return JSON.stringify(normalizeJsonValue(value, new Set()));
}

function normalizeJsonValue(value: unknown, seen: Set<object>): unknown {
    if (value == null || typeof value === "string" || typeof value === "number" || typeof value === "boolean") {
        if (typeof value === "number" && !Number.isFinite(value)) {
            throw new Error("WebSocket subscription params must be finite JSON values.");
        }
        return value;
    }
    if (typeof value === "bigint" || typeof value === "function" || typeof value === "symbol" || value === undefined) {
        throw new Error("WebSocket subscription params must be JSON-serializable.");
    }
    if (typeof value !== "object") {
        throw new Error("WebSocket subscription params must be JSON-serializable.");
    }
    const prototype = Object.getPrototypeOf(value);
    if (prototype !== Object.prototype && prototype !== null && !Array.isArray(value)) {
        throw new Error("WebSocket subscription params must be plain JSON objects.");
    }
    if (seen.has(value)) {
        throw new Error("WebSocket subscription params must not contain circular references.");
    }
    seen.add(value);
    if (Array.isArray(value)) {
        const normalized = value.map((item) => normalizeJsonValue(item, seen));
        seen.delete(value);
        return normalized;
    }
    const object = value as Record<string, unknown>;
    const normalized: Record<string, unknown> = {};
    for (const key of Object.keys(object).sort()) {
        const child = object[key];
        if (child === undefined) {
            throw new Error("WebSocket subscription params must not contain undefined values.");
        }
        normalized[key] = normalizeJsonValue(child, seen);
    }
    seen.delete(value);
    return normalized;
}

function readWindowId(message: WebSocketSessionMessage): string | undefined {
    if (typeof message.windowId === "string") {
        return message.windowId;
    }
    const meta = message.meta;
    if (meta != null && typeof meta === "object" && typeof (meta as Record<string, unknown>).windowId === "string") {
        return (meta as Record<string, unknown>).windowId as string;
    }
    return undefined;
}

function collectRoutingMetadata(
    value: unknown,
    topics: Set<string>,
    windowIds: Set<string>,
    seen: Set<object> = new Set(),
): void {
    if (value == null || typeof value !== "object") {
        return;
    }
    if (seen.has(value)) {
        return;
    }
    seen.add(value);
    if (Array.isArray(value)) {
        for (const item of value) {
            collectRoutingMetadata(item, topics, windowIds, seen);
        }
        return;
    }
    const record = value as Record<string, unknown>;
    if (typeof record.topic === "string") {
        topics.add(record.topic);
    }
    if (typeof record.windowId === "string") {
        windowIds.add(record.windowId);
    }
    for (const child of Object.values(record)) {
        collectRoutingMetadata(child, topics, windowIds, seen);
    }
}

function addDerivedRoutingTopics(topic: string, authUserId: string | undefined, topics: Set<string>): void {
    if (authUserId == null) {
        return;
    }
    if (topic.startsWith("user:") || topic.startsWith("trade:") || topic.startsWith("referral:")) {
        topics.add(`user:${authUserId}`);
    }
    if (topic.startsWith("trades:")) {
        topics.add(`trades:${authUserId}`);
    }
}

function parseSessionMessage(data: unknown): WebSocketSessionMessage {
    const parsed = typeof data === "string" ? JSON.parse(data) : data;
    if (parsed == null || typeof parsed !== "object" || Array.isArray(parsed)) {
        throw new Error("WebSocket frame must be a JSON object.");
    }
    return parsed as WebSocketSessionMessage;
}

function isLifecycleControl(type: string): boolean {
    return (
        type === "subscribed" ||
        type === "unsubscribed" ||
        type === "error" ||
        type === "auth_success" ||
        type === "auth_error" ||
        type === "unauth_success"
    );
}

function readErrorMessage(message: WebSocketSessionMessage): string {
    return typeof message.message === "string" ? message.message : "WebSocket lifecycle command failed.";
}

function asError(error: unknown): Error {
    return error instanceof Error ? error : new Error(String(error));
}

function dropUndefinedProperties(message: WebSocketSessionMessage): WebSocketSessionMessage {
    const result: WebSocketSessionMessage = {};
    for (const [key, value] of Object.entries(message)) {
        if (value !== undefined) {
            result[key] = value;
        }
    }
    return result;
}
