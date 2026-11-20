import assert from "node:assert/strict";
import test from "node:test";

import { OpendexApiClient } from "../Client.js";
import { WebsocketV2Socket } from "../api/resources/websocketV2/client/Socket.js";
import {
    parseWebsocketV2Frame,
    WEBSOCKET_V2_PARSER_INVENTORY,
    WEBSOCKET_V2_PARSER_REGISTRY,
} from "../api/resources/websocketV2/client/parser.js";
import type { ParserInventoryEntry } from "../api/resources/websocketV2/client/parser.js";
import { ReconnectingWebSocket } from "../core/websocket/ws.js";

type Listener = (event: any) => void;


class FakeReconnectingWebSocket {
    public readyState: ReconnectingWebSocket.ReadyState = ReconnectingWebSocket.ReadyState.OPEN;
    public readonly sent: string[] = [];
    public reconnects = 0;
    private readonly listeners = new Map<string, Set<Listener>>();

    public addEventListener(event: string, listener: Listener): void {
        const listeners = this.listeners.get(event) ?? new Set<Listener>();
        listeners.add(listener);
        this.listeners.set(event, listeners);
    }

    public removeEventListener(event: string, listener: Listener): void {
        this.listeners.get(event)?.delete(listener);
    }

    public send(payload: string | ArrayBuffer | Blob | ArrayBufferView): void {
        if (typeof payload !== "string") {
            throw new TypeError("Fake websocket only accepts string payloads in these tests.");
        }

        this.sent.push(payload);
    }

    public reconnect(): void {
        this.reconnects += 1;
        this.readyState = ReconnectingWebSocket.ReadyState.OPEN;
        this.emit("open", {});
    }

    public close(): void {
        this.readyState = ReconnectingWebSocket.ReadyState.CLOSED;
        this.emit("close", { code: 1000 });
    }

    public emitJson(frame: unknown): void {
        this.emit("message", { data: JSON.stringify(frame) });
    }

    public emitRaw(data: unknown): void {
        this.emit("message", { data });
    }

    private emit(event: string, payload: unknown): void {
        for (const listener of this.listeners.get(event) ?? []) {
            listener(payload);
        }
    }
}

function createHarness(): { fake: FakeReconnectingWebSocket; socket: WebsocketV2Socket } {
    const fake = new FakeReconnectingWebSocket();
    const socket = new WebsocketV2Socket({ socket: fake as unknown as ReconnectingWebSocket });
    return { fake, socket };
}

function createClient(): OpendexApiClient {
    return new OpendexApiClient({ environment: "http://localhost", apiKey: "test-api-key", auth: false });
}

function sentFrame(fake: FakeReconnectingWebSocket, index = fake.sent.length - 1): Record<string, unknown> {
    return JSON.parse(fake.sent[index] ?? "{}") as Record<string, unknown>;
}

async function flush(): Promise<void> {
    await new Promise((resolve) => setTimeout(resolve, 0));
}

function inventoryForAssertion(entry: ParserInventoryEntry): ParserInventoryEntry {
    const inventory = {
        eventType: entry.eventType,
        event: entry.event,
        eventTypePath: entry.eventTypePath,
        tradeUpdateType: entry.tradeUpdateType,
        tradeUpdateTypePath: entry.tradeUpdateTypePath,
        dataSchemaRef: entry.dataSchemaRef,
        messageSchemaRef: entry.messageSchemaRef,
        payloadType: entry.payloadType,
        messageType: entry.messageType,
        topicIds: [...entry.topicIds],
    };

    return entry.discriminator == null ? inventory : { ...inventory, discriminator: entry.discriminator };
}

function representativeTopic(entry: ParserInventoryEntry): string {
    const topicId = entry.topicIds[0];
    switch (topicId) {
        case "peg_prices":
            return "peg-prices";
        case "user":
            return "user:user-1";
        case "trades":
            return "trades:user-1";
        case "scanner_tokens":
            return "scanner:tokens";
        case "scanner_trenches":
            return "scanner:trenches";
        case "scanner_lookup":
            return "scanner:lookup";
        case "scanner_stats":
            return "scanner:stats";
        case "user_pnl":
            return "USER_PNL";
        case "trade_quote":
            return "quote:SOL:abc";
        case "rings_feed":
            return "rings:feed";
        case "wallets_feed":
            return "wallets:feed";
        case "wallets_personal":
            return "wallets:personal";
        case "wallets_thesis":
            return "wallets:thesis";
        case "wallets_thesis_personal":
            return "wallets:thesis:personal";
        case "token_candle_default":
            return "token:SOL:abc:candle:1m:price";
        case "token_candle":
            return "token:SOL:abc:candle:1m:volume";
        case "token_price":
            return "token:SOL:abc:price";
        case "token_stats":
            return "token:SOL:abc:stats";
        case "token_swaps":
            return "token:SOL:abc:swaps";
        case "token_holders":
            return "token:SOL:abc:holders";
        case "token_top_traders":
            return "token:SOL:abc:top_traders";
        case "token_migration":
            return "token:SOL:abc:migration";
        case "token_feed":
            return "token:SOL:abc:feed";
        case "watchlist_all":
            return "watchlist:all";
        case "page_trading":
            return "page:trading";
        case "page_autobots":
            return "page:autobots";
        case "page_scanner":
            return "page:scanner";
        case "page_memepool":
            return "page:memepool";
        case "page_watchlist":
            return "page:watchlist";
        default:
            return "test:topic";
    }
}

function representativeFrame(entry: ParserInventoryEntry): Record<string, unknown> {
    const data = entry.payloadType.endsWith("[]")
        ? [{ id: `${entry.eventType.toLowerCase()}-payload` }]
        : { id: `${entry.eventType.toLowerCase()}-payload` };
    const frame: Record<string, unknown> = {
        topic: representativeTopic(entry),
        event: entry.event,
        data,
    };
    if (entry.eventTypePath === "$.eventType") {
        frame.eventType = entry.eventType;
    }
    if (entry.eventTypePath === "$.meta.eventType" || entry.tradeUpdateTypePath === "$.meta.tradeUpdateType") {
        frame.meta = {
            eventType: entry.eventType,
            ...(entry.tradeUpdateType == null ? {} : { tradeUpdateType: entry.tradeUpdateType }),
        };
    }
    return frame;
}

test("sg-gdl6: subscribe sends a requestId and resolves only a matching subscribed control", async () => {
    const { fake, socket } = createHarness();

    const subscriptionPromise = socket.subscribe({ topic: "peg-prices", requestId: "req-sub-1" }, { timeoutMs: 100 });
    assert.deepEqual(sentFrame(fake), { type: "subscribe", topic: "peg-prices", requestId: "req-sub-1" });

    let settled = false;
    subscriptionPromise.then(
        () => {
            settled = true;
        },
        () => {
            settled = true;
        },
    );

    fake.emitJson({ type: "subscribed", topic: "peg-prices", subId: "wrong-sub", requestId: "other-request" });
    await flush();
    assert.equal(settled, false);

    fake.emitJson({ type: "subscribed", topic: "peg-prices", subId: "sub-1", requestId: "req-sub-1" });
    const subscription = await subscriptionPromise;
    assert.equal(subscription.requestId, "req-sub-1");
    assert.equal(subscription.subId, "sub-1");
    assert.equal(subscription.topic, "peg-prices");
});

test("sg-gdl6 sg-3i97: subscribe ignores backend controls that omit requestId and times out", async () => {
    const { fake, socket } = createHarness();

    const subscriptionPromise = socket.subscribe({ topic: "peg-prices", requestId: "req-sub-missing" }, { timeoutMs: 5 });
    fake.emitJson({ type: "subscribed", topic: "peg-prices", subId: "sub-without-request" });

    await assert.rejects(
        subscriptionPromise,
        /Timed out waiting for WebSocket lifecycle response req-sub-missing/,
    );
});

test("sg-gdl6 sg-3i97: correlated errors reject lifecycle commands but uncorrelated errors do not", async () => {
    const { fake, socket } = createHarness();

    const subscriptionPromise = socket.subscribe({ topic: "peg-prices", requestId: "req-sub-error" }, { timeoutMs: 100 });
    let rejected = false;
    subscriptionPromise.catch(() => {
        rejected = true;
    });

    fake.emitJson({ type: "error", message: "missing request id from backend" });
    await flush();
    assert.equal(rejected, false);

    fake.emitJson({ type: "error", message: "correlated failure", requestId: "req-sub-error" });
    await assert.rejects(subscriptionPromise, /correlated failure/);
});

test("sg-gdl6: unsubscribe sends a new requestId and resolves only a matching unsubscribed control", async () => {
    const { fake, socket } = createHarness();

    const subscriptionPromise = socket.subscribe({ topic: "peg-prices", requestId: "req-sub-2" }, { timeoutMs: 100 });
    fake.emitJson({ type: "subscribed", topic: "peg-prices", subId: "sub-2", requestId: "req-sub-2" });
    const subscription = await subscriptionPromise;

    const unsubscribePromise = subscription.unsubscribe({ requestId: "req-unsub-1" }, { timeoutMs: 100 });
    assert.deepEqual(sentFrame(fake), { type: "unsubscribe", subId: "sub-2", requestId: "req-unsub-1" });

    let settled = false;
    unsubscribePromise.then(
        () => {
            settled = true;
        },
        () => {
            settled = true;
        },
    );

    fake.emitJson({ type: "unsubscribed", subId: "sub-2" });
    await flush();
    assert.equal(settled, false);

    fake.emitJson({ type: "unsubscribed", subId: "sub-2", requestId: "req-unsub-1" });
    await unsubscribePromise;
});

test("sg-6x6z: data frames route to matching topic handlers and skip unrelated topics", async () => {
    const { fake, socket } = createHarness();

    const subscriptionPromise = socket.subscribe({ topic: "peg-prices", requestId: "req-route-1" }, { timeoutMs: 100 });
    fake.emitJson({ type: "subscribed", topic: "peg-prices", subId: "sub-route-1", requestId: "req-route-1" });
    const subscription = await subscriptionPromise;

    const delivered: unknown[] = [];
    subscription.onMessage((message) => {
        delivered.push(message);
    });

    fake.emitJson({ topic: "token:sol:abc:price", event: "TOKEN_PRICE", data: { price: "1.23" } });
    fake.emitJson({ topic: "peg-prices", event: "PEG_PRICES", data: { sol: "150.00" } });

    assert.equal(delivered.length, 1);
    assert.equal((delivered[0] as { kind: string }).kind, "topic");
    assert.equal((delivered[0] as { eventType: string }).eventType, "PEG_PRICES");
    assert.equal((delivered[0] as { topic: string }).topic, "peg-prices");
    assert.deepEqual((delivered[0] as { data: unknown }).data, { sol: "150.00" });
});

test("sg-4vor: unexpected transport close resubscribes open subscriptions", async () => {
    const first = new FakeReconnectingWebSocket();
    const second = new FakeReconnectingWebSocket();
    const transports = [first, second];
    const requestIds = ["req-before-reconnect", "req-after-reconnect"];
    const session = createClient().websocketV2.session({
        transportFactory: () => transports.shift() ?? second,
        requestIdFactory: () => requestIds.shift() ?? "req-reconnect-fallback",
        commandTimeoutMs: 100,
    });

    const subscriptionPromise = session.subscribe({ topic: "peg-prices" }, { timeoutMs: 100 });
    await flush();
    first.emitJson({ type: "subscribed", topic: "peg-prices", subId: "sub-before", requestId: "req-before-reconnect" });
    const subscription = await subscriptionPromise;

    first.close();
    await flush();

    assert.equal(second.sent.length, 1);
    assert.deepEqual(JSON.parse(second.sent[0] ?? "{}"), {
        type: "subscribe",
        topic: "peg-prices",
        requestId: "req-after-reconnect",
    });

    second.emitJson({ type: "subscribed", topic: "peg-prices", subId: "sub-after", requestId: "req-after-reconnect" });
    await flush();
    assert.equal(subscription.subId, "sub-after");

    const messages: unknown[] = [];
    subscription.onMessage((message) => messages.push(message));
    second.emitJson({ topic: "peg-prices", event: "PEG_PRICES", data: { n: 1 } });
    assert.equal(messages.length, 1);
});

test("sg-4vor: bounded subscription queues drop oldest and async iterators drain", async () => {
    const fake = new FakeReconnectingWebSocket();
    const requestIds = ["req-queue", "req-queue-unsub"];
    const session = createClient().websocketV2.session({
        transportFactory: () => fake,
        requestIdFactory: () => requestIds.shift() ?? "req-queue-fallback",
        subscriptionQueueSize: 2,
        commandTimeoutMs: 100,
    });
    const subscriptionPromise = session.subscribe({ topic: "peg-prices" }, { timeoutMs: 100 });
    await flush();
    fake.emitJson({ type: "subscribed", topic: "peg-prices", subId: "sub-queue", requestId: "req-queue" });
    const subscription = await subscriptionPromise;

    const overflow: number[] = [];
    subscription.onOverflow((dropped) => overflow.push(dropped));

    fake.emitJson({ topic: "peg-prices", event: "PEG_PRICES", data: { n: 1 } });
    fake.emitJson({ topic: "peg-prices", event: "PEG_PRICES", data: { n: 2 } });
    fake.emitJson({ topic: "peg-prices", event: "PEG_PRICES", data: { n: 3 } });
    assert.deepEqual(overflow, [1]);

    const iterator = subscription[Symbol.asyncIterator]();
    assert.deepEqual((await iterator.next()).value, { topic: "peg-prices", event: "PEG_PRICES", data: { n: 2 } });
    assert.deepEqual((await iterator.next()).value, { topic: "peg-prices", event: "PEG_PRICES", data: { n: 3 } });

    const unsubscribe = subscription.unsubscribe({ timeoutMs: 100 });
    await flush();
    fake.emitJson({ type: "unsubscribed", subId: "sub-queue", requestId: "req-queue-unsub" });
    await unsubscribe;
    assert.equal((await iterator.next()).done, true);
});

test("sg-2e42: auth-owned subscriptions are exposed as read-only system handles", async () => {
    const fake = new FakeReconnectingWebSocket();
    const session = createClient().websocketV2.session({
        transportFactory: () => fake,
        requestIdFactory: () => "req-system",
    });

    const auth = session.auth("token");
    await flush();
    fake.emitJson({ type: "auth_success", userId: "user-1" });
    await auth;
    fake.emitJson({ type: "subscribed", topic: "user:user-1", subId: "sub-system" });

    assert.equal(session.systemSubscriptions.length, 1);
    const messages: unknown[] = [];
    session.systemSubscriptions[0]?.onMessage((message) => messages.push(message));
    fake.emitJson({ topic: "user:user-1", event: "USER_SETTINGS", data: {} });
    assert.equal(messages.length, 1);

    const deauth = session.deauth({ timeoutMs: 100 });
    await flush();
    fake.emitJson({ type: "unauth_success", requestId: "req-system" });
    await deauth;
    assert.equal(session.systemSubscriptions.length, 0);
});

test("sg-payj: socket routes page source topics from the subscription ack", async () => {
    const { fake, socket } = createHarness();
    const subscriptionPromise = socket.subscribe({ topic: "page:scanner", requestId: "req-page-socket" });
    fake.emitJson({
        type: "subscribed",
        topic: "page:scanner",
        subId: "sub-page-socket",
        requestId: "req-page-socket",
        sourceStates: { new: { topic: "scanner:tokens", kind: "window", ownership: "parent" } }
    });
    const subscription = await subscriptionPromise;
    const delivered: unknown[] = [];
    subscription.onMessage((message) => delivered.push(message));

    fake.emitJson({ topic: "scanner:tokens", event: "SCANNER_TOKENS", data: { tokens: [], stats: {} } });
    fake.emitJson({ topic: "scanner:unrelated", event: "SCANNER_TOKENS", data: { tokens: [], stats: {} } });

    assert.equal(delivered.length, 1);
    assert.equal((delivered[0] as { topic: string }).topic, "scanner:tokens");
});

test("sg-xykp sg-payj: session routes page sources, windows, and user aliases", async () => {
    const fake = new FakeReconnectingWebSocket();
    const requestIds = ["req-page", "req-trades", "req-user"];
    const session = createClient().websocketV2.session({
        transportFactory: () => fake,
        requestIdFactory: () => requestIds.shift() ?? "req-fallback",
    });

    const auth = session.auth("token");
    await flush();
    fake.emitJson({ type: "auth_success", userId: "user-1" });
    await auth;

    const pagePromise = session.subscribe({ topic: "page:scanner" }, { timeoutMs: 100 });
    await flush();
    fake.emitJson({
        type: "subscribed",
        topic: "page:scanner",
        subId: "sub-page",
        requestId: "req-page",
        sourceStates: {
            new: { topic: "scanner:tokens", kind: "window", ownership: "parent" }
        }
    });
    const page = await pagePromise;
    const pageMessages: unknown[] = [];
    page.onMessage((message) => pageMessages.push(message));

    const tradesPromise = session.subscribe({ topic: "trades:active" }, { timeoutMs: 100 });
    await flush();
    fake.emitJson({
        type: "subscribed",
        topic: "trades:active",
        subId: "sub-trades",
        requestId: "req-trades",
        windows: { "trades:active": { windowId: "window-trades" } }
    });
    const trades = await tradesPromise;
    const tradeMessages: unknown[] = [];
    trades.onMessage((message) => tradeMessages.push(message));

    const userPromise = session.subscribe({ topic: "user:settings" }, { timeoutMs: 100 });
    await flush();
    fake.emitJson({
        type: "subscribed",
        topic: "user:settings",
        subId: "sub-user",
        requestId: "req-user"
    });
    const user = await userPromise;
    const userMessages: unknown[] = [];
    user.onMessage((message) => userMessages.push(message));

    fake.emitJson({ topic: "scanner:tokens", event: "SCANNER_TOKENS", data: {} });
    fake.emitJson({ topic: "trades:user-1", event: "USER_TRADES_UPDATE", meta: { windowId: "window-trades", eventType: "USER_TRADES_UPDATE" }, data: {} });
    fake.emitJson({ topic: "user:user-1", event: "USER_SETTINGS", data: {} });

    assert.equal(pageMessages.length, 1);
    assert.equal(tradeMessages.length, 1);
    assert.equal(userMessages.length, 1);
    assert.equal((pageMessages[0] as { topic: string }).topic, "scanner:tokens");
    assert.equal((tradeMessages[0] as { topic: string }).topic, "trades:user-1");
    assert.equal((userMessages[0] as { topic: string }).topic, "user:user-1");
});

test("sg-aovl sg-9md4: parser inventory covers every x-websocket-v2 event family", () => {
    const registryInventory = WEBSOCKET_V2_PARSER_REGISTRY.map(({ parse: _parse, ...entry }) =>
        inventoryForAssertion(entry),
    );
    const parserInventory = WEBSOCKET_V2_PARSER_INVENTORY.map(inventoryForAssertion);

    assert.deepEqual(parserInventory, registryInventory);
    assert.equal(parserInventory.length, 55);
    assert.ok(
        parserInventory.some(
            (entry) =>
                entry.messageType === "WsBroadcastTradeBuyCreatedUserTradeUpdateEvent" &&
                entry.eventTypePath === "$.meta.eventType" &&
                entry.tradeUpdateType === "BUY_CREATED" &&
                entry.tradeUpdateTypePath === "$.meta.tradeUpdateType",
        ),
    );
    assert.ok(
        parserInventory.some(
            (entry) =>
                entry.messageType === "WsBroadcastTokenFeedCallEvent" &&
                entry.eventType === "TOKEN_FEED_CALL" &&
                entry.topicIds.includes("token_feed"),
        ),
    );
});

test("sg-aovl: representative token, user, watchlist, and scanner frames parse to topic messages", () => {
    for (const entry of WEBSOCKET_V2_PARSER_INVENTORY) {
        const frame = representativeFrame(entry);
        const parsed = parseWebsocketV2Frame(JSON.stringify(frame));
        assert.equal(parsed.kind, "topic");
        assert.equal(parsed.message.eventType, entry.eventType);
        assert.equal(parsed.message.topic, frame.topic);
        assert.deepEqual(parsed.message.data, frame.data);
        if (entry.tradeUpdateType != null) {
            assert.equal(parsed.message.tradeUpdateType, entry.tradeUpdateType);
        }
    }
});

test("sg-aovl: unmodeled known event families fall back to a typed topic envelope", () => {
    for (const event of ["WATCHLIST_FEED", "WATCHLIST_UPDATE", "BOTS", "TRADER_RANKING"]) {
        const parsed = parseWebsocketV2Frame(
            JSON.stringify({
                topic: "watchlist:all",
                event,
                data: { id: `${event}-payload` },
            }),
        );
        assert.equal(parsed.kind, "topic");
        assert.equal(parsed.message.eventType, event);
        assert.equal(parsed.message.event, event);
    }
});

test("sg-aovl: ambiguous broadcast families use metadata and topic routing", () => {
    const trade = parseWebsocketV2Frame(
        JSON.stringify({
            topic: "user:user-1",
            event: "USER_TRADE_UPDATE",
            meta: { eventType: "USER_TRADE_UPDATE", tradeUpdateType: "BUY_CREATED" },
            data: { id: "trade" },
        }),
    );
    assert.equal(trade.kind, "topic");
    assert.equal(trade.message.eventType, "USER_TRADE_UPDATE");
    assert.equal(trade.message.tradeUpdateType, "BUY_CREATED");

    const tokenFeed = parseWebsocketV2Frame(
        JSON.stringify({
            topic: "token:SOL:abc:feed",
            event: "TOKEN_FEED_CALL",
            data: { id: "token-feed-call" },
        }),
    );
    assert.equal(tokenFeed.kind, "topic");
    assert.equal(tokenFeed.message.eventType, "TOKEN_FEED_CALL");

    const tgAction = parseWebsocketV2Frame(
        JSON.stringify({
            topic: "user:user-1",
            event: "USER_TG_ACTION",
            eventType: "USER_TG_ACTION",
            data: { id: "tg-action" },
        }),
    );
    assert.equal(tgAction.kind, "topic");
    assert.equal(tgAction.message.eventType, "USER_TG_ACTION");

    const missingTradeDiscriminator = parseWebsocketV2Frame(
        JSON.stringify({
            topic: "user:user-1",
            event: "USER_TRADE_UPDATE",
            meta: { eventType: "USER_TRADE_UPDATE" },
            data: { id: "trade" },
        }),
    );
    assert.equal(missingTradeDiscriminator.kind, "diagnostic");
    assert.equal(missingTradeDiscriminator.code, "unknown_broadcast");
});

test("sg-svhh sg-aovl: malformed and unknown frames emit diagnostics without killing the receive loop", async () => {
    const { fake, socket } = createHarness();
    const diagnostics: Array<{ code: string; reason: string }> = [];
    socket.on("diagnostic", (diagnostic) => {
        diagnostics.push({ code: diagnostic.code, reason: diagnostic.reason });
    });

    fake.emitRaw("{");
    fake.emitRaw("[]");
    fake.emitJson({ type: "mystery_control" });
    fake.emitJson({ topic: "peg-prices", event: "mystery", data: {} });
    fake.emitJson({ type: "subscribed", topic: "peg-prices", subId: "sub-without-pending", requestId: "not-pending" });
    fake.emitJson({ topic: "peg-prices", event: "PEG_PRICES", data: null });

    assert.deepEqual(
        diagnostics.map((diagnostic) => diagnostic.code),
        [
            "malformed_json",
            "non_object_frame",
            "unknown_control",
            "unknown_broadcast",
            "unmatched_control",
            "malformed_topic_payload",
        ],
    );

    const subscriptionPromise = socket.subscribe({ topic: "peg-prices", requestId: "req-after-diagnostics" }, { timeoutMs: 100 });
    fake.emitJson({ type: "unsubscribed", subId: "wrong-control", requestId: "req-after-diagnostics" });
    await flush();
    assert.equal(diagnostics[diagnostics.length - 1]?.code, "unmatched_control");

    fake.emitJson({
        type: "subscribed",
        topic: "peg-prices",
        subId: "sub-after-diagnostics",
        requestId: "req-after-diagnostics",
    });
    const subscription = await subscriptionPromise;
    const delivered: unknown[] = [];
    subscription.onMessage((message) => {
        delivered.push(message);
    });

    fake.emitJson({ topic: "peg-prices", event: "PEG_PRICES", data: { sol: "151.00" } });
    assert.equal(delivered.length, 1);
});

test("sg-plpa: client.websocketV2.session() returns a singleton session and opens the socket lazily", async () => {
    const fake = new FakeReconnectingWebSocket();
    let factories = 0;
    const client = createClient();

    const session = client.websocketV2.session({
        transportFactory: () => {
            factories += 1;
            return fake;
        },
        requestIdFactory: () => "req-lazy-1",
    });

    assert.equal(client.websocketV2.session(), session);
    assert.notEqual(createClient().websocketV2.session(), session);
    assert.equal(factories, 0);

    const subscriptionPromise = session.subscribe({ topic: "peg-prices" }, { timeoutMs: 100 });
    await flush();
    assert.equal(factories, 1);
    assert.deepEqual(sentFrame(fake), { type: "subscribe", topic: "peg-prices", requestId: "req-lazy-1" });

    fake.emitJson({ type: "subscribed", topic: "peg-prices", subId: "sub-lazy-1", requestId: "req-lazy-1" });
    const subscription = await subscriptionPromise;
    assert.equal(subscription.subId, "sub-lazy-1");
});

test("sg-jijq: auth is serialized without requestId while deauth remains requestId correlated", async () => {
    const fake = new FakeReconnectingWebSocket();
    const session = createClient().websocketV2.session({
        transportFactory: () => fake,
        requestIdFactory: () => "req-deauth-1",
        commandTimeoutMs: 100,
    });

    const auth = session.auth("token");
    await flush();
    assert.deepEqual(sentFrame(fake), { type: "auth", token: "token" });
    fake.emitJson({ type: "auth_success" });
    await auth;

    const deauth = session.deauth({ timeoutMs: 100 });
    await flush();
    assert.deepEqual(sentFrame(fake), { type: "unauth", requestId: "req-deauth-1" });
    fake.emitJson({ type: "unauth_success", requestId: "req-deauth-1" });
    await deauth;
});

test("sg-vkcr: duplicate topic-plus-params subscriptions share one backend subscribe until the last handle unsubscribes", async () => {
    const fake = new FakeReconnectingWebSocket();
    const requestIds = ["req-sub-refcount", "req-unsub-refcount"];
    const session = createClient().websocketV2.session({
        transportFactory: () => fake,
        requestIdFactory: () => requestIds.shift() ?? "missing-request-id",
    });

    const firstPromise = session.subscribe({ topic: "page:terminal:SOL:abc", params: { b: 2, a: 1 } }, { timeoutMs: 100 });
    const secondPromise = session.subscribe({ topic: "page:terminal:SOL:abc", params: { a: 1, b: 2 } }, { timeoutMs: 100 });
    await flush();
    assert.equal(fake.sent.length, 1);
    assert.deepEqual(sentFrame(fake), {
        type: "subscribe",
        topic: "page:terminal:SOL:abc",
        params: { b: 2, a: 1 },
        requestId: "req-sub-refcount",
    });

    fake.emitJson({ type: "subscribed", topic: "page:terminal:SOL:abc", subId: "sub-refcount", requestId: "req-sub-refcount" });
    const first = await firstPromise;
    const second = await secondPromise;
    assert.equal(first.subId, "sub-refcount");
    assert.equal(second.subId, "sub-refcount");

    const firstMessages: unknown[] = [];
    const secondMessages: unknown[] = [];
    first.onMessage((message) => firstMessages.push(message));
    second.onMessage((message) => secondMessages.push(message));
    fake.emitJson({ topic: "page:terminal:SOL:abc", event: "SCANNER_TOKENS", data: { items: [] } });
    assert.deepEqual(firstMessages, [{ topic: "page:terminal:SOL:abc", event: "SCANNER_TOKENS", data: { items: [] } }]);
    assert.deepEqual(secondMessages, [{ topic: "page:terminal:SOL:abc", event: "SCANNER_TOKENS", data: { items: [] } }]);

    await first.unsubscribe({ timeoutMs: 100 });
    assert.equal(fake.sent.length, 1);

    const unsubscribe = second.unsubscribe({ timeoutMs: 100 });
    await flush();
    assert.equal(fake.sent.length, 2);
    assert.deepEqual(sentFrame(fake), {
        type: "unsubscribe",
        subId: "sub-refcount",
        requestId: "req-unsub-refcount",
    });

    fake.emitJson({ type: "unsubscribed", subId: "sub-refcount", requestId: "req-unsub-refcount" });
    await unsubscribe;
});

test("sg-4vor: session close rejects pending commands, closes socket, and later subscribe reopens", async () => {
    const firstFake = new FakeReconnectingWebSocket();
    const secondFake = new FakeReconnectingWebSocket();
    const transports = [firstFake, secondFake];
    const requestIds = ["req-close-pending", "req-after-close"];
    const session = createClient().websocketV2.session({
        transportFactory: () => transports.shift() ?? new FakeReconnectingWebSocket(),
        requestIdFactory: () => requestIds.shift() ?? "missing-request-id",
        commandTimeoutMs: 100,
    });
    const sessionCloses: unknown[] = [];
    session.onClose((reason) => {
        sessionCloses.push(reason);
    });

    const pendingSubscribe = session.subscribe({ topic: "peg-prices" }, { timeoutMs: 100 });
    await flush();
    await session.close(4001, "client shutdown");

    await assert.rejects(pendingSubscribe, /WebSocket session closed before lifecycle command completed/);
    assert.equal(firstFake.readyState, ReconnectingWebSocket.ReadyState.CLOSED);
    assert.deepEqual(sessionCloses, [{ type: "session-close", code: 4001, reason: "client shutdown" }]);

    const reopenedSubscribe = session.subscribe({ topic: "peg-prices" }, { timeoutMs: 100 });
    await flush();
    assert.deepEqual(sentFrame(secondFake), {
        type: "subscribe",
        topic: "peg-prices",
        requestId: "req-after-close",
    });

    secondFake.emitJson({ type: "subscribed", topic: "peg-prices", subId: "sub-after-close", requestId: "req-after-close" });
    const reopened = await reopenedSubscribe;
    assert.equal(reopened.subId, "sub-after-close");
});
