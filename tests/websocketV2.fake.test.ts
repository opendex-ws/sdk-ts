import assert from "node:assert/strict";
import test from "node:test";

import { OpendexApiClient } from "../Client.js";
import { WebsocketV2Socket } from "../api/resources/websocketV2/client/Socket.js";
import { parseWebsocketV2Frame, WEBSOCKET_V2_PARSER_INVENTORY } from "../api/resources/websocketV2/client/parser.js";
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
    return new OpendexApiClient({ environment: "http://localhost", auth: false });
}

function sentFrame(fake: FakeReconnectingWebSocket, index = fake.sent.length - 1): Record<string, unknown> {
    return JSON.parse(fake.sent[index] ?? "{}") as Record<string, unknown>;
}

async function flush(): Promise<void> {
    await new Promise((resolve) => setTimeout(resolve, 0));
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

    fake.emitJson({ topic: "token:sol:abc:price", event: "price", data: { price: "1.23" } });
    fake.emitJson({ topic: "peg-prices", event: "peg_prices", data: { sol: "150.00" } });

    assert.equal(delivered.length, 1);
    assert.equal((delivered[0] as { kind: string }).kind, "topic");
    assert.equal((delivered[0] as { eventType: string }).eventType, "PEG_PRICES");
    assert.equal((delivered[0] as { topic: string }).topic, "peg-prices");
    assert.deepEqual((delivered[0] as { data: unknown }).data, { sol: "150.00" });
});

test("sg-aovl: parser inventory covers every MVP event family", () => {
    const expectedEventTypes = [
        "PEG_PRICES",
        "TOKEN_CANDLE",
        "TOKEN_PRICE",
        "TOKEN_STATS",
        "TOKEN_SWAPS",
        "TOKEN_HOLDER_COUNT",
        "TOKEN_HOLDER_BALANCES",
        "TOKEN_HOLDERS_CHANGE",
        "TOKEN_TOP_TRADERS",
        "TOKEN_MIGRATION",
        "USER_TRADE_UPDATE",
        "USER_TRADE_UPDATE_ERROR",
        "USER_SOL_SWAP_QUICK_CONFIRM",
        "USER_BALANCE",
        "USER_TRADES_UPDATE",
        "USER_TG_QR_LOGIN",
        "USER_TG_ACTION",
        "BUILTIN",
        "TELEGRAM",
        "COPY_TRADE",
        "USER_LIST",
        "SCANNER_TOKENS",
        "SCANNER_UPDATE",
        "SCANNER_NEW_TOKEN",
        "SCANNER_REMOVE",
    ].sort();

    assert.deepEqual(
        WEBSOCKET_V2_PARSER_INVENTORY.map((entry) => entry.eventType).sort(),
        expectedEventTypes,
    );
});

test("sg-aovl: representative token, user, watchlist, and scanner frames parse to topic messages", () => {
    for (const entry of WEBSOCKET_V2_PARSER_INVENTORY) {
        const data =
            entry.payloadType === "string[]"
                ? [`${entry.eventType.toLowerCase()}-item`]
                : entry.payloadType.endsWith("[]")
                  ? [{ id: `${entry.eventType.toLowerCase()}-item` }]
                  : { id: `${entry.eventType.toLowerCase()}-payload` };
        const frame = {
            topic: `test:${entry.eventType.toLowerCase()}`,
            event: entry.event,
            ...(entry.discriminator === "eventType" ? { eventType: entry.eventType } : {}),
            data,
        };
        const parsed = parseWebsocketV2Frame(JSON.stringify(frame));
        assert.equal(parsed.kind, "topic");
        assert.equal(parsed.message.eventType, entry.eventType);
        assert.equal(parsed.message.topic, frame.topic);
        assert.deepEqual(parsed.message.data, frame.data);
    }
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
    fake.emitJson({ topic: "peg-prices", event: "peg_prices", data: null });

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

    fake.emitJson({ topic: "peg-prices", event: "peg_prices", data: { sol: "151.00" } });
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

test("sg-vkcr: duplicate topic-plus-params subscriptions share one backend subscribe until the last handle unsubscribes", async () => {
    const fake = new FakeReconnectingWebSocket();
    const requestIds = ["req-sub-refcount", "req-unsub-refcount"];
    const session = createClient().websocketV2.session({
        transportFactory: () => fake,
        requestIdFactory: () => requestIds.shift() ?? "missing-request-id",
    });

    const firstPromise = session.subscribe({ topic: "scanner", params: { b: 2, a: 1 } }, { timeoutMs: 100 });
    const secondPromise = session.subscribe({ topic: "scanner", params: { a: 1, b: 2 } }, { timeoutMs: 100 });
    await flush();
    assert.equal(fake.sent.length, 1);
    assert.deepEqual(sentFrame(fake), {
        type: "subscribe",
        topic: "scanner",
        params: { b: 2, a: 1 },
        requestId: "req-sub-refcount",
    });

    fake.emitJson({ type: "subscribed", topic: "scanner:resolved", subId: "sub-refcount", requestId: "req-sub-refcount" });
    const first = await firstPromise;
    const second = await secondPromise;
    assert.equal(first.subId, "sub-refcount");
    assert.equal(second.subId, "sub-refcount");

    const firstMessages: unknown[] = [];
    const secondMessages: unknown[] = [];
    first.onMessage((message) => firstMessages.push(message));
    second.onMessage((message) => secondMessages.push(message));
    fake.emitJson({ topic: "scanner:resolved", event: "tokens", data: { items: [] } });
    assert.deepEqual(firstMessages, [{ topic: "scanner:resolved", event: "tokens", data: { items: [] } }]);
    assert.deepEqual(secondMessages, [{ topic: "scanner:resolved", event: "tokens", data: { items: [] } }]);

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
