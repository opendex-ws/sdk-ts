import assert from "node:assert/strict";
import test from "node:test";

import WebSocket from "ws";

import { parseWebsocketV2Frame } from "../api/resources/websocketV2/client/parser.js";

const websocketUrl = process.env.OPENDEX_WS_URL;
const websocketToken = process.env.OPENDEX_WS_TOKEN;

type JsonObject = Record<string, unknown>;

function waitForFrame(
    frames: JsonObject[],
    predicate: (frame: JsonObject) => boolean,
    timeoutMs: number,
): Promise<JsonObject> {
    return new Promise((resolve, reject) => {
        const existing = frames.find(predicate);
        if (existing != null) {
            resolve(existing);
            return;
        }

        const startedAt = Date.now();
        const timer = setInterval(() => {
            const frame = frames.find(predicate);
            if (frame != null) {
                clearInterval(timer);
                resolve(frame);
                return;
            }
            if (Date.now() - startedAt > timeoutMs) {
                clearInterval(timer);
                reject(new Error("Timed out waiting for the expected WebSocket frame."));
            }
        }, 25);
    });
}

test(
    "sg-5o8i: live backend websocket smoke test",
    { skip: websocketUrl == null, timeout: 30_000 },
    async () => {
        const frames: JsonObject[] = [];
        const socket = new WebSocket(websocketUrl as string);

        socket.on("message", (data) => {
            try {
                const frame = JSON.parse(data.toString()) as unknown;
                if (frame != null && typeof frame === "object" && !Array.isArray(frame)) {
                    frames.push(frame as JsonObject);
                }
            } catch {
                // The smoke test only inspects JSON frames.
            }
        });

        await new Promise<void>((resolve, reject) => {
            socket.once("open", () => resolve());
            socket.once("error", (error) => reject(error));
        });

        try {
            if (websocketToken != null) {
                socket.send(JSON.stringify({ type: "auth", token: websocketToken }));
                const authSuccess = await waitForFrame(frames, (frame) => frame.type === "auth_success", 10_000);
                assert.equal(typeof authSuccess.userId, "string");
            }

            const requestId = `live-smoke-sub-${Date.now()}`;
            socket.send(JSON.stringify({ type: "subscribe", topic: "scanner:stats", requestId }));

            const subscribed = await waitForFrame(
                frames,
                (frame) => frame.type === "subscribed" && frame.requestId === requestId,
                10_000,
            );
            assert.equal(subscribed.topic, "scanner:stats");
            assert.equal(typeof subscribed.subId, "string");

            const broadcast = await waitForFrame(
                frames,
                (frame) => frame.topic === "scanner:stats" && typeof frame.event === "string",
                10_000,
            );
            assert.equal(broadcast.topic, "scanner:stats");

            const parsedBroadcast = parseWebsocketV2Frame(JSON.stringify(broadcast));
            assert.equal(parsedBroadcast.kind, "topic");
            if (parsedBroadcast.kind === "topic") {
                assert.equal(parsedBroadcast.message.eventType, "SCANNER_OVERVIEW");
            }

            const unsubscribeRequestId = `live-smoke-unsub-${Date.now()}`;
            socket.send(
                JSON.stringify({
                    type: "unsubscribe",
                    subId: subscribed.subId,
                    requestId: unsubscribeRequestId,
                }),
            );
            const unsubscribed = await waitForFrame(
                frames,
                (frame) => frame.type === "unsubscribed" && frame.requestId === unsubscribeRequestId,
                10_000,
            );
            assert.equal(unsubscribed.subId, subscribed.subId);

            const unauthRequestId = `live-smoke-unauth-${Date.now()}`;
            socket.send(JSON.stringify({ type: "unauth", requestId: unauthRequestId }));
            const unauthenticated = await waitForFrame(
                frames,
                (frame) => frame.type === "unauth_success" && frame.requestId === unauthRequestId,
                10_000,
            );
            assert.equal(unauthenticated.requestId, unauthRequestId);
        } finally {
            socket.close();
        }
    },
);
