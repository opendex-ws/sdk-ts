import assert from "node:assert/strict";
import test from "node:test";

import type {
    MessageForTopic,
    ProtocolEvent,
    SubscriptionCloseReason,
    TopicMessage,
    TopicSubscription,
} from "../api/resources/websocketV2/client/index.js";
import type { WebsocketV2Socket } from "../api/resources/websocketV2/client/Socket.js";

type Assert<T extends true> = T;
type IsAssignable<From, To> = From extends To ? true : false;

type _TopicMessageMatchesGeneratedResponse = Assert<IsAssignable<TopicMessage, WebsocketV2Socket.Response>>;
type _UnknownTopicFallsBackToBroadUnion = Assert<
    IsAssignable<MessageForTopic<`custom:${string}`>, TopicMessage> &
        IsAssignable<TopicMessage, MessageForTopic<`custom:${string}`>>
>;
type _PegPricesNarrowsByTopic = Assert<IsAssignable<MessageForTopic<"peg-prices">["eventType"], "PEG_PRICES">>;
type _WatchlistWalletsNarrowsByTopic = Assert<
    IsAssignable<MessageForTopic<"watchlist:wallets">["eventType"], "COPY_TRADE">
>;
type _SubscriptionCallbackUsesTopicMessage = Assert<
    IsAssignable<
        TopicSubscription<MessageForTopic<"peg-prices">>["onMessage"],
        (callback: (message: MessageForTopic<"peg-prices">) => void) => () => void
    >
>;

test("sg-nsqs sg-6x6z: websocket MVP type aliases are importable from the resource client surface", () => {
    const closeReason: SubscriptionCloseReason = { type: "manual" };
    const protocolEvent: ProtocolEvent = {
        kind: "diagnostic",
        code: "malformed_control",
        rawFrame: { type: "subscribed", subId: "sub-without-request" },
        reason: "missing requestId",
    };

    assert.equal(closeReason.type, "manual");
    assert.equal(protocolEvent.code, "malformed_control");
});
