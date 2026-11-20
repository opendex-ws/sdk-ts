import assert from "node:assert/strict";
import test from "node:test";

import type {
    MessageForTopic,
    OpendexApi,
    ProtocolEvent,
    SubscriptionCloseReason,
    TopicMessage,
    TopicSubscription,
} from "../index.js";
import type { WebsocketV2Socket } from "../api/resources/websocketV2/client/Socket.js";

type Assert<T extends true> = T;
type IsAssignable<From, To> = From extends To ? true : false;
type HasKey<T, K extends PropertyKey> = K extends keyof T ? true : false;
type Not<T extends boolean> = T extends true ? false : true;

type _TopicMessageMatchesGeneratedResponse = Assert<IsAssignable<TopicMessage, WebsocketV2Socket.Response>>;
type _SubscribeCommandKeepsOptionalRequestId = Assert<
    IsAssignable<OpendexApi.WsSubscribeCommand, { requestId?: string | undefined; topic: string }>
>;
type _UnsubscribeCommandKeepsOptionalRequestId = Assert<
    IsAssignable<OpendexApi.WsUnsubscribeCommand, { requestId?: string | undefined; subId: string }>
>;
type _ErrorControlKeepsOptionalRequestId = Assert<
    IsAssignable<OpendexApi.WsErrorControl, { requestId?: string | undefined; message: string }>
>;
type _QrLoginStartShape = Assert<
    IsAssignable<Extract<OpendexApi.WsTgQrLoginCommand, { action: "start" }>, { type: "tg_qr_login"; sessionId: string }>
>;
type _QrLoginCompleteShape = Assert<
    IsAssignable<
        Extract<OpendexApi.WsTgQrLoginCommand, { action: "complete" }>,
        { type: "tg_qr_login"; sessionId: string; password: string }
    >
>;
type _QrLoginCancelShape = Assert<
    IsAssignable<Extract<OpendexApi.WsTgQrLoginCommand, { action: "cancel" }>, { type: "tg_qr_login"; sessionId: string }>
>;
type _QrLoginCancelDoesNotRequirePassword = Assert<
    Not<HasKey<Extract<OpendexApi.WsTgQrLoginCommand, { action: "cancel" }>, "password">>
>;
type _UnknownTopicFallsBackToBroadUnion = Assert<
    IsAssignable<MessageForTopic<`custom:${string}`>, TopicMessage> &
        IsAssignable<TopicMessage, MessageForTopic<`custom:${string}`>>
>;
type _PegPricesNarrowsByTopic = Assert<IsAssignable<MessageForTopic<"peg-prices">["eventType"], "PEG_PRICES">>;
type _ScannerStatsNarrowsToOverview = Assert<
    IsAssignable<MessageForTopic<"scanner:stats">["eventType"], "SCANNER_OVERVIEW">
>;
type _UserPnlNarrowsByTopic = Assert<IsAssignable<MessageForTopic<"USER_PNL">["eventType"], "USER_PNL">>;
type _TradeQuoteNarrowsByTopic = Assert<
    IsAssignable<MessageForTopic<"quote:SOL:abc">["eventType"], "TRADE_QUOTE">
>;
type _RingsFeedNarrowsByTopic = Assert<
    IsAssignable<MessageForTopic<"rings:feed">["eventType"], "RINGS_FEED_ROW">
>;
type _WalletFeedNarrowsByTopic = Assert<
    IsAssignable<MessageForTopic<"wallets:feed">["eventType"], "LABELED_WALLET_SWAP">
>;
type _ThesisNarrowsByTopic = Assert<IsAssignable<MessageForTopic<"wallets:thesis">["eventType"], "THESIS">>;
type _UserTopicIncludesTransferEvents = Assert<
    IsAssignable<"USER_DEPOSIT" | "USER_WITHDRAW" | "USER_PNL", MessageForTopic<`user:${string}`>["eventType"]>
>;
type _WatchlistWalletsNarrowsByTopic = Assert<
    IsAssignable<MessageForTopic<"watchlist:wallets">["eventType"], "WATCHLIST_CALL">
>;
type _UserTradeMessagesExposeTradeUpdateType = Assert<
    IsAssignable<"BUY_CREATED" | undefined, MessageForTopic<`user:${string}`>["tradeUpdateType"]>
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
