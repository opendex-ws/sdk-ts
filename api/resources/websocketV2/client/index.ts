export { WebsocketV2Client } from "./Client.js";
export { WebsocketV2Socket } from "./Socket.js";
export {
    WEBSOCKET_V2_PARSER_INVENTORY,
    WEBSOCKET_V2_PARSER_REGISTRY,
    parseWebsocketV2Frame,
} from "./parser.js";
export type {
    KnownTopicInput,
    KnownTopicString,
    MessageForTopic,
    ParserInventoryEntry,
    TopicMessage,
    WebsocketV2ControlMessage,
    WebsocketV2Diagnostic,
    WebsocketV2EventType,
    WebsocketV2ParseResult,
    WebsocketV2ProtocolDiagnostic,
    WebsocketV2ParserDiagnostic,
    WebsocketV2TradeUpdateType,
} from "./parser.js";
import type * as core from "../../../../core/index.js";
import type { TopicMessage, WebsocketV2Diagnostic } from "./parser.js";
import type { WebsocketV2Socket } from "./Socket.js";

export type TopicSubscription<TMessage = TopicMessage> = Omit<WebsocketV2Socket.Subscription, "onMessage"> & {
    onMessage: (callback: (message: TMessage) => void) => () => void;
    onClose?: (callback: (reason: SubscriptionCloseReason) => void) => () => void;
};

export type SubscriptionCloseReason =
    | { type: "manual" }
    | { type: "socket_closed"; event?: core.CloseEvent }
    | { type: "error"; error: Error };

export type ProtocolEvent = WebsocketV2Diagnostic;
