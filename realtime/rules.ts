import {
  canonicalJson,
  clone,
  compareCodePoints,
  emptyState,
  getPath,
  isPlainObject,
  renderKey,
  type StateKind
} from "./canonical.ts";
import { topicMatches, type Frame } from "./protocol.ts";

export type DeliveryKind = "ordered" | "snapshot" | "immediate";
export type OverflowPolicy = "drop-oldest" | "drop-newest" | "resync";
export type ResyncStrategy =
  | "none"
  | "resubscribe"
  | "snapshot-then-replay"
  | "refetch-then-replay"
  | "drop-and-refetch"
  | "reset-only";
export type ResyncReason =
  | "reconnect"
  | "auth"
  | "overflow"
  | "cursor-error"
  | "manual"
  | "visibility";

export type ReducerOperation =
  | "replace"
  | "upsert"
  | "insert"
  | "remove"
  | "patch"
  | "append"
  | "prepend"
  | "upsertAt"
  | "cursor"
  | "increment"
  | "reset";

export interface RuleDelivery {
  default: DeliveryKind;
  events?: Record<string, { kind: DeliveryKind; key?: string }>;
  batchWindowMs?: number;
  maxQueuedEvents?: number;
  maxQueuedBytes?: number;
  overflow?: OverflowPolicy;
  maxReplayEvents?: number;
}

export interface RuleState {
  kind: StateKind;
  key?: string;
  rows?: string;
  time?: string;
  order?: "append" | "prepend" | "asc" | "desc" | "insertion" | "sorted";
  cap?: number;
  cursor?: string;
  nextCursor?: string;
  prevCursor?: string;
  pageKey?: string;
  maxPages?: number;
  onMissing?: "ignore" | "insert" | "error";
}

export interface RuleOperation {
  event: string;
  op: ReducerOperation;
  rows?: string;
  row?: string;
  value?: string;
  key?: string;
  cursor?: string;
  nextCursor?: string;
  prevCursor?: string;
  fields?: string[];
  onMissing?: "ignore" | "insert" | "error";
  dedupe?: string;
}

export interface RuleResync {
  strategy: ResyncStrategy;
  operationId?: string;
  /**
   * JSONPath applied to a REST snapshot before it is fed to the rule's seed
   * operation. The WebSocket payload and REST response do not always share a
   * shape; `token_swaps` is the reference case.
   */
  snapshotSelect?: string;
  paramsFrom?: Record<string, string | null>;
  resetOn?: ResyncReason[];
  snapshotTimeoutMs?: number;
  retry?: number;
}

export interface LiveRule {
  id: string;
  version: number;
  topics: string[];
  identity: string[];
  paramsSchema?: string;
  auth?: "required" | "optional" | "none";
  delivery: RuleDelivery;
  state: RuleState;
  events: RuleOperation[];
  resync: RuleResync;
  diagnostics?: Record<string, unknown>;
}

export interface RuleApplication {
  state: unknown;
  rejected: number;
}

export class RuleRegistry {
  private readonly rules: LiveRule[] = [];

  constructor(rules: readonly LiveRule[] = []) {
    for (const rule of rules) this.register(rule);
  }

  register(rule: LiveRule): void {
    if (this.rules.some((candidate) => candidate.id === rule.id)) {
      throw new Error(`Duplicate live rule id ${rule.id}`);
    }
    this.rules.push(rule);
  }

  all(): readonly LiveRule[] {
    return this.rules;
  }

  resolve(topic: string): LiveRule | undefined {
    const exact = this.rules.find((rule) => rule.topics.includes(topic));
    if (exact) return exact;
    return this.rules.find((rule) => rule.topics.some((template) => topicMatches(template, topic)));
  }
}

export function deliveryKind(rule: LiveRule | undefined, event: string | undefined): DeliveryKind {
  if (!rule) return "ordered";
  const configured = event ? rule.delivery.events?.[event]?.kind : undefined;
  return configured ?? rule.delivery.default ?? "ordered";
}

export function snapshotKey(rule: LiveRule | undefined, frame: Frame): string {
  if (!rule) return "default";
  const configured =
    typeof frame.event === "string" ? rule.delivery.events?.[frame.event]?.key : undefined;
  if (!configured) return "default";
  if (configured === "window") {
    const windowId = isPlainObject(frame.meta) ? frame.meta.windowId : undefined;
    return typeof windowId === "string" ? windowId : "default";
  }
  if (configured === "state") return "state";
  return configured;
}

export function rowKey(row: unknown, rule: LiveRule | undefined, override?: string): string | undefined {
  const template = override ?? rule?.state.key ?? "id";
  return renderKey(template, row);
}

export function applyRuleEvent(
  state: unknown,
  rule: LiveRule | undefined,
  frame: Frame
): RuleApplication {
  if (!rule || rule.state.kind === "none") return { state, rejected: 0 };
  let current = state;
  let rejected = 0;
  const operations = rule.events.filter((operation) => operation.event === frame.event);
  for (const operation of operations) {
    const result = applyOperation(current, rule, frame, operation);
    current = result.state;
    rejected += result.rejected;
  }
  return { state: current, rejected };
}

function applyOperation(
  state: unknown,
  rule: LiveRule,
  frame: Frame,
  operation: RuleOperation
): RuleApplication {
  const kind = rule.state.kind;
  const rowsPath = operation.rows ?? rule.state.rows;
  const rows = rowsPath ? getPath(frame, rowsPath) : undefined;
  let rejected = 0;

  switch (operation.op) {
    case "replace": {
      if (kind === "single") {
        return { state: clone(getPath(frame, operation.value)), rejected };
      }
      if (kind === "counter") {
        return { state: clone(getPath(frame, operation.value) ?? {}), rejected };
      }
      if (kind === "page") {
        return {
          state: {
            rows: Array.isArray(rows) ? clone(rows) : [],
            cursor: clone(getPath(frame, operation.cursor ?? rule.state.cursor)) ?? null,
            nextCursor:
              clone(getPath(frame, operation.nextCursor ?? rule.state.nextCursor)) ?? null,
            prevCursor:
              clone(getPath(frame, operation.prevCursor ?? rule.state.prevCursor)) ?? null
          },
          rejected
        };
      }
      return { state: Array.isArray(rows) ? clone(rows) : [], rejected };
    }

    case "upsert": {
      const incomingRows = Array.isArray(rows)
        ? rows
        : operation.row
          ? [getPath(frame, operation.row)]
          : undefined;
      if (!Array.isArray(incomingRows)) return { state, rejected: rejected + 1 };
      if (kind === "page") {
        const page = state as { rows: unknown[] };
        const next = [...page.rows];
        for (const row of incomingRows) {
          const key = rowKey(row, rule, operation.key);
          if (key === undefined) {
            rejected++;
            continue;
          }
          const index = next.findIndex((item) => rowKey(item, rule, operation.key) === key);
          if (index >= 0) next[index] = clone(row);
          else next.unshift(clone(row));
        }
        return { state: { ...page, rows: next }, rejected };
      }
      if (kind !== "collection") return { state, rejected };
      const next = [...(state as unknown[])];
      for (const row of incomingRows) {
        const key = rowKey(row, rule, operation.key);
        if (key === undefined) {
          rejected++;
          continue;
        }
        const index = next.findIndex((item) => rowKey(item, rule, operation.key) === key);
        if (index >= 0) next[index] = clone(row);
        else next.unshift(clone(row));
      }
      const cap = rule.state.cap;
      return { state: cap && next.length > cap ? next.slice(0, cap) : next, rejected };
    }

    case "insert": {
      const incomingRows = Array.isArray(rows)
        ? rows
        : operation.row
          ? [getPath(frame, operation.row)]
          : undefined;
      if (!Array.isArray(incomingRows)) return { state, rejected: rejected + 1 };
      const next = [...(state as unknown[])];
      for (const row of incomingRows) {
        const key = rowKey(row, rule, operation.key);
        if (key === undefined) {
          rejected++;
          continue;
        }
        if (!next.some((item) => rowKey(item, rule, operation.key) === key)) {
          next.unshift(clone(row));
        }
      }
      return { state: next, rejected };
    }

    case "remove": {
      if (!Array.isArray(rows)) return { state, rejected: rejected + 1 };
      const keys = new Set<string | undefined>();
      for (const row of rows) {
        if (isPlainObject(row) && typeof row.id === "string") {
          const key = rowKey(row, rule, operation.key);
          if (key !== undefined) keys.add(key);
        } else if (typeof row === "string") {
          keys.add(row);
        }
      }
      if (kind === "page") {
        const page = state as { rows: unknown[] };
        return {
          state: {
            ...page,
            rows: page.rows.filter((row) => !keys.has(rowKey(row, rule, operation.key)))
          },
          rejected
        };
      }
      const current = state as unknown[];
      const next = current.filter((row) => !keys.has(rowKey(row, rule, operation.key)));
      return { state: next, rejected };
    }

    case "patch": {
      if (kind === "page" && operation.value && !Array.isArray(rows)) {
        const incoming = getPath(frame, operation.value);
        if (!isPlainObject(incoming)) return { state, rejected: rejected + 1 };
        return {
          state: { ...(state as Record<string, unknown>), ...clone(incoming) },
          rejected
        };
      }
      if (kind === "page" || kind === "collection") {
        if (!Array.isArray(rows)) return { state, rejected: rejected + 1 };
        const page = kind === "page" ? (state as { rows: Record<string, unknown>[] }) : undefined;
        const target = kind === "page" ? page!.rows : (state as Record<string, unknown>[]);
        const next = [...target];
        for (const incoming of rows) {
          if (!isPlainObject(incoming)) continue;
          const key = rowKey(incoming, rule, operation.key);
          if (key === undefined) {
            rejected++;
            continue;
          }
          const index = next.findIndex((item) => rowKey(item, rule, operation.key) === key);
          if (index < 0) {
            if (operation.onMissing === "insert" || rule.state.onMissing === "insert") {
              next.unshift(clone(incoming));
            }
            continue;
          }
          const patched = { ...next[index] };
          for (const [field, value] of Object.entries(incoming)) {
            if (operation.fields && !operation.fields.includes(field)) continue;
            patched[field] = clone(value);
          }
          next[index] = patched;
        }
        return kind === "page"
          ? { state: { ...page, rows: next }, rejected }
          : { state: next, rejected };
      }
      if (kind === "counter" || kind === "single") {
        const current = state as Record<string, unknown>;
        const patched = { ...current };
        const incoming = getPath(frame, operation.value);
        if (isPlainObject(incoming)) {
          for (const [field, value] of Object.entries(incoming)) {
            if (operation.fields && !operation.fields.includes(field)) continue;
            patched[field] = clone(value);
          }
        }
        return { state: patched, rejected };
      }
      return { state, rejected };
    }

    case "append":
    case "prepend": {
      if (!Array.isArray(rows)) return { state, rejected: rejected + 1 };
      const key = operation.dedupe ?? rule.state.key;
      let next = [...(state as unknown[])];
      if (key) {
        const incoming = new Set(rows.map((row) => rowKey(row, rule, key)));
        next = next.filter((row) => !incoming.has(rowKey(row, rule, key)));
      }
      next =
        operation.op === "prepend"
          ? [...rows.map((row) => clone(row)), ...next]
          : [...next, ...rows.map((row) => clone(row))];
      const cap = rule.state.cap;
      return { state: cap && next.length > cap ? next.slice(0, cap) : next, rejected };
    }

    case "upsertAt": {
      if (!Array.isArray(rows)) return { state, rejected: rejected + 1 };
      const timeField = rule.state.time ?? "time";
      const next = [...(state as unknown[])];
      for (const row of rows) {
        const time = Number(getPath(row, timeField));
        if (!Number.isFinite(time)) {
          rejected++;
          continue;
        }
        const index = next.findIndex((item) => Number(getPath(item, timeField)) === time);
        if (index >= 0) next[index] = clone(row);
        else {
          next.push(clone(row));
          next.sort((a, b) => Number(getPath(a, timeField)) - Number(getPath(b, timeField)));
        }
      }
      const cap = rule.state.cap;
      return { state: cap && next.length > cap ? next.slice(-cap) : next, rejected };
    }

    case "cursor": {
      if (kind !== "page" && kind !== "pages") return { state, rejected };
      const page = { ...(state as Record<string, unknown>) };
      if (operation.cursor) page.cursor = clone(getPath(frame, operation.cursor)) ?? null;
      if (operation.nextCursor) {
        page.nextCursor = clone(getPath(frame, operation.nextCursor)) ?? null;
      }
      if (operation.prevCursor) {
        page.prevCursor = clone(getPath(frame, operation.prevCursor)) ?? null;
      }
      return { state: page, rejected };
    }

    case "increment": {
      if (kind !== "counter") return { state, rejected };
      const current = { ...(state as Record<string, number>) };
      const incoming = getPath(frame, operation.value);
      if (isPlainObject(incoming)) {
        for (const [field, value] of Object.entries(incoming)) {
          if (typeof value === "number") current[field] = (current[field] ?? 0) + value;
          else if (typeof value === "string" || typeof value === "boolean") {
            (current as Record<string, unknown>)[field] = value;
          }
        }
      }
      return { state: current, rejected };
    }

    case "reset":
      return { state: emptyState(kind), rejected };

    default:
      return { state, rejected };
  }
}

const SEED_OPERATIONS = new Set<ReducerOperation>([
  "replace",
  "prepend",
  "append",
  "upsertAt",
  "upsert",
  "insert"
]);

/**
 * Build reducer state directly from a REST snapshot. Bootstrap and refetch use
 * this so every state kind can be seeded, including rules that only declare
 * `prepend` or `upsertAt` operations.
 */
export function seedRuleState(
  rule: LiveRule | undefined,
  snapshot: unknown,
  select?: (snapshot: unknown) => unknown
): unknown {
  if (!rule) return snapshot;
  const selected = select
    ? select(snapshot)
    : typeof rule.resync.snapshotSelect === "string" && rule.resync.snapshotSelect.length > 0
      ? getPath(snapshot, rule.resync.snapshotSelect)
      : snapshot;
  const operation =
    rule.events.find((candidate) => candidate.op === "replace") ??
    rule.events.find((candidate) => SEED_OPERATIONS.has(candidate.op));
  const state = emptyState(rule.state.kind);
  if (!operation) return state;
  return applyRuleEvent(state, rule, { event: operation.event, data: selected }).state;
}

export function canonicalRuleState(state: unknown, rule: LiveRule | undefined): unknown {
  const kind = rule?.state.kind ?? "none";
  if (kind === "collection") {
    return [...((state as unknown[]) ?? [])].sort((a, b) => {
      const left = rowKey(a, rule) ?? "";
      const right = rowKey(b, rule) ?? "";
      return compareCodePoints(left, right);
    });
  }
  if (kind === "timeseries") {
    const time = rule?.state.time ?? "time";
    return [...((state as unknown[]) ?? [])].sort(
      (a, b) => Number(getPath(a, time)) - Number(getPath(b, time))
    );
  }
  return clone(state);
}

export function ruleKey(rule: LiveRule, params: Record<string, unknown> | undefined): string {
  const identity: Record<string, unknown> = {};
  for (const field of rule.identity) identity[field] = params?.[field];
  return `${rule.id}:${canonicalJson(identity)}`;
}
