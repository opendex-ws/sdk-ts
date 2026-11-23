import { isPlainObject } from "./canonical.ts";

export type Frame = Record<string, unknown>;

export interface AckWindow {
  windowId: string;
  mode?: "fixed" | "live";
  startCursor?: string | null;
  endCursor?: string | null;
}

export function windowIdOf(frame: Frame): string | undefined {
  const meta = isPlainObject(frame.meta) ? frame.meta : undefined;
  const direct = meta?.windowId;
  if (typeof direct === "string") return direct;
  const nested = isPlainObject(meta?.window) ? meta.window : undefined;
  return typeof nested?.windowId === "string" ? nested.windowId : undefined;
}

export function endCursorOf(frame: Frame): string | undefined {
  const meta = isPlainObject(frame.meta) ? frame.meta : undefined;
  const direct = meta?.endCursor;
  if (typeof direct === "string") return direct;
  const nested = isPlainObject(meta?.window) ? meta.window : undefined;
  return typeof nested?.endCursor === "string" ? nested.endCursor : undefined;
}

export function normalizeWindows(windows: unknown): Record<string, AckWindow> {
  if (!isPlainObject(windows)) return {};
  const out: Record<string, AckWindow> = {};
  for (const [topic, value] of Object.entries(windows)) {
    if (!isPlainObject(value)) continue;
    if (typeof value.windowId !== "string") continue;
    out[topic] = {
      windowId: value.windowId,
      mode: value.mode === "fixed" || value.mode === "live" ? value.mode : undefined,
      startCursor:
        value.startCursor === null || typeof value.startCursor === "string"
          ? value.startCursor
          : undefined,
      endCursor:
        value.endCursor === null || typeof value.endCursor === "string"
          ? value.endCursor
          : undefined
    };
  }
  return out;
}

export function collectTopics(
  value: unknown,
  out: Set<string> = new Set(),
  seen: Set<object> = new Set()
): Set<string> {
  if (value === null || typeof value !== "object" || seen.has(value)) return out;
  seen.add(value);
  if (Array.isArray(value)) {
    for (const item of value) collectTopics(item, out, seen);
    return out;
  }
  const topic = (value as Record<string, unknown>).topic;
  if (typeof topic === "string") out.add(topic);
  for (const child of Object.values(value as Record<string, unknown>)) {
    collectTopics(child, out, seen);
  }
  return out;
}

export function topicMatches(template: string, topic: string): boolean {
  if (template === topic) return true;
  const templateParts = template.split(":");
  const topicParts = topic.split(":");
  if (templateParts.length !== topicParts.length) return false;
  for (let index = 0; index < templateParts.length; index++) {
    const expected = templateParts[index];
    if (expected === "*") continue;
    if (expected.startsWith("{") && expected.endsWith("}")) continue;
    if (expected !== topicParts[index]) return false;
  }
  return true;
}

export function readMessageWindowId(message: Frame): string | undefined {
  return windowIdOf(message);
}
