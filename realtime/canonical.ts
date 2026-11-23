const textEncoder = new TextEncoder();

export function compareCodePoints(left: string, right: string): number {
  const a = Array.from(left);
  const b = Array.from(right);
  const length = Math.min(a.length, b.length);
  for (let index = 0; index < length; index++) {
    const ac = a[index].codePointAt(0) ?? 0;
    const bc = b[index].codePointAt(0) ?? 0;
    if (ac !== bc) return ac - bc;
  }
  return a.length - b.length;
}

export function sortValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sortValue);
  if (value !== null && typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(value as Record<string, unknown>).sort(compareCodePoints)) {
      out[key] = sortValue((value as Record<string, unknown>)[key]);
    }
    return out;
  }
  return value;
}

export function canonicalJson(value: unknown): string {
  return JSON.stringify(sortValue(value));
}

export function deepEqual(left: unknown, right: unknown): boolean {
  if (Object.is(left, right)) return true;
  if (Array.isArray(left)) {
    if (!Array.isArray(right) || left.length !== right.length) return false;
    for (let index = 0; index < left.length; index++) {
      if (!deepEqual(left[index], right[index])) return false;
    }
    return true;
  }
  if (isPlainObject(left)) {
    if (!isPlainObject(right)) return false;
    const leftKeys = Object.keys(left);
    if (leftKeys.length !== Object.keys(right).length) return false;
    for (const key of leftKeys) {
      if (!(key in right) || !deepEqual(left[key], right[key])) return false;
    }
    return true;
  }
  return false;
}

/**
 * Structural clone for JSON-shaped values.
 *
 * The realtime reducer owns mutable plain objects/arrays. A recursive copy is
 * cheaper than JSON.parse(JSON.stringify(...)) and keeps undefined object keys
 * out of snapshots, matching the previous JSON semantics.
 */
export function clone<T>(value: T): T {
  if (value === null || typeof value !== "object") return value;
  if (Array.isArray(value)) return value.map((item) => clone(item)) as T;
  const out: Record<string, unknown> = {};
  for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
    if (item !== undefined) out[key] = clone(item);
  }
  return out as T;
}

export function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

export function getPath(root: unknown, path: string | undefined): unknown {
  if (!path) return undefined;
  let normalized = path;
  if (!normalized.startsWith("$") && !normalized.startsWith(".") && !normalized.startsWith("[")) {
    normalized = `.${normalized}`;
  }
  let current: unknown = root;
  let index = normalized.startsWith("$") ? 1 : 0;
  while (index < normalized.length) {
    const char = normalized[index];
    if (char === ".") {
      const start = ++index;
      while (index < normalized.length && normalized[index] !== "." && normalized[index] !== "[") {
        index++;
      }
      const key = normalized.slice(start, index);
      if (!isPlainObject(current) && !Array.isArray(current)) return undefined;
      current = (current as Record<string, unknown>)[key];
    } else if (char === "[") {
      const end = normalized.indexOf("]", index);
      if (end < 0) return undefined;
      const key = normalized.slice(index + 1, end);
      if (!Array.isArray(current)) return undefined;
      current = current[Number(key)];
      index = end + 1;
    } else {
      return undefined;
    }
  }
  return current;
}

export function scalarKey(value: unknown): string | undefined {
  if (value === null || value === undefined) return undefined;
  if (typeof value === "string") return value;
  if (typeof value === "number" || typeof value === "boolean") return String(value);
  return canonicalJson(value);
}

export function renderKey(template: string | undefined, row: unknown): string | undefined {
  if (!template) return undefined;
  if (!template.includes("{")) return scalarKey(getPath(row, template));
  let out = "";
  for (let index = 0; index < template.length; index++) {
    const char = template[index];
    if (char === "{" && template[index + 1] === "{") {
      out += "{";
      index++;
      continue;
    }
    if (char === "}" && template[index + 1] === "}") {
      out += "}";
      index++;
      continue;
    }
    if (char === "{") {
      const end = template.indexOf("}", index + 1);
      if (end < 0) throw new Error(`Unclosed key template: ${template}`);
      const part = scalarKey(getPath(row, template.slice(index + 1, end)));
      if (part === undefined) return undefined;
      out += part;
      index = end;
      continue;
    }
    out += char;
  }
  return out;
}

export type StateKind =
  | "none"
  | "single"
  | "collection"
  | "log"
  | "timeseries"
  | "page"
  | "pages"
  | "counter";

export function emptyState(kind: StateKind | undefined): unknown {
  switch (kind) {
    case "single":
      return null;
    case "collection":
    case "log":
    case "timeseries":
    case "pages":
      return [];
    case "page":
      return { rows: [], cursor: null, nextCursor: null, prevCursor: null };
    case "counter":
      return {};
    case "none":
    default:
      return null;
  }
}


/** Estimate UTF-8 JSON size without serializing the value. */
export function estimateJsonBytes(value: unknown): number {
  if (value === null) return 4;
  if (typeof value === "string") return textEncoder.encode(value).length + 2;
  if (typeof value === "boolean") return value ? 4 : 5;
  if (typeof value === "number") return String(value).length;
  if (Array.isArray(value)) {
    let total = 2;
    for (let index = 0; index < value.length; index++) {
      if (index > 0) total += 1;
      total += estimateJsonBytes(value[index]);
    }
    return total;
  }
  if (typeof value === "object") {
    let total = 2;
    let first = true;
    for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
      if (!first) total += 1;
      first = false;
      total += textEncoder.encode(key).length + 3 + estimateJsonBytes(item);
    }
    return total;
  }
  return 0;
}
