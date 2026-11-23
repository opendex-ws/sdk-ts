import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdir, readFile, readdir, writeFile } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import {
  FakeTransport,
  ManualClock,
  RealtimeSession,
  canonicalJson,
  canonicalRuleState,
  type LiveRule,
  type ProtocolEvent,
  type RealtimeEvent,
  type Subscription,
  type TopicMetadata
} from "../index.ts";

const HERE = dirname(fileURLToPath(import.meta.url));
const FIXTURE_DIR = resolve(HERE, "../../../../ir/conformance");

const DEFAULTS = {
  commandTimeoutMs: 10_000,
  reconnectDelayMs: 500,
  maxReconnectAttempts: 5,
  batchWindowMs: 0,
  maxQueuedEvents: 1000,
  snapshotTimeoutMs: 10_000,
  livenessTimeoutMs: 30_000
};

interface FixtureStep {
  action: string;
  [key: string]: any;
}

interface Fixture {
  version: number;
  name: string;
  description: string;
  topics: Array<TopicMetadata & { name: string }>;
  config?: Partial<typeof DEFAULTS>;
  rule?: LiveRule;
  steps: FixtureStep[];
}

function placeholder(harness: RuntimeHarness, expected: unknown, actual: unknown): boolean | undefined {
  if (typeof expected !== "string" || !expected.startsWith("$")) return undefined;
  if (expected === "$any") return actual !== undefined;
  if (expected === "$notNull") return actual !== null && actual !== undefined;
  if (expected === "$lastRequestId") return actual === harness.lastRequestId();
  if (expected.startsWith("$requestId:")) {
    return actual === harness.handles.get(expected.slice("$requestId:".length))?.requestId;
  }
  if (expected.startsWith("$subId:")) {
    return actual === harness.handles.get(expected.slice("$subId:".length))?.subId;
  }
  return undefined;
}

function matches(
  harness: RuntimeHarness,
  expected: unknown,
  actual: unknown,
  mode: "subset" | "exact" = "subset"
): boolean {
  const resolved = placeholder(harness, expected, actual);
  if (resolved !== undefined) return resolved;
  if (Array.isArray(expected)) {
    if (!Array.isArray(actual) || expected.length !== actual.length) return false;
    return expected.every((value, index) => matches(harness, value, actual[index], "exact"));
  }
  if (expected !== null && typeof expected === "object") {
    if (actual === null || typeof actual !== "object" || Array.isArray(actual)) return false;
    const expectedRecord = expected as Record<string, unknown>;
    const actualRecord = actual as Record<string, unknown>;
    for (const [key, value] of Object.entries(expectedRecord)) {
      if (!(key in actualRecord)) return false;
      if (!matches(harness, value, actualRecord[key], mode)) return false;
    }
    if (mode === "exact") {
      const expectedKeys = Object.keys(expectedRecord).sort().join("\u0000");
      const actualKeys = Object.keys(actualRecord).sort().join("\u0000");
      if (expectedKeys !== actualKeys) return false;
    }
    return true;
  }
  return Object.is(expected, actual);
}

class RuntimeHarness {
  readonly fake = new FakeTransport();
  readonly clock = new ManualClock();
  readonly runtime: RealtimeSession;
  readonly handles = new Map<string, Subscription>();
  readonly events = new Map<string, RealtimeEvent[]>();
  readonly protocol: ProtocolEvent[] = [];
  readonly protocolLog: ProtocolEvent[] = [];
  readonly traceEvents: Record<string, unknown[]> = {};
  sentIndex = 0;
  snapshotRequest: { operationId?: string; params: Record<string, unknown> } | undefined;
  private snapshotResolve: ((data: unknown) => void) | undefined;
  private counter = 0;

  constructor(fixture: Fixture) {
    this.runtime = new RealtimeSession({
      transport: this.fake,
      rules: fixture.rule ? [fixture.rule] : [],
      topics: Object.fromEntries(fixture.topics.map((topic) => [topic.name, topic])),
      clock: this.clock,
      config: fixture.config,
      requestIdFactory: (kind) => `${kind}-${++this.counter}`,
      snapshotProvider: (operationId, params) => {
        this.snapshotRequest = { operationId, params };
        return new Promise((resolveSnapshot) => {
          this.snapshotResolve = resolveSnapshot;
        });
      }
    });
    this.runtime.onProtocolEvent((event) => {
      this.protocolLog.push(event);
      this.protocol.push(event);
    });
  }

  get sent(): Array<Record<string, unknown>> {
    return this.fake.sentFrames;
  }

  lastRequestId(): string | undefined {
    for (let index = this.sent.length - 1; index >= 0; index--) {
      if (typeof this.sent[index].requestId === "string") return this.sent[index].requestId as string;
    }
    return undefined;
  }

  subscribe(step: FixtureStep): Subscription {
    const handle = this.runtime.subscribe({
      topic: step.topic,
      keyParams: step.keyParams,
      params: step.params
    });
    this.handles.set(step.id, handle);
    const events: RealtimeEvent[] = [];
    this.events.set(step.id, events);
    this.traceEvents[step.id] = [];
    handle.onEvent((event) => {
      events.push(event);
      this.traceEvents[step.id].push({
        topic: event.topic,
        event: event.event,
        eventType: event.eventType,
        data: event.data,
        meta: event.meta
      });
    });
    handle.ready.catch(() => undefined);
    return handle;
  }

  unsubscribe(id: string): void {
    void this.handles.get(id)?.unsubscribe();
  }

  updateParams(id: string, params: Record<string, unknown>): void {
    void this.handles.get(id)?.updateParams(params);
  }

  auth(token: string): void {
    void this.runtime.auth(token);
  }

  deauth(): void {
    void this.runtime.deauth();
  }

  ping(): void {
    void this.runtime.ping();
  }

  receive(frame: Record<string, unknown>): void {
    this.runtime.receive(frame);
  }

  transportClose(code: number, reason: string): void {
    this.runtime.transportClose(code, reason);
  }

  advanceTime(ms: number): void {
    this.clock.advance(ms);
  }

  flush(): void {
    this.runtime.flushAll();
  }

  provideSnapshot(data: unknown): Promise<void> {
    if (!this.snapshotResolve) throw new Error("no pending snapshot request");
    const resolveSnapshot = this.snapshotResolve;
    this.snapshotResolve = undefined;
    resolveSnapshot(data);
    return Promise.resolve();
  }

  canonicalState(handle: Subscription): unknown {
    return canonicalRuleState(handle.entry.state, handle.entry.rule);
  }

  expectResync(expected: { reason?: string; replayed?: number; dropped?: number }): void {
    const index = this.protocol.findIndex((event) => event.type === "resync");
    if (index < 0) {
      throw new Error(`no resync event; protocol=${JSON.stringify(this.protocol)}`);
    }
    const [event] = this.protocol.splice(index, 1) as [Extract<ProtocolEvent, { type: "resync" }>];
    if (expected.reason !== undefined && event.reason !== expected.reason) {
      throw new Error(`resync reason ${event.reason} != ${expected.reason}`);
    }
    if (expected.replayed !== undefined && event.replayed !== expected.replayed) {
      throw new Error(`resync replayed ${event.replayed} != ${expected.replayed}`);
    }
    if (expected.dropped !== undefined && event.dropped !== expected.dropped) {
      throw new Error(`resync dropped ${event.dropped} != ${expected.dropped}`);
    }
  }

  resolveInbound(value: unknown): unknown {
    if (typeof value === "string") {
      if (value === "$lastRequestId") return this.lastRequestId();
      if (value.startsWith("$requestId:")) {
        return this.handles.get(value.slice("$requestId:".length))?.requestId;
      }
      if (value.startsWith("$subId:")) {
        return this.handles.get(value.slice("$subId:".length))?.subId;
      }
      return value;
    }
    if (Array.isArray(value)) return value.map((item) => this.resolveInbound(item));
    if (value !== null && typeof value === "object") {
      return Object.fromEntries(
        Object.entries(value as Record<string, unknown>).map(([key, item]) => [
          key,
          this.resolveInbound(item)
        ])
      );
    }
    return value;
  }
}

function runStep(harness: RuntimeHarness, step: FixtureStep): Promise<void> | void {
  switch (step.action) {
    case "subscribe":
      harness.subscribe(step);
      return;
    case "unsubscribe":
      harness.unsubscribe(step.id);
      return;
    case "updateParams":
      harness.updateParams(step.id, step.params);
      return;
    case "auth":
      harness.auth(step.token);
      return;
    case "deauth":
      harness.deauth();
      return;
    case "ping":
      harness.ping();
      return;
    case "receive":
      harness.receive(harness.resolveInbound(step.frame) as Record<string, unknown>);
      return;
    case "transportClose":
      harness.transportClose(step.code ?? 1006, step.reason ?? "closed");
      return;
    case "advanceTime":
      harness.advanceTime(step.ms);
      return;
    case "flush":
      harness.flush();
      return;
    case "provideSnapshot":
      return harness.provideSnapshot(step.data);
    case "expectSend": {
      const actual = harness.sent[harness.sentIndex];
      assert.ok(actual !== undefined, "expected an outbound frame but none remained");
      harness.sentIndex += 1;
      assert.ok(
        matches(harness, step.frame, actual, step.match ?? "subset"),
        `outbound frame mismatch\n  expected ${JSON.stringify(step.frame)}\n  actual   ${JSON.stringify(actual)}`
      );
      return;
    }
    case "expectNoSend":
      assert.equal(harness.sentIndex, harness.sent.length, "expected no unconsumed outbound frame");
      return;
    case "expectSubscribeResult": {
      const handle = harness.handles.get(step.id);
      assert.ok(handle, `unknown handle ${step.id}`);
      assert.equal(handle.status, step.ok ? "ready" : "error");
      return;
    }
    case "expectSubscribeError": {
      const handle = harness.handles.get(step.id);
      assert.ok(handle, `unknown handle ${step.id}`);
      assert.equal(handle.status, "error");
      assert.equal(handle.error?.code, step.code);
      return;
    }
    case "expectEvent": {
      const events = step.target === "*" ? harness.protocol : harness.events.get(step.target);
      assert.ok(events, `unknown event target ${step.target}`);
      const actual = events.shift();
      assert.ok(actual !== undefined, `expected event for ${step.target} but none remained`);
      assert.ok(
        matches(harness, step.event, actual, step.match ?? "subset"),
        `event mismatch for ${step.target}\n  expected ${JSON.stringify(step.event)}\n  actual   ${JSON.stringify(actual)}`
      );
      return;
    }
    case "expectNoEvent": {
      const events = step.target === "*" ? harness.protocol : harness.events.get(step.target);
      assert.ok(events, `unknown event target ${step.target}`);
      assert.equal(events.length, 0, `expected no event for ${step.target}: ${JSON.stringify(events[0])}`);
      return;
    }
    case "expectState": {
      const handle = harness.handles.get(step.id);
      assert.ok(handle, `unknown handle ${step.id}`);
      const actual = harness.canonicalState(handle);
      assert.equal(
        canonicalJson(actual),
        canonicalJson(step.state),
        `state mismatch for ${step.id}\n  expected ${canonicalJson(step.state)}\n  actual   ${canonicalJson(actual)}`
      );
      return;
    }
    case "expectClosed": {
      const handle = harness.handles.get(step.id);
      assert.ok(handle, `unknown handle ${step.id}`);
      assert.equal(handle.status, "closed");
      assert.equal(handle.closeReason, step.reason);
      return;
    }
    case "expectSystemSubscription":
      assert.ok(
        harness.runtime.systemSubscriptions.some(
          (subscription) =>
            subscription.topic === step.topic && subscription.subId === step.subId
        )
      );
      return;
    case "expectSystemSubscriptions":
      assert.equal(harness.runtime.systemSubscriptions.length, step.count);
      return;
    case "expectDiagnostics": {
      const actual = harness.runtime.diagnostics();
      assert.ok(
        matches(harness, step.diagnostics, actual, "subset"),
        `diagnostics mismatch\n  expected ${JSON.stringify(step.diagnostics)}\n  actual   ${JSON.stringify(actual)}`
      );
      return;
    }
    case "expectSnapshotRequest":
      assert.ok(harness.snapshotRequest, "expected a snapshot request");
      assert.equal(canonicalJson(harness.snapshotRequest.params), canonicalJson(step.params));
      return;
    case "expectResync":
      harness.expectResync(step);
      return;
    default:
      throw new Error(`unknown action ${step.action}`);
  }
}

async function fixtureFiles(): Promise<string[]> {
  const files = await readdir(FIXTURE_DIR);
  return files
    .filter((file) => file.endsWith(".json") && file !== "fixture.schema.json")
    .sort()
    .map((file) => join(FIXTURE_DIR, file));
}

test("realtime runtime passes every conformance fixture", async () => {
  const files = await fixtureFiles();
  assert.ok(files.length >= 10);
  const traces: Record<string, string> = {};
  for (const file of files) {
    const fixture = JSON.parse(await readFile(file, "utf8")) as Fixture;
    const harness = new RuntimeHarness(fixture);
    await harness.runtime.connect();
    for (let index = 0; index < fixture.steps.length; index++) {
      try {
        await runStep(harness, fixture.steps[index]);
      } catch (error) {
        throw new Error(`${fixture.name} step ${index + 1} (${fixture.steps[index].action}): ${String(error)}`);
      }
    }
    const states = Object.fromEntries(
      [...harness.handles].map(([id, handle]) => [id, handle.canonicalSnapshot()])
    );
    const trace = {
      events: harness.traceEvents,
      states
    };
    traces[fixture.name] = createHash("sha256").update(canonicalJson(trace)).digest("hex");
  }

  const traceDirectory = process.env.REALTIME_TRACE_DIR;
  if (traceDirectory) {
    await mkdir(traceDirectory, { recursive: true });
    await writeFile(
      join(traceDirectory, "typescript.json"),
      JSON.stringify({ fixtures: traces }, null, 2)
    );
  }
});
