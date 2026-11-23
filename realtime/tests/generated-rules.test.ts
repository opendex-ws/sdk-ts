import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

import { STANDARD_RULES } from "../index.ts";

test("generated standard rules match ir/live-rules.json", async () => {
  const source = JSON.parse(
    await readFile(new URL("../../../../ir/live-rules.json", import.meta.url), "utf8")
  );
  assert.deepEqual(STANDARD_RULES, source);
});
