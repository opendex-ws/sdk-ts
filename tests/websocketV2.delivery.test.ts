import assert from "node:assert/strict";
import { readdir, readFile } from "node:fs/promises";
import path from "node:path";
import test from "node:test";

const resourcesRoot = new URL("../api/resources", import.meta.url);

async function readTypescriptFiles(directory: string): Promise<Array<{ path: string; contents: string }>> {
    const entries = await readdir(directory, { withFileTypes: true });
    const files = await Promise.all(
        entries.map(async (entry) => {
            const entryPath = path.join(directory, entry.name);
            if (entry.isDirectory()) {
                return readTypescriptFiles(entryPath);
            }

            if (!entry.isFile() || !entry.name.endsWith(".ts")) {
                return [];
            }

            return [{ path: entryPath, contents: await readFile(entryPath, "utf8") }];
        }),
    );

    return files.flat();
}

test("sg-8mea: generated REST resources do not expose MVP-out-of-scope *Live helpers", async () => {
    const files = await readTypescriptFiles(resourcesRoot.pathname);
    const offenders = files
        .filter((file) => !file.path.includes("/websocketV2/"))
        .flatMap((file) => {
            const matches = file.contents.match(/\b[A-Za-z_$][\w$]*Live\b/g) ?? [];
            return matches.map((match) => `${path.relative(process.cwd(), file.path)}:${match}`);
        });

    assert.deepEqual(offenders, []);
});
