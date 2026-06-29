import assert from "node:assert/strict";
import test from "node:test";

import type { OpendexApiClient } from "../Client.js";
import { HttpResponsePromise, Page, unknownRawResponse } from "../core/index.js";

type Assert<T extends true> = T;
type IsAssignable<From, To> = From extends To ? true : false;

type ScannerTokensPage = Awaited<ReturnType<OpendexApiClient["scannerV2"]["scannerTokens"]>>;
type _ScannerTokensPageHasPrevious = Assert<IsAssignable<ScannerTokensPage["hasPreviousPage"], () => boolean>>;
type _ScannerTokensPageLoadsPrevious = Assert<
    IsAssignable<ScannerTokensPage["getPreviousPage"], () => Promise<ScannerTokensPage>>
>;

interface ResponsePage {
    items: number[];
    nextCursor?: string;
    prevCursor?: string;
}

test("bidirectional cursor pages expose and load previous pages", async () => {
    const page = new Page<number, ResponsePage>({
        response: { items: [2], nextCursor: "next", prevCursor: "previous" },
        rawResponse: unknownRawResponse,
        hasNextPage: (response) => response.nextCursor != null && response.nextCursor !== "",
        hasPreviousPage: (response) => response.prevCursor != null && response.prevCursor !== "",
        getItems: (response) => response.items,
        loadPage: () =>
            HttpResponsePromise.fromResult({
                data: { items: [3], prevCursor: "previous" },
                rawResponse: unknownRawResponse,
            }),
        loadPreviousPage: () =>
            HttpResponsePromise.fromResult({
                data: { items: [1], nextCursor: "next" },
                rawResponse: unknownRawResponse,
            }),
    });

    assert.equal(page.hasNextPage(), true);
    assert.equal(page.hasPreviousPage(), true);

    await page.getPreviousPage();

    assert.deepEqual(page.data, [1]);
    assert.equal(page.hasNextPage(), true);
    assert.equal(page.hasPreviousPage(), false);
    await assert.rejects(() => page.getPreviousPage(), /No previous page available/);
});
