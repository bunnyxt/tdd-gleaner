import test from "node:test";
import assert from "node:assert/strict";
import { handler } from "../workers/discovery/index.mjs";

const up = { route: "uploader", headers: { "User-Agent": "Example", Cookie: "ignored" },
  queryStringParameters: { mid: "99", pn: "1", ps: "30", keywords: "", orderby: "senddate" } };
const search = { ...up, route: "keyword", queryStringParameters: {
  search_type: "video", order: "pubdate", page_size: "30", page: "1",
  keyword: "Example & sample", pubtime_begin_s: "100", pubtime_end_s: "105" } };

test("rejects extra parameters, missing user agents and unknown routes locally", async t => {
  const request = t.mock.method(globalThis, "fetch", () => { throw Error(); });
  for (const event of [{}, { ...up, route: "https://example.invalid/" },
    { ...up, headers: {} }, { ...up, queryStringParameters: { ...up.queryStringParameters, url: "x" } },
    { ...search, queryStringParameters: { ...search.queryStringParameters, page: "-1" } }]) {
    assert.equal((await handler(event)).statusCode, 400);
  }
  assert.equal(request.mock.callCount(), 0);
});

test("preserves status and bytes and never forwards caller credentials", async t => {
  const request = t.mock.method(globalThis, "fetch", async () => new Response("sample", { status: 412 }));
  const result = await handler(up);
  assert.equal(result.statusCode, 412);
  assert.equal(Buffer.from(result.body, "base64").toString(), "sample");
  const [url, options] = request.mock.calls[0].arguments;
  assert.equal(url.pathname, "/x/series/recArchivesByKeywords");
  assert.equal(options.redirect, "manual");
  assert.equal(options.headers.Cookie, undefined);
  assert.equal(options.headers["User-Agent"], "Example");
});

test("preserves a rejection even when the response body is unavailable", async t => {
  t.mock.method(globalThis, "fetch", async () => ({
    status: 429, body: { async *[Symbol.asyncIterator]() { throw Error(); } },
  }));
  assert.equal((await handler(search)).statusCode, 429);
});

test("probe returns only counts and a digest", async t => {
  const request = t.mock.method(globalThis, "fetch", async () => Response.json({
    code: 0, data: { result: [{ aid: 123, pubdate: 101 }], page: 1, numResults: 1 },
  }));
  const result = await handler({ ...search, probe: true });
  assert.equal(result.valid, 1);
  assert.equal(result.body, undefined);
  assert.equal(request.mock.calls[0].arguments[0].searchParams.get("keyword"), "Example & sample");
});
