import test from "node:test";
import assert from "node:assert/strict";
import { createHash, randomBytes } from "node:crypto";
import { handler } from "../workers/discovery/index.mjs";

const token = randomBytes(32).toString("hex");
const digest = createHash("sha256").update(token).digest("hex");
process.env.DISCOVERY_WORKER_TOKEN_SHA256 = digest;
const headers = { "user-agent": "Example", authorization: "Bearer " + token, cookie: "ignored" };
const up = { version: "2.0", rawPath: "/", requestContext: { http: { method: "GET" } },
  headers, rawQueryString: "mid=99&pn=1&ps=30&keywords=&orderby=senddate" };
const search = { ...up, rawQueryString: new URLSearchParams({
  search_type: "video", order: "pubdate", page_size: "30", page: "1",
  keyword: "Example + & Ω", pubtime_begin_s: "100", pubtime_end_s: "105" }).toString() };

test("rejects missing or incorrect credentials before contacting the upstream", async t => {
  const request = t.mock.method(globalThis, "fetch", () => { throw Error(); });
  for (const authorization of [undefined, "Bearer " + digest, "Bearer " + "Z".repeat(64), token]) {
    assert.equal((await handler({ ...up, headers: { ...headers, authorization } })).statusCode, 403);
  }
  delete process.env.DISCOVERY_WORKER_TOKEN_SHA256;
  try {
    assert.equal((await handler(up)).statusCode, 403);
  } finally {
    process.env.DISCOVERY_WORKER_TOKEN_SHA256 = digest;
  }
  assert.equal(request.mock.callCount(), 0);
});

test("allows only the first page of a date-free publication search", async t => {
  const request = t.mock.method(globalThis, "fetch", async () => Response.json({ code: 0 }));
  const params = new URLSearchParams(search.rawQueryString);
  params.delete("pubtime_begin_s");
  const run = () => handler({ ...search, rawQueryString: params.toString() });
  assert.equal((await run()).statusCode, 400);
  params.delete("pubtime_end_s");
  assert.equal((await run()).statusCode, 200);
  params.set("page", "2");
  assert.equal((await run()).statusCode, 400);
  assert.equal(request.mock.callCount(), 1);
});

test("allows only GET on the root with one valid query and a user agent", async t => {
  const request = t.mock.method(globalThis, "fetch", () => { throw Error(); });
  for (const changes of [{ rawPath: "/other" }, { body: "{}" },
    { requestContext: { http: { method: "POST" } } }, { headers: { authorization: headers.authorization } },
    { rawQueryString: up.rawQueryString + "&url=x" }, { rawQueryString: up.rawQueryString + "&mid=88" },
    { rawQueryString: search.rawQueryString.replace("page=1", "page=-1") }]) {
    assert.equal((await handler({ ...up, ...changes })).statusCode, 400);
  }
  assert.equal(request.mock.callCount(), 0);
});

test("keeps empty uploader parameters, status and bytes, and never forwards credentials", async t => {
  const request = t.mock.method(globalThis, "fetch", async () => new Response("sample", { status: 412 }));
  const result = await handler(up);
  assert.equal(result.statusCode, 412);
  assert.equal(result.isBase64Encoded, true);
  assert.equal(Buffer.from(result.body, "base64").toString(), "sample");
  const [url, options] = request.mock.calls[0].arguments;
  assert.equal(url.pathname, "/x/series/recArchivesByKeywords");
  assert.equal(url.searchParams.get("keywords"), "");
  assert.equal(options.redirect, "manual");
  const forwarded = new Headers(options.headers);
  assert.equal(forwarded.get("cookie"), null);
  assert.equal(forwarded.get("authorization"), null);
  assert.equal(forwarded.get("user-agent"), "Example");
});

test("preserves a rejection even when the response body is unavailable", async t => {
  t.mock.method(globalThis, "fetch", async () => ({
    status: 429, body: { async *[Symbol.asyncIterator]() { throw Error(); } },
  }));
  assert.equal((await handler(search)).statusCode, 429);
});

test("maps encoded keywords to the search endpoint and preserves business codes", async t => {
  const request = t.mock.method(globalThis, "fetch", async () => Response.json({ code: -352 }));
  const result = await handler(search);
  assert.equal(result.statusCode, 200);
  assert.equal(JSON.parse(Buffer.from(result.body, "base64")).code, -352);
  const [url] = request.mock.calls[0].arguments;
  assert.equal(url.pathname, "/x/web-interface/search/type");
  assert.equal(url.searchParams.get("keyword"), "Example + & Ω");
});

test("the alternate search path takes only keyword queries and preserves refusal status", async t => {
  const request = t.mock.method(globalThis, "fetch", async () => new Response("limited", { status: 429 }));
  assert.equal((await handler({ ...up, rawPath: "/search-wbi" })).statusCode, 400);
  assert.equal((await handler({ ...search, rawPath: "/search-wbi" })).statusCode, 429);
  assert.equal(request.mock.callCount(), 1);
  assert.equal(request.mock.calls[0].arguments[0].pathname, "/x/web-interface/wbi/search/type");
});
