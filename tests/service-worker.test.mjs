import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import https from "node:https";
import { Readable } from "node:stream";
import test from "node:test";
import { handler } from "../gleaner/service/bilibili/workers/aws.js";
import { bilibili } from "../gleaner/service/bilibili/workers/index.js";

const search = "/x/web-interface/wbi/search/type";
const uploads = "/x/series/recArchivesByKeywords";
const view = "/x/web-interface/view";
const tags = "/x/tag/archive/tags";
const window = "search_type=video&keyword=Example+%2B%20%CE%A9&order=pubdate&page=2&page_size=30" +
  "&pubtime_begin_s=100&pubtime_end_s=100";
const author = "mid=99&ps=30&pn=1&keywords=&orderby=senddate";
const agent = "Example/2.0";

async function aws(path, query, method = "GET", ua = agent, payload = "") {
  const result = await handler({
    version: "2.0", requestContext: { http: { method } }, rawPath: path, rawQueryString: query,
    headers: { "User-Agent": ua, authorization: "ignored", cookie: "ignored" }, body: payload,
  });
  assert.equal(result.isBase64Encoded, true);
  return { statusCode: result.statusCode, body: Buffer.from(result.body, "base64") };
}

async function gcp(path, query, method = "GET", ua = agent, payload = "") {
  const res = { end(body) { this.body = body; } };
  await bilibili({
    method, originalUrl: path + "?" + query, rawBody: Buffer.from(payload),
    headers: { "user-agent": ua, cookie: "ignored", authorization: "ignored" },
  }, res);
  return { statusCode: res.statusCode, body: res.body };
}

function upstream(t, statusCode, chunks) {
  return t.mock.method(https, "get", (options, respond) => {
    const stream = Readable.from(chunks);
    respond(Object.assign(stream, { statusCode, headers: { location: "https://other.invalid/" } }));
    return new EventEmitter();
  });
}

for (const invoke of [aws, gcp]) {
  test(`${invoke.name} preserves the four paths, raw queries, caller agent and binary response`, async t => {
    const body = Buffer.from([0, 255, 13, 10, 128]);
    const get = upstream(t, 200, [body.subarray(0, 2), body.subarray(2)]);
    for (const [path, query] of [[search, window], [uploads, author], [view, "aid=1"],
      [tags, "aid=1234567890123456789"]]) {
      assert.deepEqual(await invoke(path, query), { statusCode: 200, body });
      const [options] = get.mock.calls.at(-1).arguments;
      assert.equal(options.hostname, "api.bilibili.com");
      assert.equal(options.path, path + "?" + query);
      assert.equal(options.headers["User-Agent"], agent);
      assert.equal(Object.keys(options.headers).some(k => /authorization|cookie/i.test(k)), false);
    }
    assert.equal(get.mock.callCount(), 4);
  });

  test(`${invoke.name} rejects invalid inputs before any request`, async t => {
    const get = upstream(t, 200, []);
    for (const args of [
      [view, "aid=1", "POST"], [view, "aid=1", "GET", agent, "body"],
      [tags, "aid=1", "GET", null], [tags, "aid=1", "GET", "bad\r\nheader"],
      [tags, "aid=1", "GET", "x".repeat(513)], [tags, "aid=1", "GET", " "],
      ["https://other.invalid" + view, "aid=1"], ["//other.invalid", "aid=1"],
      ["/other/.." + view, "aid=1"], [view + "/", "aid=1"], ["/search-wbi", window],
      [view, "aid=1&url=https%3A%2F%2Fother.invalid"], [tags, "aid=1&aid=2"],
      [tags, "aid=1&%61id=2"], [view, "aid=1#fragment"], [view, "aid=1?x=2"],
      [view, author], [tags, ""], [view, "aid=0"], [tags, "aid=12345678901234567890"],
      [view, "aid=-2"], [view, "aid=01"], [view, "aid=1.5"],
      [uploads, "aid=1"], [uploads, author.replace("keywords=", "keywords")],
      [uploads, author.replace("keywords=", "keywords=query")], [uploads, author + "&mid=2"],
      [uploads, author.replace("pn=1", "pn=0")], [uploads, author.replace("ps=30", "ps=10")],
      [uploads, author.replace("senddate", "view")], [uploads, author.replace("mid=99", "mid=")],
      [search, window.split("&pubtime_begin_s")[0]], [search, window.replace("&pubtime_end_s=100", "")],
      [search, window.replace("page_size=30", "page_size=5")], [search, window.replace("page=2", "page=-2")],
      [search, window.replace("video", "user")], [search, window.replace("pubdate", "rank")],
      [search, window.replace(/keyword=[^&]*/, "keyword=++")], [search, window.replace("Example", "+Example")],
      [search, window.replace("Example", "%EF%BB%BFExample")], [search, window.replace("%A9", "%A9+")],
      [search, window.replace("Example", "%ZZ")], [search, window.replace("Example", "x".repeat(101))],
      [search, window.replace("begin_s=100", "begin_s=9007199254740993").replace("end_s=100", "end_s=9007199254740992")],
    ]) {
      assert.equal((await invoke(...args)).statusCode, 400, JSON.stringify(args));
    }
    assert.equal(get.mock.callCount(), 0);
  });
}

test("both handlers accept just a user agent and a bodyless GET", async t => {
  const get = upstream(t, 200, []);
  const headers = { "user-agent": agent };
  const result = await handler({ version: "2.0", requestContext: { http: { method: "GET" } },
    rawPath: view, rawQueryString: "aid=7", headers });
  assert.equal(result.statusCode, 200);
  const res = { end() {} };
  await bilibili({ method: "GET", url: view + "?aid=7", headers, body: {} }, res);
  assert.equal(res.statusCode, 200);
  assert.equal(get.mock.callCount(), 2);
});

test("returns redirects and rejection statuses without following or retrying", async t => {
  for (const statusCode of [302, 412, 429, 504]) {
    const body = Buffer.from("sample");
    const get = upstream(t, statusCode, [body]);
    assert.deepEqual(await aws(uploads, author), { statusCode, body });
    assert.equal(get.mock.callCount(), 1);
    get.mock.restore();
  }
});

test("accepts four MiB and discards an oversized body without returning a prefix", async t => {
  const limit = Buffer.alloc(4 * 1024 * 1024, 1);
  const get = upstream(t, 200, [limit]);
  assert.deepEqual(await gcp(tags, "aid=7"), { statusCode: 200, body: limit });
  get.mock.restore();
  upstream(t, 200, [limit, Buffer.of(1)]);
  assert.deepEqual(await gcp(tags, "aid=7"), { statusCode: 502, body: Buffer.alloc(0) });
});

test("a transport failure makes one attempt and returns no internal detail", async t => {
  const get = t.mock.method(https, "get", () => {
    const request = new EventEmitter();
    queueMicrotask(() => request.emit("error", Error("example error")));
    return request;
  });
  assert.deepEqual(await aws(view, "aid=7"), { statusCode: 502, body: Buffer.alloc(0) });
  assert.equal(get.mock.callCount(), 1);
});

test("an interrupted body preserves HTTP errors and never yields a partial success", async t => {
  async function* broken() {
    yield Buffer.of(1);
    throw Error("stream interrupted");
  }
  for (const [incoming, expected] of [[200, 502], [403, 403], [412, 412], [429, 429]]) {
    const get = upstream(t, incoming, broken());
    assert.deepEqual(await gcp(search, window), { statusCode: expected, body: Buffer.alloc(0) });
    get.mock.restore();
  }
});
