import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import https from "node:https";
import { Readable } from "node:stream";
import test from "node:test";
import { handler } from "../../gleaner/service/bilibili/workers/aws.js";
import { bilibili } from "../../gleaner/service/bilibili/workers/index.js";

const search = "/x/web-interface/wbi/search/type";
const uploads = "/x/series/recArchivesByKeywords";
const view = "/x/web-interface/view";
const tags = "/x/tag/archive/tags";
const window = "search_type=video&keyword=Example+%2B%20%CE%A9&order=pubdate&page=2&page_size=30" +
  "&pubtime_begin_s=100&pubtime_end_s=100";
const author = "mid=99&ps=30&pn=1&keywords=&orderby=senddate";
const agent = "Example/2.0";
const maxKeyword = encodeURIComponent("\u{1F3B5}".repeat(50)); // 100 UTF-16 code units

function failure(statusCode, reason) {
  return { statusCode, body: Buffer.alloc(0), headers: { "x-gleaner-error": reason } };
}

async function aws(path, query, method = "GET", ua = agent, payload = "") {
  const result = await handler({
    version: "2.0", requestContext: { http: { method } }, rawPath: path, rawQueryString: query,
    headers: { "User-Agent": ua, authorization: "ignored", cookie: "ignored" }, body: payload,
  });
  assert.equal(result.isBase64Encoded, true);
  const headers = Object.fromEntries(Object.entries(result.headers ?? {}).map(
    ([key, value]) => [key.toLowerCase(), value]));
  return { statusCode: result.statusCode, body: Buffer.from(result.body, "base64"), headers };
}

async function gcp(path, query, method = "GET", ua = agent, payload = "") {
  const headers = {};
  const res = {
    setHeader(name, value) { headers[name.toLowerCase()] = value; },
    end(body) { this.body = body; },
  };
  await bilibili({
    method, originalUrl: path + "?" + query, rawBody: Buffer.from(payload),
    headers: { "user-agent": ua, cookie: "ignored", authorization: "ignored" },
  }, res);
  return { statusCode: res.statusCode, body: res.body, headers };
}

function upstream(t, statusCode, chunks, extra = {}) {
  return t.mock.method(https, "get", (options, respond) => {
    const stream = Readable.from(chunks);
    const headers = { location: "https://other.invalid/", "x-gleaner-error": "timeout", ...extra };
    respond(Object.assign(stream, { statusCode, headers }));
    return new EventEmitter();
  });
}

for (const invoke of [aws, gcp]) {
  test(`${invoke.name} preserves the four paths, raw queries, caller agent and binary response`, async t => {
    const body = Buffer.from([0, 255, 13, 10, 128]);
    const get = upstream(t, 200, [body.subarray(0, 2), body.subarray(2)]);
    for (const [path, query] of [[search, window], [uploads, author], [view, "aid=1"],
      [tags, "aid=1234567890123456789"]]) {
      assert.deepEqual(await invoke(path, query), { statusCode: 200, body, headers: {} });
      const [options] = get.mock.calls.at(-1).arguments;
      assert.equal(options.hostname, "api.bilibili.com");
      assert.equal(options.path, path + "?" + query);
      assert.equal(options.headers["User-Agent"], agent);
      assert.equal(Object.keys(options.headers).some(k => /authorization|cookie/i.test(k)), false);
    }
    assert.equal(get.mock.callCount(), 4);
  });

  test(`${invoke.name} leaves query choices to the caller within worker limits`, async t => {
    const get = upstream(t, 200, []);
    for (const [path, query] of [
      [uploads, "mid=99&ps=10&pn=1&keywords=query&orderby=view"],
      [search, "search_type=video&keyword=+Example+&order=rank&page=2&page_size=1"],
      [search, window.replace("&pubtime_begin_s=100", "")],
      [search, window.replace("&pubtime_end_s=100", "")],
      [search, window.replace("begin_s=100", "begin_s=9007199254740993").replace("end_s=100", "end_s=9007199254740992")],
      [search, window.replace("Example", "%EF%BB%BFExample")],
      [search, window.replace(/keyword=[^&]*/, "keyword=" + maxKeyword)],
    ]) {
      assert.equal((await invoke(path, query)).statusCode, 200, query);
      assert.equal(get.mock.calls.at(-1).arguments[0].path, path + "?" + query);
    }
  });

  test(`${invoke.name} rejects invalid inputs before any request`, async t => {
    const get = upstream(t, 200, []);
    for (const args of [
      [view, "aid=1", "POST"], [view, "aid=1", "GET", agent, "body"],
      [tags, "aid=1", "GET", null], [tags, "aid=1", "GET", "bad\r\nheader"],
      [tags, "aid=1", "GET", "x".repeat(513)], [tags, "aid=1", "GET", " "],
      ["https://other.invalid" + view, "aid=1"], ["//other.invalid", "aid=1"],
      ["/other/.." + view, "aid=1"], [view + "/", "aid=1"], ["/unknown", window],
      [view, "aid=1&url=https%3A%2F%2Fother.invalid"], [tags, "aid=1&aid=2"],
      [tags, "aid=1&%61id=2"], [view, "aid=1#fragment"], [view, "aid=1?x=2"],
      [view, author], [tags, ""], [view, "aid=0"], [tags, "aid=12345678901234567890"],
      [view, "aid=-2"], [view, "aid=01"], [view, "aid=1.5"],
      [uploads, "aid=1"], [uploads, author.replace("keywords=", "keywords")],
      [uploads, author.replace("&keywords=", "")], [uploads, author + "&mid=2"],
      [uploads, author.replace("pn=1", "pn=0")], [uploads, author.replace("ps=30", "ps=31")],
      [uploads, author.replace("senddate", "bad+order")], [uploads, author.replace("mid=99", "mid=")],
      [search, window.replace("begin_s=100", "begin_s=0")], [search, window.replace("end_s=100", "end_s=-1")],
      [search, window.replace("page_size=30", "page_size=0")], [search, window.replace("page=2", "page=-2")],
      [search, window.replace("page_size=30", "page_size=31")], [search, window + "&unknown=1"],
      [search, window.replace("video", "user")], [search, window.replace("pubdate", "rank%2Fview")],
      [search, window.replace(/keyword=[^&]*/, "keyword=++")], [search, window.replace("Example", "%ZZ")],
      [search, window.replace(/keyword=[^&]*/, "keyword=" + maxKeyword + "x")],
    ]) {
      assert.deepEqual(await invoke(...args), failure(400, "invalid_request"), JSON.stringify(args));
    }
    assert.equal(get.mock.callCount(), 0);
  });

  test(`${invoke.name} returns upstream status and body without headers, redirects or retries`, async t => {
    for (const statusCode of [302, 400, 412, 429, 502, 504]) {
      const body = Buffer.from("sample");
      const get = upstream(t, statusCode, [body]);
      assert.deepEqual(await invoke(uploads, author), { statusCode, body, headers: {} });
      assert.equal(get.mock.callCount(), 1);
      get.mock.restore();
    }
  });

  test(`${invoke.name} passes back only a Retry-After in seconds`, async t => {
    for (const [value, expected] of [["1200", { "retry-after": "1200" }], [" 30 ", { "retry-after": "30" }],
      ["Wed, 21 Oct 2026 07:28:00 GMT", {}], ["-1", {}], ["12345678", {}]]) {
      const body = Buffer.from("busy");
      const get = upstream(t, 412, [body], { "retry-after": value });
      assert.deepEqual(await invoke(tags, "aid=7"), { statusCode: 412, body, headers: expected }, value);
      get.mock.restore();
    }
  });

  test(`${invoke.name} accepts four MiB and reports oversized responses without a prefix`, async t => {
    const limit = Buffer.alloc(4 * 1024 * 1024, 1);
    const get = upstream(t, 200, [limit]);
    assert.deepEqual(await invoke(tags, "aid=7"), { statusCode: 200, body: limit, headers: {} });
    get.mock.restore();
    for (const [status, expected] of [[200, 502], [429, 429]]) {
      const oversized = upstream(t, status, [limit, Buffer.of(1)]);
      assert.deepEqual(await invoke(tags, "aid=7"), failure(expected, "response_too_large"));
      oversized.mock.restore();
    }
  });

  test(`${invoke.name} distinguishes timeouts from transport errors without leaking details`, async t => {
    for (const [name, expected] of [
      ["Error", failure(502, "upstream_error")], ["AbortError", failure(504, "timeout")],
    ]) {
      const get = t.mock.method(https, "get", () => {
        const request = new EventEmitter();
        const error = Object.assign(Error("example error"), { name });
        queueMicrotask(() => request.emit("error", error));
        return request;
      });
      assert.deepEqual(await invoke(view, "aid=7"), expected);
      assert.equal(get.mock.callCount(), 1);
      assert.ok(get.mock.calls[0].arguments[0].signal instanceof AbortSignal);
      get.mock.restore();
    }
  });

  test(`${invoke.name} preserves HTTP errors on interruption and never yields a partial success`, async t => {
    async function* broken() {
      yield Buffer.of(1);
      throw Error("stream interrupted");
    }
    for (const statusCode of [200, 403, 412, 429, 502, 504]) {
      const get = upstream(t, statusCode, broken());
      const expected = statusCode === 200 ? failure(502, "upstream_error")
        : { statusCode, body: Buffer.alloc(0), headers: {} };
      assert.deepEqual(await invoke(search, window), expected);
      get.mock.restore();
    }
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
