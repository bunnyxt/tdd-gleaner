import { createHash, timingSafeEqual } from "node:crypto";

const routes = new Map([
  ["keyword", ["/x/web-interface/search/type", "https://search.bilibili.com/"]],
  ["uploader", ["/x/series/recArchivesByKeywords", "https://space.bilibili.com/"]],
]);
const positive = value => typeof value === "string" && /^[1-9][0-9]{0,18}$/.test(value);

function allowed(route, q) {
  if (!q || typeof q !== "object" || Array.isArray(q)) return false;
  if (route === "keyword") {
    const latest = Object.keys(q).length === 5 && q.page === "1";
    const bounded = Object.keys(q).length === 7 &&
      positive(q.pubtime_begin_s) && positive(q.pubtime_end_s) &&
      BigInt(q.pubtime_begin_s) <= BigInt(q.pubtime_end_s);
    return (latest || bounded) && q.search_type === "video" &&
      q.order === "pubdate" && q.page_size === "30" && positive(q.page) &&
      typeof q.keyword === "string" && q.keyword.trim() && q.keyword.length <= 100;
  }
  return route === "uploader" && Object.keys(q).length === 5 &&
    positive(q.mid) && positive(q.pn) && q.ps === "30" &&
    q.keywords === "" && q.orderby === "senddate";
}

function authenticated(headers) {
  const digest = process.env.DISCOVERY_WORKER_TOKEN_SHA256;
  const value = headers.authorization ?? headers.Authorization;
  if (!/^[a-f0-9]{64}$/.test(digest) || typeof value !== "string" ||
      !/^Bearer [a-f0-9]{64}$/.test(value)) return false;
  const supplied = createHash("sha256").update(value.slice(7)).digest();
  return timingSafeEqual(Buffer.from(digest, "hex"), supplied);
}

export async function handler(event) {
  const headers = event?.headers ?? {};
  if (!authenticated(headers)) return { statusCode: 403, body: "" };
  const wbi = event.rawPath === "/search-wbi";
  if (event.requestContext?.http?.method !== "GET" || (!wbi && event.rawPath !== "/") ||
      event.body || typeof event.rawQueryString !== "string") {
    return { statusCode: 400, body: "" };
  }
  // The raw query preserves blank values and lets us reject duplicate keys.
  const params = new URLSearchParams(event.rawQueryString);
  const query = Object.fromEntries(params);
  const route = params.has("keyword") ? "keyword" : "uploader";
  const ua = headers["user-agent"] ?? headers["User-Agent"];
  if ((wbi && route !== "keyword") || params.size !== Object.keys(query).length || !allowed(route, query) ||
      typeof ua !== "string" || !/^[ -~]{1,512}$/.test(ua)) {
    return { statusCode: 400, body: "" };
  }
  const [path, referer] = routes.get(route);
  const url = new URL(wbi ? "/x/web-interface/wbi/search/type" : path, "https://api.bilibili.com");
  url.search = params.toString();
  let errorStatus = 502;
  try {
    const response = await fetch(url, {
      redirect: "manual", signal: AbortSignal.timeout(15000),
      headers: { "User-Agent": ua, Referer: referer, Accept: "application/json, text/plain, */*",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8" },
    });
    // A body read failure must not hide a rejection from other fetchers.
    if (response.status === 412 || response.status === 429) errorStatus = response.status;
    const chunks = [];
    let length = 0;
    for await (const chunk of response.body ?? []) {
      length += chunk.length;
      if (length > 4 * 1024 * 1024) return { statusCode: errorStatus, body: "" };
      chunks.push(chunk);
    }
    const bytes = Buffer.concat(chunks);
    return { statusCode: response.status, body: bytes.toString("base64"), isBase64Encoded: true };
  } catch {
    return { statusCode: errorStatus, body: "" };
  }
}
