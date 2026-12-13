// Synchronous IAM invocation only. Do not configure a public function URL.
import { createHash } from "node:crypto";

const routes = new Map([
  ["keyword", ["/x/web-interface/search/type", "https://search.bilibili.com/"]],
  ["uploader", ["/x/series/recArchivesByKeywords", "https://space.bilibili.com/"]],
]);
const positive = value => typeof value === "string" && /^[1-9][0-9]{0,18}$/.test(value);

function allowed(route, q) {
  if (!q || typeof q !== "object" || Array.isArray(q)) return false;
  if (route === "keyword") {
    return Object.keys(q).length === 7 && q.search_type === "video" &&
      q.order === "pubdate" && q.page_size === "30" && positive(q.page) &&
      typeof q.keyword === "string" && q.keyword.trim() && q.keyword.length <= 100 &&
      positive(q.pubtime_begin_s) && positive(q.pubtime_end_s) &&
      BigInt(q.pubtime_begin_s) <= BigInt(q.pubtime_end_s);
  }
  return route === "uploader" && Object.keys(q).length === 5 &&
    positive(q.mid) && positive(q.pn) && q.ps === "30" &&
    q.keywords === "" && q.orderby === "senddate";
}

function summarize(statusCode, bytes, route) {
  const result = { statusCode, bytes: bytes.length,
    sha256: createHash("sha256").update(bytes).digest("hex") };
  try {
    const { code, data } = JSON.parse(bytes.toString("utf8"));
    const rows = route === "keyword" ? data?.result : data?.archives;
    result.code = code;
    if (Array.isArray(rows)) {
      result.rows = rows.length;
      result.valid = rows.filter(r => positive(String(r.aid)) && Number.isInteger(r.pubdate)).length;
      result.page = route === "keyword" ? data.page : data.page?.num;
      result.total = route === "keyword" ? data.numResults : data.page?.total;
    }
  } catch {
    result.invalid = true;
  }
  return result;
}

export async function handler(event) {
  const { route, queryStringParameters: query, headers, probe } = event ?? {};
  const ua = headers?.["User-Agent"];
  if (!allowed(route, query) || typeof ua !== "string" || !/^[ -~]{1,512}$/.test(ua)) {
    return { statusCode: 400, body: "" };
  }
  const [path, referer] = routes.get(route);
  const url = new URL(path, "https://api.bilibili.com");
  url.search = new URLSearchParams(query).toString();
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
    if (probe === true) return summarize(response.status, bytes, route);
    return { statusCode: response.status, body: bytes.toString("base64"), isBase64Encoded: true };
  } catch {
    return { statusCode: errorStatus, body: "" };
  }
}
