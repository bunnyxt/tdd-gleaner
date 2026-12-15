const https = require("node:https");
const routes = require("./routes.json");

const maxBytes = 4 * 1024 * 1024;
const positive = value => typeof value === "string" && /^[1-9][0-9]{0,18}$/.test(value);

function allowed(path, query) {
  if (typeof query !== "string") return false;
  // Keep the original encoding, including the empty keywords= field. Reject
  // ambiguous or duplicate fields before passing the query to the upstream.
  const fields = query.split("&");
  const q = Object.create(null);
  for (const field of fields) {
    const match = /^([a-z_]+)=([a-zA-Z0-9._~+!%'()*-]*)$/.exec(field);
    if (!match || Object.hasOwn(q, match[1])) return false;
    try {
      q[match[1]] = decodeURIComponent(match[2].replaceAll("+", " "));
    } catch {
      return false;
    }
  }
  switch (path) {
    case routes.search_video:
      return fields.length === 7 && q.search_type === "video" && q.order === "pubdate" &&
        q.page_size === "30" && positive(q.page) &&
        q.keyword && q.keyword.trim() === q.keyword && q.keyword.length <= 100 &&
        positive(q.pubtime_begin_s) && positive(q.pubtime_end_s) &&
        BigInt(q.pubtime_begin_s) <= BigInt(q.pubtime_end_s);
    case routes.uploader_archives:
      return fields.length === 5 && positive(q.mid) && positive(q.pn) && q.ps === "30" &&
        q.keywords === "" && q.orderby === "senddate";
    case routes.video_view:
    case routes.video_tags:
      return fields.length === 1 && positive(q.aid);
    default:
      return false;
  }
}

function empty(statusCode) {
  return { statusCode, body: Buffer.alloc(0) };
}

exports.forward = async function forward(method, path, query, headers, hasBody) {
  const ua = headers?.["user-agent"] ?? headers?.["User-Agent"];
  if (method !== "GET" || hasBody || typeof ua !== "string" || !ua.trim() ||
      !/^[ -~]{1,512}$/.test(ua) || !allowed(path, query)) return empty(400);

  const referer = path === routes.search_video ? "https://search.bilibili.com/" :
    path === routes.uploader_archives ? "https://space.bilibili.com/" : "https://www.bilibili.com/";
  let failure = 502;
  try {
    // https.get makes one request, without redirect handling or body decoding.
    const response = await new Promise((resolve, reject) => {
      https.get({
        hostname: "api.bilibili.com",
        path: path + "?" + query,
        signal: AbortSignal.timeout(15000),
        headers: { "User-Agent": ua, Referer: referer, Accept: "application/json, text/plain, */*",
          "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8" },
      }, resolve).once("error", reject);
    });
    if (response.statusCode >= 400) failure = response.statusCode;
    const chunks = [];
    let size = 0;
    for await (const chunk of response) {
      size += chunk.length;
      if (size > maxBytes) return empty(failure);
      chunks.push(chunk);
    }
    return { statusCode: response.statusCode, body: Buffer.concat(chunks, size) };
  } catch {
    return empty(failure);
  }
};
