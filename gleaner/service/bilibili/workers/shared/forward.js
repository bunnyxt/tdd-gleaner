const https = require("node:https");
const routes = require("./routes.json");

const maxBytes = 4 * 1024 * 1024;
const positive = value => typeof value === "string" && /^[1-9][0-9]{0,18}$/.test(value);
const pageSize = value => positive(value) && Number(value) <= 30;
const sortKey = value => typeof value === "string" && /^[a-z][a-z0-9_]{0,31}$/.test(value);
const keyword = value => typeof value === "string" && value.length <= 100 && value.trim().length > 0;
const optionalTime = value => value === undefined || positive(value);

// Bound the inputs. The service chooses the sort, page size and publication window.
const parameters = {
  [routes.search_video]: {
    search_type: value => value === "video", keyword, page: positive, page_size: pageSize,
    order: sortKey, pubtime_begin_s: optionalTime, pubtime_end_s: optionalTime,
  },
  [routes.uploader_archives]: {
    mid: positive, pn: positive, ps: pageSize, orderby: sortKey,
    keywords: value => value === "" || keyword(value),
  },
  [routes.video_view]: { aid: positive },
  [routes.video_tags]: { aid: positive },
};

function allowed(path, query) {
  if (typeof path !== "string" || !Object.hasOwn(parameters, path) ||
      typeof query !== "string" || query.length > 2048) return false;
  const rules = parameters[path];
  // Keep the original encoding, including the empty keywords= field. Reject
  // ambiguous or duplicate fields before passing the query to the upstream.
  const q = Object.create(null);
  for (const field of query.split("&")) {
    const match = /^([a-z_]+)=([a-zA-Z0-9._~+!%'()*-]*)$/.exec(field);
    if (!match || !Object.hasOwn(rules, match[1]) || Object.hasOwn(q, match[1])) return false;
    try {
      q[match[1]] = decodeURIComponent(match[2].replaceAll("+", " "));
    } catch {
      return false;
    }
  }
  return Object.entries(rules).every(([key, check]) => check(q[key]));
}

// The only upstream header passed back: a Retry-After in whole seconds.
function passed(response) {
  const value = response.headers?.["retry-after"];
  return typeof value === "string" && /^[0-9]{1,7}$/.test(value.trim()) ? { "Retry-After": value.trim() } : {};
}

function failure(statusCode, error) {
  return { statusCode, body: Buffer.alloc(0), headers: error ? { "X-Gleaner-Error": error } : {} };
}

exports.forward = async function forward(method, path, query, headers, hasBody) {
  const ua = headers?.["user-agent"] ?? headers?.["User-Agent"];
  if (method !== "GET" || hasBody || typeof ua !== "string" || !ua.trim() ||
      !/^[ -~]{1,512}$/.test(ua) || !allowed(path, query)) return failure(400, "invalid_request");

  const referer = path === routes.search_video ? "https://search.bilibili.com/" :
    path === routes.uploader_archives ? "https://space.bilibili.com/" : "https://www.bilibili.com/";
  let upstreamError;
  const signal = AbortSignal.timeout(15000);
  try {
    // https.get makes one request, without redirect handling or body decoding.
    const response = await new Promise((resolve, reject) => {
      https.get({
        hostname: "api.bilibili.com",
        path: path + "?" + query,
        signal,
        headers: { "User-Agent": ua, Referer: referer, Accept: "application/json, text/plain, */*",
          "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8" },
      }, resolve).once("error", reject);
    });
    if (response.statusCode >= 400) upstreamError = response.statusCode;
    const chunks = [];
    let size = 0;
    for await (const chunk of response) {
      size += chunk.length;
      if (size > maxBytes) return failure(upstreamError ?? 502, "response_too_large");
      chunks.push(chunk);
    }
    return { statusCode: response.statusCode, body: Buffer.concat(chunks, size), headers: passed(response) };
  } catch (error) {
    // A known upstream rejection remains authoritative even if its body was interrupted.
    if (upstreamError) return failure(upstreamError);
    if (signal.aborted || error?.name === "AbortError") return failure(504, "timeout");
    return failure(502, "upstream_error");
  }
};
