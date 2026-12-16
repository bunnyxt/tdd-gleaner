const { forward } = require("./shared/forward");

// HTTP function. Use the raw target so the framework cannot collapse duplicate keys.
exports.bilibili = async function bilibili(req, res) {
  const url = req.originalUrl ?? req.url;
  const split = url.indexOf("?");
  // Some HTTP frameworks expose an empty object for an absent body.
  const length = req.rawBody?.length ?? req.body?.length ?? Object.keys(req.body ?? {}).length;
  const { statusCode, body, headers } = await forward(req.method,
    split < 0 ? url : url.slice(0, split), split < 0 ? "" : url.slice(split + 1),
    req.headers, length > 0);
  res.statusCode = statusCode;
  for (const [name, value] of Object.entries(headers)) res.setHeader(name, value);
  res.end(body);
};
