const { forward } = require("./shared/forward");

// Lambda Function URL, payload format 2.0.
exports.handler = async function handler(event) {
  const { statusCode, body, headers } = await forward(event.requestContext?.http?.method,
    event.rawPath, event.rawQueryString, event.headers, Boolean(event.body));
  return { statusCode, headers, body: body.toString("base64"), isBase64Encoded: true };
};
