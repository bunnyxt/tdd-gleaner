const { forward } = require("./forward");

// Lambda Function URL, payload format 2.0.
exports.handler = async function handler(event) {
  const { statusCode, body } = await forward(event.requestContext?.http?.method,
    event.rawPath, event.rawQueryString, event.headers, Boolean(event.body));
  return { statusCode, body: body.toString("base64"), isBase64Encoded: true };
};
