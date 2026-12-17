# Shared API services

Keyword and uploader instances use [`BilibiliService`](../gleaner/service/bilibili/).
The evocalrank template uses [`EvocalrankService`](../gleaner/service/evocalrank/).
Both inherit HTTP requests, retries and attempt reporting
from [`BaseService`](../gleaner/service/base.py).

Use one synchronous service instance per calling process. Each method reads
one page, video, tag list or ranking. The caller owns pagination, row validation,
local deduplication, archiving and content decisions. The evaluation commands
retain their own transports.

## Configuration

Store the shared JSON file in [`runtime/config/`](discovery.md#runtime-layout)
outside version control. Set `GLEANER_BILIBILI_CONFIG` to its path for Fetcher.
In [Checker](checker.md#configuration), set `bilibili` to the same file.
Treat both worker URLs and User-Agent values as sensitive.
Keep them out of commits, logs and pull requests. Every enabled worker serves
all four paths in [shared/routes.json](../gleaner/service/bilibili/workers/shared/routes.json).
Replace the synthetic origins and agents below before use.

```json
{
  "workers": [
    {"id": "alpha", "url": "https://alpha.invalid", "weight": 2},
    {"id": "beta", "url": "https://beta.invalid", "enabled": true}
  ],
  "user_agents": ["Example-A/1", "Example-B/1"],
  "timeout_seconds": 20,
  "delay_seconds": 3,
  "pace_seconds": 3,
  "max_attempts": 4,
  "endpoints": {
    "video_view": {"user_agents": ["Example-View/1", "Example-View/2"], "max_attempts": 2}
  }
}
```

Worker IDs must be unique. URLs must be HTTPS origins without a path, custom
port, query or credentials. The client samples enabled workers by positive
integer weight on each attempt. Weight defaults to 1 and enabled defaults to
true. No enabled worker is a configuration error. `EvocalrankService` always
connects directly and rejects worker settings.

The five options below the worker list can also be set per endpoint, using
the method name as the key. The numbers above show the service defaults;
`pace_seconds` defaults to `delay_seconds`.
An endpoint's `user_agents` replaces the top-level list for that endpoint.
Other endpoints inherit the top-level list. Each endpoint independently
cycles through its deduplicated, initially shuffled list. If neither level
specifies a list, the client uses `tdd-gleaner/0.1`. The `gleaner.service`
logger reports the effective worker and agent counts at INFO during startup.

## Calling the services

```python
from gleaner.service import ApiError, BilibiliService, EvocalrankService

bili = BilibiliService.from_file("bilibili.json")
evrank = EvocalrankService()

try:
    page = bili.search_video("Example song", start=100, end=200)
    issue = evrank.get_rank(12)
except ApiError as error:
    print(error.call_id, error.reason, error.attempts)
else:
    print(page.get("result", []))
    print(issue["ranknum"])
```

| Method | Success value |
| --- | --- |
| `search_video(keyword, start, end, page=1)` | WBI video search data in publication order. Pass Unix seconds in `[start, end)`. The request sends `end - 1` as the inclusive upper bound. Recheck returned publication times locally. |
| `uploader_archives(mid, page=1)` | Archive data with the requested page number. The query includes an empty `keywords=`. Sparse pages may contain more results on later pages. |
| `video_view(aid)` | The complete video data object with matching aid. |
| `video_tags(aid)` | The original tag list, which may be empty. |
| `get_rank(issue)` | The full evocalrank document with matching issue number. |

Unexpected fields and individual incomplete rows are preserved. A missing
result list is allowed for a zero-result search. A page reported to contain
items with an empty list is invalid. The caller still checks individual rows
and all fields required for model input.

## Failures and records

Invalid input or configuration raises `ValueError` before sending. A failed
call raises `ApiError` with `call_id`, `endpoint`, `attempts`, `http_status`,
`api_code`, `reason`, optional `detail` and `retry_after` (seconds from an
upstream `Retry-After`, or `None`). Only the view codes -404, 62002
and 62012 (visible only to the uploader) have reason `unavailable`. A verification challenge has reason
`verification_required`. Neither case produces a content label.

The client retries transport errors, timeouts, upstream HTTP 408, 412, 429, 500, 502,
503 and 504, and Bilibili codes -352, -412, -500, -502, -503 and -504.
Verification challenges, malformed data and other errors end that call.
`max_attempts` includes the first send. With the defaults the three retries
wait at least 3, 6 and 9 seconds after the preceding attempt (`delay_seconds`
times the retry number). A call's first send waits `pace_seconds` after this
client's previous send. When a response
carries `Retry-After` in seconds, the next attempt waits at least that long if
it is 30 seconds or less; a longer value ends the call at once, and
`ApiError.retry_after` tells the caller how long to wait. No state is shared between processes.

The default INFO log has one record per attempt with call ID, endpoint,
attempt number, worker ID, hashed UA ID, UTC times, HTTP status, API code,
outcome and retry flag. It omits URLs, headers, query values and bodies.
Pass `on_attempt(record, body)` as a callback to replace this log and attach
caller context. The callback receives a copy of the record and private bytes
or `None` when a transport or worker failure leaves no response to archive.
Bytes are capped at 4 MiB. When bytes are available the record includes their
SHA-256 and a truncation flag. Archive them separately from logs.

## Bilibili worker

Use the [worker directory](../gleaner/service/bilibili/workers) as the source
root for either platform. Both entry points load the same `shared/forward.js`
and `shared/routes.json`. Include the entire `shared/` folder and exclude
local `node_modules/` from uploads.

- **AWS Lambda** — Zip the directory contents with `aws.js` at the archive
  root. Select `aws.handler` for Function URL v2 events. The handler uses only
  built-in Node.js modules and the bundled files.
- **Google Cloud Run functions** — Deploy the directory as a Node.js 22 HTTP
  function with entry point `bilibili`. The build installs the Functions
  Framework declared in `package.json` and loads `index.js`.

Both accept a bodyless GET with the original path and query. Each makes at
most one HTTPS request to the fixed API host, with a 15-second deadline and
no redirects.
The handler forwards only the supplied user agent and fixed request headers.
It has no built-in authentication. Anyone who can reach it can invoke the
allowed paths. Check access and cost controls before deployment.

The worker checks the path, allowed argument names, encoding and input bounds.
It rejects duplicate names and queries over 2,048 characters. Search stays
video-only. Each publication bound is optional. Both listing endpoints accept
page sizes from 1 to 30, short sort identifiers and keywords up to 100 UTF-16
code units. The uploader query requires a `keywords` field that may be empty.
The Python client still chooses the sort, page size and time window, including
the order of the bounds. Worker acceptance alone says nothing about which
combinations the upstream API supports.

The worker returns complete upstream status codes and bodies. The only
upstream header it copies is `Retry-After`, and only as whole seconds (up to
seven digits). For its own failures it sends an empty body and a fixed
`X-Gleaner-Error` header. The client stores the marker with a `worker_` prefix
in the attempt's `detail` and in the final `ApiError.detail` if the call fails.

| Worker error | HTTP | Service outcome | Retry |
| --- | --- | --- | --- |
| `invalid_request` | 400 | `invalid_request` | No |
| `response_too_large` | 502 or existing upstream error | `too_large` | No |
| `timeout` | 504 | `timeout` | Yes |
| `upstream_error` | 502 | `transport_error` | Yes |

The worker discards responses larger than 4 MiB. If a stream breaks after
an upstream HTTP error, the worker keeps that status and discards the partial
body. Unmarked responses, including replies from older workers, follow normal
HTTP handling. Direct ranking requests ignore worker headers.

Run the offline checks with `python -m unittest tests.test_service_http tests.test_service_endpoints`
and `node --test tests/service-worker.test.mjs`.
