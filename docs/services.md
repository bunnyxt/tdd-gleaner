# Shared API clients

Use one synchronous client per calling process. Each method reads one page,
video, tag list or ranking. The caller owns pagination, row validation, local
deduplication, archiving and content decisions. Keyword and uploader instances use
`BilibiliService`. Ranking instances use `EvocalrankService`. The evaluation
commands retain their own transports.

## Configuration

Set `GLEANER_BILIBILI_CONFIG` to the path of a private JSON file outside
version control. Treat both worker URLs and User-Agent values as sensitive.
Keep them out of commits, logs and pull requests. Every enabled worker serves
all four paths in [routes.json](../gleaner/service/bilibili/workers/routes.json).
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
  "max_attempts": 4,
  "endpoints": {
    "video_view": {"user_agents": ["Example-View/1", "Example-View/2"], "max_attempts": 2}
  }
}
```

Worker IDs must be unique. URLs must be HTTPS origins without a path, custom
port, query or credentials. The client samples enabled workers by positive
integer weight on each attempt. Weight defaults to 1 and enabled defaults to
true. No enabled worker is a configuration error. The ranking client always
connects directly and rejects worker settings.

The four options below the worker list can also be set per endpoint, using
the method name as the key. The numbers above show the service defaults.
An endpoint's `user_agents` replaces the top-level list for that endpoint.
Other endpoints inherit the top-level list. Each endpoint independently
cycles through its deduplicated, initially shuffled list. If neither level
specifies a list, the client uses `tdd-gleaner/0.1`. The `gleaner.service`
logger reports the effective worker and agent counts at INFO during startup.

## Calling the clients

```python
from gleaner.service import ApiError, BilibiliService, EvocalrankService

bili = BilibiliService.from_file("bilibili.json")
rank = EvocalrankService()

try:
    page = bili.search_video("Example song", start=100, end=200)
except ApiError as error:
    print(error.call_id, error.reason, error.attempts)
else:
    print(page.get("result", []))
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
`api_code`, `reason` and optional `detail`. Only the view codes -404 and
62002 have reason `unavailable`. A verification challenge has reason
`verification_required`. Neither case produces a content label.

The client retries transport errors, timeouts, HTTP 408, 412, 429, 500, 502,
503 and 504, and Bilibili codes -352, -412, -500, -502, -503 and -504.
Verification challenges, malformed data and other errors end that call.
`max_attempts` includes the first send. With the defaults the three retries
wait at least 3, 6 and 9 seconds after the preceding attempt. The delay also
paces consecutive calls on this client. No state is shared between processes.

The default INFO log has one record per attempt with call ID, endpoint,
attempt number, worker ID, hashed UA ID, UTC times, HTTP status, API code,
outcome and retry flag. It omits URLs, headers, query values and bodies.
Pass `on_attempt(record, body)` as a callback to replace this log and attach
caller context. The callback receives a copy of the record and private bytes
or `None` for a transport failure. Bytes are capped at 4 MiB. The record
includes their SHA-256 and a truncation flag. Archive them separately from logs.

## Bilibili worker

The [worker directory](../gleaner/service/bilibili/workers) contains the
shared Node.js handler, route file and two entry points. Keep the four files
together. Use `aws.handler` for a Lambda Function URL v2 event or the
`bilibili` export from `index.js` for an HTTP function. Both accept a
bodyless GET with the original path and query. Each makes at most one HTTPS
request to the fixed API host, with a 15-second deadline and no redirects.
The handler forwards only the supplied user agent and fixed request headers.
It has no built-in authentication. Anyone who can reach it can invoke the
allowed paths. Check access and cost controls before deployment.

Run the offline checks with `python -m unittest tests.test_service_http tests.test_service_endpoints`
and `node --test tests/service-worker.test.mjs`.
