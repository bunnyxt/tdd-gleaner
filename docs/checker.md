# Checker service

The checker decides which videos TDD collects. Callers submit video aids over
HTTP. The checker fetches each video's title, description and tags, asks the
model two questions, applies a policy, records everything, and writes
`include` or `untrack` messages to a table that the collector consumes. The
messages flow one way. The checker never reads the collector's results.

Install the optional dependencies with `python -m pip install '.[checker]'`.

## Commands

| Command | Effect |
|---|---|
| `tdd-gl checker start` | Runs the HTTP API, the workers and the emitter in one process. This is the only command that changes anything. |
| `tdd-gl checker shadow <aid> [metadata]` | Fetches and judges one video in the foreground and prints the model input, the two probabilities and each policy's verdict. Writes nothing. Use it to inspect a video. |
| `tdd-gl checker schema` | Prints the schema DDL as one transaction for review. Does not connect. |

`start` accepts `--no-emit` to record decisions without writing messages,
`--threads`, `--host`, `--port` and `--log-level`.

The process keeps no business state. Jobs, decisions and the outbox live in
PostgreSQL, so you can stop and restart it at any time. A job claimed by a
process that died is picked up again after its lease expires. Model or
platform calls that were in flight at the crash may be repeated.

## Processing model

- A **request** is one submission: a request key, a source, a mode, an
  optional override and up to 1,000 aids with free-form metadata. Every
  request is kept.
- A **job** fetches, judges and decides one aid. Each aid has at most one
  unfinished job. When several callers suggest the same video, they all
  attach to that job, so the video is judged once.
- A **batch** groups the decisions of a stock review, a recheck or a
  rollback, for statistics, review lists and rollback. Batches need no
  approval.
- A **decision** is the outcome for one aid: `include`, `untrack` or `none`,
  with a reason. Decisions are written first. The emitter then writes
  `include` and `untrack` decisions to the message table in decision order.

How each submitted aid is handled:

| Situation | Result |
|---|---|
| `mode=new`, the checker already decided this aid | Reuses the last decision (`reused`). No new judgment. |
| `mode=new`, the aid is already in the collector's video table | `already_collected`. No judgment. |
| An unfinished job exists for the aid | Attached to it (`coalesced`). |
| `override=force_include` or `force_exclude` | Records the override and queues an override job, whatever the aid's state. The job still fetches and judges for the record. The verdict always follows the override, even if fetching fails. |
| `override=auto` | Clears a persistent override. No job. |
| `mode=stock` | Queues a job unless the aid was already judged by a stock review. Stock review runs once per aid. |
| `mode=recheck` | Queues a job that compares the policy's verdict with the current state. |

Decision rules:

| Job | Outcome |
|---|---|
| New candidate | `include` when the `new` policy passes, otherwise `none` (`policy_reject`). An aid that the checker untracked earlier is not restored, and neither is an aid with `force_exclude`. |
| Override | `include` for `force_include`, `untrack` for `force_exclude`. |
| Stock | `untrack` when the `stock` stop rule fires, otherwise `none`. `force_include` blocks it. |
| Recheck | `include` or `untrack` only when the verdict differs from the current state. Overrides block changes against them. |

A fetch or judgment failure never produces a content verdict. An unavailable
video gets `none` (`unavailable`). Transient failures are retried up to
`max_tries`, then recorded as `fetch_failed` or `judge_failed`.

## HTTP API

The API has no authentication. Bind it to a private address and put a gateway
in front of it that only lets administrators pass `force_include` or
`force_exclude`. All bodies are JSON.

### `POST /v1/requests`

```json
{
  "request_key": "keyword-example:20261215T030000Z:0",
  "source": "keyword-example",
  "mode": "new",
  "override": null,
  "note": null,
  "metadata": {"run": "20261215T030000Z"},
  "items": [
    {"aid": 900000001, "metadata": {"keyword": "example", "page": 1}}
  ]
}
```

- `request_key` (required, at most 200 characters) is the idempotency key.
  Retrying with the same key and identical content returns `200` with the
  original result. The same key with different content returns `409`.
- `source` (required) names the caller.
- `mode` is `new` (default), `stock` or `recheck`. `stock` and `recheck`
  require `batch`, a batch name. `recheck` may name a configured `policy`.
- `override` is `null`, `force_include`, `force_exclude` or `auto`, and is
  allowed only with `mode=new`.
- `items` holds 1 to 1,000 entries. Repeated aids are merged; the first
  entry's metadata is kept, and the full original body is hashed. Metadata is
  stored as is and never reaches the model.

Response `202`:

```json
{"request_id": 812, "items": 1, "queued": 1, "coalesced": 0, "reused": 0,
 "already_collected": 0, "skipped": 0, "override_cleared": 0}
```

Processing is asynchronous. Callers do not need to wait or poll.

### Reading

- `GET /v1/requests/{id}?limit=&offset=`: the request, job progress, and each
  aid's disposition and decision.
- `GET /v1/videos/{aid}`: current state, override events, requests,
  snapshots, judgments, decisions and message ids for one video.
- `GET /v1/batches/{name}/preview?limit=`: decision counts, view and `tid`
  strata, and changed videos sorted by views. Add `format=csv` for every
  changed video as CSV.
- `GET /v1/stats`, `GET /v1/health`.

### Operating

- `POST /v1/batches/{name}/rollback` with `{"by": "...", "note": "..."}`
  reverses each change in the batch that no later decision replaced. It can
  be called again to continue.
- `POST /v1/workers/pause` and `/resume`. Workers also pause on their own
  when the platform rate-limits, when the model provider rejects the key or
  billing, when a configured call or cost cap is reached, or when the recent
  failure rate exceeds the limit. `resume` clears these pauses.
- `POST /v1/emitter/pause` and `/resume` switch message writing for this
  process.

## Handing candidates from a fetcher

A fetcher keeps its own local output and then posts new aids in chunks of at
most 1,000 with `mode=new`. Build `request_key` from the source, the run and
the chunk number, and retry a failed post with the same key. A ranking source
that must be collected posts with `override=force_include`. The fetcher does
not need to remove known aids. The checker reuses earlier decisions.

## Configuration

Point `--config` or `GLEANER_CHECKER_CONFIG` at a private JSON file outside
version control. Relative paths are resolved from the file's directory.

```json
{
  "database": {"dsn": "host=/run/postgresql dbname=example user=checker"},
  "schema": "tdd_gleaner",
  "message_table": "public.tdd_video_track_message",
  "video_table": "public.tdd_video",
  "latest_table": "public.tdd_video_record_latest",
  "listen": {"host": "127.0.0.1", "port": 8710},
  "bilibili": "bilibili.json",
  "credentials": "credentials.json",
  "checker": {"name": "jev-1.14.0/q-example", "provider": "jev", "model": "jev-1.14.0",
              "questions": "questions.json", "timeout_seconds": 30, "max_attempts": 4},
  "policies": {
    "new": {"name": "include-example", "type": "include", "uses_voicebank": 0.25, "is_vocal_work": 0.25},
    "stock": {"name": "stop-example", "type": "stop", "uses_voicebank": 0.10, "is_vocal_work": 0.05}
  },
  "workers": {"threads": 16, "lease_seconds": 300, "max_tries": 5, "retry_delay_seconds": 60},
  "guards": {"max_model_calls": null, "max_cost_usd": null, "failure_window": 500, "max_failure_rate": 0.02}
}
```

- `GLEANER_CHECKER_DSN` overrides `database.dsn`. Keep the password in a libpq
  password file, not in the configuration.
- The model key comes from `TYPESAFE_API_KEY`, or from a `jev` entry in the
  `credentials` file.
- `bilibili` is a [shared client configuration](services.md). Each worker
  thread uses its own client. Set `delay_seconds` to suit the worker pool.
- An `include` policy passes when both probabilities reach their thresholds.
  A `stop` policy fires when either probability is below its threshold.
- `video_table` and `latest_table` are read only, for `already_collected`
  and batch strata. Set either to `null` to disable that feature.
- Changing a policy's thresholds or the question file registers a new policy
  or checker row. Earlier decisions keep pointing at the versions they used.

## Database

`tdd-gl checker schema` prints the DDL. Review it, then run it as the schema
owner. Archive tables only receive inserts: `request`, `request_item`,
`override_event`, `snapshot`, `judgment`, `checker`, `policy`, `batch`,
`batch_event`, `decision` and `emission`. `job`, `emission_queue` and
`video_state` are working tables. `video_state` can be rebuilt from the
archive.

The checker's role needs ownership of its schema, `INSERT (aid, action,
decision_id)` and `SELECT` on the message table, and `SELECT` on the aid and
`tid` columns of the video table and on the aid and `view` columns of the latest-record
table. Raw Bilibili responses are not stored. The exact model input is.

## Tests

```bash
python -m unittest tests.test_checker
GLEANER_CHECKER_TEST_DSN="host=/tmp dbname=scratch" python -m unittest tests.test_checker
```

The second form runs the database tests against a disposable PostgreSQL
database. Each test creates and drops its own schemas.
