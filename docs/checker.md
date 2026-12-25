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
| `tdd-gl checker shadow <aid> [--mode new\|stock]` | Fetches and judges one video and prints the input, probabilities and applicable verdicts. Writes nothing. Calls the configured provider. |

`start` accepts `--no-emit` to record decisions without writing messages, and
`--log-level`. Threads and the listen address come from the configuration.

The process keeps no business state. Jobs, decisions and the outbox live in
PostgreSQL, so you can stop and restart it at any time. While a worker still
holds a job, it renews that job's lease. A job claimed by a process that died
is picked up again after the lease expires. Model or platform calls that were
in flight at the crash may be repeated.

## Processing model

- A **request** is one submission: a request key, a source, a mode, an
  optional override and up to 1,000 aids with free-form metadata. Every
  request is kept.
- A **job** fetches, judges and decides one aid for one purpose (`new`,
  `stock` or an override). Each aid has at most one unfinished job per
  purpose. When several callers suggest the same video for the same purpose,
  they all attach to that job, so the video is judged once. A new-candidate
  job and a stock job for the same aid each apply their own policy.
- Workers take ready jobs in priority order, oldest first within each:
  override jobs, then new candidates, then stock review. A manual override or
  a new candidate is not held up by a bulk stock review queued earlier.
- A **decision** is the outcome for one aid: `include`, `untrack` or `none`,
  with a reason. Decisions are written first. The emitter then writes
  `include` and `untrack` decisions to the message table in decision order.

How each submitted aid is handled:

| Situation | Result |
|---|---|
| An unfinished job for the same purpose exists | Attached to it (`coalesced`). A new candidate also attaches to an unfinished override job. |
| `mode=new`, the checker already reached a content verdict for this aid | Reuses the last decision (`reused`). No new judgment. A last decision of `unavailable`, `fetch_failed` or `judge_failed` is not reused: the aid is queued again. A last decision of `override_blocks` is not a content verdict either: the request reuses the earlier `force_include` or `force_exclude` decision that blocked it. |
| `override=force_include` or `force_exclude` | Records the override and queues an override job, whatever the aid's state; an unfinished new-candidate job becomes the override job. The job still fetches and judges for the record. The verdict always follows the override, even if fetching fails. |
| `mode=stock` | Queues a job unless the aid was already judged by a stock review. Stock review runs once per aid. |

Decision rules:

| Job | Outcome |
|---|---|
| New candidate | `include` when the `new` policy passes, otherwise `none` (`policy_reject`). An aid that the checker untracked earlier is not restored. While an aid has an override, the override job decides (`override_blocks`). |
| Override | `include` for `force_include`, `untrack` for `force_exclude`. |
| Stock | `untrack` when the `stock` stop rule fires, otherwise `none`. An override blocks it. |

A fetch or judgment failure never produces a content verdict. An unavailable
video gets `none` (`unavailable`). A video whose details the platform refuses
with code -403 (access restricted) is recorded as `fetch_failed` at once,
without retries. Each job uses the archived policy it was queued with, so
jobs queued before a threshold change finish under the old rule.

### Transient failures

If a details or tags call still has a transient failure (for example HTTP
502 or a timeout) after the client's own retries, the checker saves the
snapshot and returns the job to PostgreSQL. A failure the client does not
retry, such as HTTP 404 or Bilibili code -400, is recorded as `fetch_failed`
at once. By default, new and stock jobs
wait **1 minute, 2 minutes, 5 minutes, 30 minutes, 2 hours, 12 hours and
24 hours** after successive failures. Each delay starts at the end of the
failed attempt. That allows eight attempts with 38 hours 38 minutes of
scheduled waiting in total. The worker can take another job immediately.
Restarting preserves the next due time. An override bypasses the wait.

Transient model failures keep their shorter schedule (by default, waits of
1, 2, 3 and 4 minutes). Both schedules use the same job attempt count.
If the failure changes between attempts, the latest failure determines
which schedule applies at that count. For example, a transient model
failure on the fifth job attempt exhausts the default model schedule,
even if earlier attempts failed during fetching. Failures still count toward
the [failure-rate stop](#operating).

When no retries remain, the job ends with `fetch_failed` or `judge_failed`.
A later submission with a new request key can queue the aid again.

### Rate limits

A rate limit on one video is normal under load and does not stop the other
workers. When the details or tags call is still rate limited after the
Bilibili client's own retries (HTTP 412 or 429, code -412 or -352), the job
goes back to the queue and the worker moves on. The job waits 5 minutes after
the first rate limit, then 30 minutes, 2 hours, 6 hours and 24 hours, each
with up to 10% random offset, or longer when the platform sent a
`Retry-After` in seconds (the Bilibili client waits out one of up to 30
seconds itself and hands a longer one to the checker). A sixth rate limit
records `fetch_failed`. Waiting
does not use a try, produce a verdict or mark the stock check as done; each
attempt is archived as a snapshot. New and stock jobs are handled the same
way. An override job does not wait: like any failed fetch, it is decided by
the override at once. A waiting new job that receives an override becomes
the override job and is ready immediately.

Each endpoint keeps the outcome of its last 100 calls. Only when that window
is full and more than 80% of it was rate limited do all workers pause: 30
seconds, doubling on each further pause of that endpoint up to 10 minutes.
Each endpoint keeps its own backoff, reset when a later full window of that
endpoint is at or under 80%, so healthy details calls do not cut short the
backoff for blocked tags calls. Rate-limited calls do not count
toward the failure-rate stop. Neither do refused videos (code -403): they say
nothing about the checker's health. `GET /v1/stats` counts them since start in
`process.refused_fetches`.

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
  "tag": null,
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
- `mode` is `new` (default) or `stock`.
- `override` is `null`, `force_include` or `force_exclude`, and is
  allowed only with `mode=new`.
- `tag` (optional) labels requests that belong to one bulk operation, such as
  `stock-2026-12`, so they can be found together later. It is 1 to 100
  characters of `a-z`, `0-9`, `.`, `_`, `:` and `-`, starting with a letter
  or digit. It is part of the hashed content.
- `Content-Length` must be a non-negative integer. A missing header is an empty body. A negative or non-numeric value is HTTP `400`. The entire JSON request body must fit in 4 MiB (HTTP `413` otherwise).
  `items` holds 1 to 1,000 entries. Repeated aids are merged. The first
  entry's metadata is kept, and the full original body is hashed. Metadata is
  stored as is and never reaches the model.

Response `202`:

```json
{"request_id": 812, "items": 1, "queued": 1, "coalesced": 0, "reused": 0,
 "skipped": 0}
```

Processing is asynchronous. Callers do not need to wait or poll.

### Reading

- `GET /v1/requests/{id}?limit=&offset=`: the request, job progress, and each
  aid's disposition and decision.
- `GET /v1/videos/{aid}`: current state, override events, requests,
  snapshots, judgments, decisions and when each was sent, for one video.
- `GET /v1/health` checks database connectivity with `SELECT 1`. A healthy
  connection alone says nothing about worker pauses or delivery.
- `GET /v1/status` is the live admission check. It returns `process` (including
  guard state), open `jobs.pending` and `jobs.running`, `jobs_ready`,
  `emission_queue` and `rate_limited_jobs.waiting`. It reads open jobs and
  the outbox, skipping historical costs and completed jobs.
  `database.ordinary_capacity` excludes reserved slots. `database.clients`
  includes the probe and may include database workers hidden from the role.
  Treat `database.ordinary_free` as a snapshot estimate, never a reservation.
  `pool` contains psycopg pool statistics including `pool_size`, `pool_available`,
  `requests_waiting` and cumulative request, wait and usage counters when present.
- `GET /v1/stats` includes full historical counts and costs. It can scan the
  archive. Concurrent callers share one scan. Use it for occasional reports.
  All three endpoints wait up to one second for a pool slot and set a local
  statement timeout of one second (15 seconds per statement for historical
  reports). On database timeouts they return HTTP 503. On a failed probe,
  pause new bulk work, back off and recheck all guards before resuming.
  Keep enough free connections for scheduled work at peak concurrency.

### Operating

- Workers pause on their own when most recent calls are rate limited (see
  [Rate limits](#rate-limits)). `GET /v1/stats` shows, per endpoint, the
  rate-limited calls since start and the ratio over the last 100 calls
  (`process.rate_limits`), and how many rate-limited jobs are waiting,
  finished after waiting, or ran out of waits (`rate_limited_jobs`).
- Workers stop taking jobs when the model provider rejects the key or billing or does
  not serve the host's region (HTTP 451), or when the recent failure rate
  exceeds the limit. `GET /v1/stats` shows why. Restart the process to clear
  a stop; unfinished jobs resume.
- On SIGTERM or SIGINT the checker stops in about 40 seconds at most: up to
  30 for workers to finish the job in hand, up to 5 to put the jobs still
  waiting on Bilibili or the model back in the queue (in one statement,
  without using a try), and up to 5 to close connections. The next process
  takes released jobs at once; any not released come back when their lease
  expires. The result of a call still running at exit is dropped, and its
  model connection is left for the operating system to close. Restarting
  in the middle of a batch is safe: no job is lost or decided twice.
- The emitter holds a PostgreSQL advisory lock on its connection, so only one
  process writes messages. If that connection breaks, it reconnects and takes
  the lock again. A process started with `--no-emit` does not take that lock,
  so another process can send the queued messages.
- There is no spending cap in the checker: decisions are reused, so cost
  grows with the number of new videos. `GET /v1/stats` reports model calls
  (every HTTP attempt, retries included) and estimated cost since start
  (`process`), and the estimated cost of all stored judgments. The estimate
  counts input tokens at the provider's list price. Set a spending limit or
  alert with the provider.
- To hold messages back, start with `--no-emit`. Decisions are still recorded
  and queued. Stop that process, or leave it running and start another process
  without the flag, to send them in order.

## Receiving candidates from Fetcher

[Fetcher delivery](discovery.md#delivery-to-checker) submits each instance's
new exports with `mode=new`. The source is the instance ID. Each request key
identifies one instance, run and chunk. The item metadata preserves all
origins. Only the evocalrank template requests `override=force_include` for
the entire chunk. Restrict that privilege to trusted callers at the gateway.
Checker applies the latest override it accepts for an aid, regardless of
source. A later ranking request can replace a manual `force_exclude`.
Review this behavior before enabling automated ranking submissions.

Fetcher does no collection-wide filtering. Each instance can report the
same aid, preserving attribution even when Checker reuses a completed
stock decision. A failed acquisition or judgment can be tried again.
If stock review is still pending, a new job can run independently under
the new-candidate policy. A receipt confirms acceptance of the request.
Use `GET /v1/requests/{id}` to inspect the eventual decisions.

## Configuration

Point `--config` or `GLEANER_CHECKER_CONFIG` at
[`runtime/config/checker.json`](discovery.md#runtime-layout) outside version
control. Relative paths are resolved from the file's directory. When moving
the file, check its references to the service settings, questions and credentials.

```json
{
  "database": {"dsn": "host=/run/postgresql dbname=example user=checker",
               "pool_max_size": 12, "pool_max_idle_seconds": 10},
  "schema": "tdd_gleaner",
  "message_table": "public.tdd_video_track_message",
  "listen": {"host": "127.0.0.1", "port": 8710},
  "bilibili": "bilibili.json",
  "credentials": "credentials.json",
  "checker": {"name": "jev-1.14.0/q-example", "provider": "jev", "model": "jev-1.14.0",
              "questions": "questions.json", "timeout_seconds": 30, "max_attempts": 4},
  "policies": {
    "new": {"name": "include-example", "type": "include", "uses_voicebank": 0.25, "is_vocal_work": 0.25},
    "stock": {"name": "stop-example", "type": "stop", "uses_voicebank": 0.10, "is_vocal_work": 0.05}
  },
  "workers": {"threads": 16, "lease_seconds": 300},
  "guards": {"failure_window": 500, "max_failure_rate": 0.02}
}
```

- `database.pool_max_size` bounds the whole process independently of the
  worker count (default 12, minimum 4). An enabled emitter holds one slot
  for its session lock. API requests, claims, completions and lease renewals
  share the rest. Workers share one empty poll per second and release the
  connection before fetching or judging. Budget separately for each process.
  The pool starts with one connection. It can shed one surplus connection
  per `database.pool_max_idle_seconds` interval (default 10) while spare
  capacity persists.
- `GLEANER_CHECKER_DSN` overrides `database.dsn`. Keep the password in a libpq
  password file, not in the configuration.
- For compatibility, setting either `workers.max_tries` (default 5, including
  the first attempt) or `workers.retry_delay_seconds` (default 60) keeps
  linear retries for both fetches and judgments. The delay is the configured
  number of seconds times the attempt count. Omit both keys to use the
  [longer fetch schedule](#transient-failures). This does not change rate limits.
- `checker.timeout_seconds` must be a positive number and `checker.max_attempts`
  a positive integer. `guards.failure_window` must be a positive integer, and
  `guards.max_failure_rate` a number between 0 and 1. Booleans and fractional
  window sizes are rejected.
- `checker.model_proxy` (optional), such as `socks5h://127.0.0.1:1080` or a
  list of such addresses, sends model requests, and only those, through a
  SOCKS5 proxy. Each worker thread keeps one connection open and reuses it, and
  threads are spread across the listed proxies in turn. Over a long or busy
  path, several proxies (for example one SSH tunnel each) carry more traffic
  than one. Use it when the
  host cannot reach the provider directly, for example with a tunnel opened
  from another machine by `ssh -N -R 127.0.0.1:1080 <host>`. The proxy resolves
  names and TLS runs end to end, so the proxy does not see the key. Bilibili
  requests do not use it.
  If the proxy cannot be reached, or cannot reach the provider, workers put
  the job back without using one of its tries and wait (30 s, doubling to
  10 minutes), then carry on once the proxy works again.
- The model key comes from `TYPESAFE_API_KEY`, or from a `jev` entry in the
  `credentials` file.
- `bilibili` is a [shared client configuration](services.md). Each worker
  thread uses its own client, so the request rate is about two calls per
  video per thread. `pace_seconds` (the wait between one thread's calls) sets
  the throughput; `delay_seconds` only spaces retries. Set both to suit the
  worker pool.
- `policies` holds exactly `new` (an `include` rule) and `stock` (a `stop`
  rule). An `include` policy passes when both probabilities reach their thresholds.
  A `stop` policy fires when either probability is below its threshold.
- Changing a policy's thresholds or the question file registers a new policy
  or checker row. Earlier decisions keep pointing at the versions they used.

### Jev 1.16 and q-v8 for new candidates

The [new-candidate profile](../examples/checker/new-q-v8.json) pairs Jev
`jev-1.16.0` with the [q-v8 questions](../examples/checker/q-v8.json) for
[criteria 2.2](criteria.md). It requires both a vocal work score of at least
0.19 and a voicebank score of at least 0.11. The two questions still use
the v1 input. The profile is opt-in.

1. Back up the current configuration and question files. Leave the top-level
   `checker` and `policies.stock` unchanged. They continue to govern stock
   review. For example, a service using Jev 1.14 with q-v4 for stock keeps
   those questions and its existing stop thresholds.
2. Copy `q-v8.json` next to the private configuration. Replace only
   `policies.new` with the contents of `new-q-v8.json`. Its optional `checker`
   object specifies the name, model and question file. It inherits the
   service provider, credentials, proxy, timeout and retry settings.
3. Pause submissions and stop all old workers before switching. Use a distinct
   policy name for each release. Workers route by the policy ID saved on the
   job. The current new policy selects its own checker. Stock and jobs queued
   under older policy IDs use the top-level checker. An override records a
   judgment under the new policy but the manual action always wins.
4. Restart and verify both policy names, model IDs and question hashes in
   the startup log before resuming submissions. The q-v8 runtime hash is
   `fda53410ce7abd1767b20d510617be1982cdf6c2ccaa5b755918c9f4605591f1`.
   Existing decisions keep their history and reuse behavior. There is no
   automatic recheck.

With two checkers, `shadow` defaults to the new policy. Use `--mode stock`
to inspect the stock verdict separately. With one checker and no mode,
`shadow` still shows both verdicts from the same judgment.

For rollback or a subsequent profile change, pause submissions and drain
the outgoing profile's pending and running jobs, including delayed retries.
Only the policy is pinned at enqueue time. Removing the profile while those
jobs remain would pair the default model with their saved thresholds.
Stop all workers, restore the saved configuration and question files, and
verify the startup log again. Configuration rollback leaves archived decisions
and messages intact.

## Database

Create the schema once. A superuser runs
`CREATE SCHEMA tdd_gleaner AUTHORIZATION <checker role>`; then, as that role,
`psql -v ON_ERROR_STOP=1 -f gleaner/checker/schema.sql`. The file is one
transaction. Archive tables only receive inserts: `request`, `request_item`,
`override_event`, `snapshot`, `judgment`, `checker`, `policy`, `decision`
and `emission`. `job`, `emission_queue` and
`video_state` are working tables. `video_state` can be rebuilt from the
archive.

A schema created before `job.rate_limits` existed needs, before the new
version starts: `ALTER TABLE tdd_gleaner.job ADD COLUMN rate_limits integer
NOT NULL DEFAULT 0;`

A schema created before jobs were claimed in priority order still works, but
each claim sorts the open jobs. Replace the index without blocking writes, as
the checker's role, outside a transaction:

```sql
CREATE INDEX CONCURRENTLY job_ready_priority ON tdd_gleaner.job
    ((CASE kind WHEN 'override' THEN 0 WHEN 'new' THEN 1 ELSE 2 END), id)
    WHERE status <> 'done';
DROP INDEX CONCURRENTLY tdd_gleaner.job_ready;
ALTER INDEX tdd_gleaner.job_ready_priority RENAME TO job_ready;
```

The checker's role needs `CONNECT` on the database, ownership of its schema,
`USAGE` on the message table's schema and `INSERT (aid, action, decision_id)`
on the message table. It does not read the message table, so inserts use no
`RETURNING`; the message for a decision is found by its `decision_id`. It reads
no other collector table. Raw Bilibili responses are not stored; the exact
model input is.

## Tests

```bash
python -m unittest discover -s tests/checker -t .
```

For the full suite, install both extras and point `GLEANER_CHECKER_TEST_DSN`
at a **dedicated disposable PostgreSQL instance**. The test user needs to
create schemas and roles. The reconnection test terminates its own emitter
connection. Run the suite serially because emitters share an advisory lock.

```sh
python -m pip install '.[fetcher,checker]'
GLEANER_CHECKER_TEST_DSN="host=/tmp dbname=scratch" python -m unittest discover -s tests -t .
```

Each database test creates and drops its own schemas. The
[Fetcher integration tests](../tests/integration/test_fetcher_checker_http.py)
use a loopback HTTP server and synthetic upstream responses.
