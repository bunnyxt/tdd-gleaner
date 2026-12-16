# Candidate discovery

The foreground scheduler starts a fresh process for each run of one keyword
or a list of uploaders. Standalone discovery also supports explicit ranking
issues. Fetchers write private candidate files. Classification and delivery
are separate work.

## Scheduled keyword trials

Install with `python -m pip install '.[fetcher]'` on a POSIX host. Set
`GLEANER_FETCHER_ROOT` to a private runtime outside version control.
Put shared definitions in `gleaner/fetcher/instances/` and install them with
the package. The bundled example is disabled. For an isolated trial, create
`fetchers/` in the runtime instead. This directory replaces the entire bundled
set, even if empty. For example, create `recent-keyword_example-song.yaml`.
The filename without the extension registers a unique instance ID of up to
64 characters.

Use `<template-name>_<parameter-description>` for new instances. Separate the
two kebab-case parts with a single underscore. The first part must match the
YAML `template` exactly. Use lowercase letters, digits and single hyphens to
describe the keyword or author group. Keep the ID stable when changing the
schedule or lookback windows. A new keyword needs its own ID.

Existing IDs without an underscore still work. Renaming a file starts a new
instance with separate export state and schedule history.

```yaml
template: recent-keyword
enabled: true
schedule: "*/10 * * * *"
params:
  keyword: "Example song"
  lookback_hours: [24, 12, 1]
```

Set `GLEANER_BILIBILI_CONFIG` to a private [service JSON file](services.md).
When migrating an instance, move `delay_seconds` to the service and replace
`retries` with `max_attempts` equal to the old retries plus one. Move agent
lists to the same file. Use workers serving the four original API paths.
Configuration checks and history queries require no worker access.

```sh
tdd-gl fetcher validate
tdd-gl fetcher list
tdd-gl fetcher run recent-keyword_example-song
```

`run` performs a real one-off search that uses the same export state as the
scheduled instance. Skip it for a cold start.

## Foreground scheduler

```sh
tdd-gl fetcher start
```

Run one scheduler per runtime. It uses five-field cron expressions in
`Asia/Shanghai` by default and leaves the host crontab untouched. Use
`tdd-gl fetcher start --timezone UTC --hours 4` for a bounded session.
Each instance has one upcoming slot. On restart, elapsed slots under the
previous schedule remain visible as gaps. Only the new schedule controls
future executions. Already started slots are never replayed.

| Change | When it takes effect |
| --- | --- |
| Instance membership, template selection, enablement, cron, timeout, time zone or scheduler code | Restart the scheduler. A run with changed scheduling fields is rejected until restart. |
| Compatible `params` such as lookback windows or the author list | The next child reads the updated YAML. Keep the keyword binding stable. |
| Template or service implementation | The next child imports the installed code from the same environment. Restart if scheduler dependencies changed. |
| Contents of the configured service file | The next child reads the file. Restart to change its environment path. |

Set optional top-level `timeout_seconds` alongside `schedule` to override
the template's run budget. Defaults are 240 seconds for keyword searches and
540 seconds for uploader lists. HTTP timeouts are configured separately.
With a five-minute schedule and a 480-second run budget, a job still running
at minute five keeps its budget. The new slot is recorded as `skipped` and
is never queued. Minute ten remains eligible.

Fetcher processes stop requesting pages shortly before the run limit to save partial
observations. The scheduler sends SIGTERM to a stuck process group at the
limit and SIGKILL after five more seconds. A forced timeout is recorded as
`timed_out`. SIGINT or SIGTERM to the scheduler stops dispatch immediately
and allows up to 30 seconds for existing children to finish before termination.
An in-progress run also remains subject to its own limit and any session end.
After an interruption, committed exports are recovered on the next run.
Uncommitted responses remain in a hidden run directory for inspection.
Use `tdd-gl fetcher history --issues` to check for interruptions and skipped slots.

### Pinned trial plans

Use these commands only when a precomputed plan with fixed inputs is needed.

```sh
tdd-gl fetcher apply --hours 12 --timezone UTC
tdd-gl fetcher trial
```

`apply` expands enabled five-field cron expressions into a finite local plan
starting next minute, end exclusive.
It leaves host cron untouched. Keep the installed `trial` command running for
the duration. It launches each due instance in a separate process. Rerunning
it resumes the same plan, leaving expired slots visible as missing. Keep YAML
files fixed during a trial. The plan pins their content hashes. A failed
launch or a child that rejects changed inputs is recorded as `failed`. A second
invocation of an already running instance records a skip. The foreground
scheduler refuses an unexpired pinned plan in the same runtime.

### Candidate files and monitoring

Each run samples **one WBI page per lookback** in list order against one
cutoff. Publication times are filtered locally to each half-open window.
An aid found in several windows retains every origin. The manifest shows
each window's unique count, contribution beyond preceding windows, whether
more pages were reported, and any failed attempts. A complete sample can
have additional pages. A failed window leaves other windows usable.
The shared client handles retries. Each send records its call ID, attempt,
worker and agent IDs, response hash when available, and outcome. Scheduled
runs use the planned time as the cutoff. Only pinned trials limit the
request budget to the next slot for the same instance or trial end. An unsent page has
`sent: false` and does not count as an HTTP attempt.

The template owns its keyword binding and deduplication in
`data/<id>/state.sqlite`. Published packages live under
`data/<id>/runs/<UTC-date>/<run-id>/`. Read all observations from
`candidates.jsonl` and new items from `outbox.jsonl`. Each line has an integer
`aid` and `metadata` containing the instance, run and origins. Hidden staging
directories are unpublished. The next run recovers committed batches whose
publication or indexing was interrupted. No HTTP delivery is performed.

```sh
tdd-gl fetcher status --since 24h
tdd-gl fetcher history recent-keyword_example-song --issues
tdd-gl fetcher show RUN_ID
tdd-gl fetcher trace 10001
```

The shared `schedule-history.sqlite` indexes planned and actual runs. JSON
timestamps for schedule and run times are Unix seconds. A planned slot with
no start is pending for one minute and then missing. A manual run leaves that
slot unfilled. Status reports instance exports separately from distinct aids
across all instances. History never controls whether an instance exports an aid.

### Recent uploads from a list of authors

Register a single instance with its own YAML file, for example
`fetchers/recent-uploader_example-authors.yaml`. Use the same commands and worker settings.

```yaml
template: recent-uploader
enabled: true
schedule: "*/10 * * * *"
params:
  mids: ["10001", "10002"]
  lookback_hours: 24
  pages: 4
```

Each invocation visits every listed author. Use distinct positive decimal IDs.
Here the lookback is a single duration, and the page budget is per author.
When a page contains fewer posts than expected and crosses the cutoff,
the template checks the following page. Two consecutive short pages can
establish the cutoff when both are in descending order and the second has
multiple older posts with no reversal across the page boundary.
The template checks publication dates and explicit publisher IDs. It keeps
partial results and moves on to the next author if one lookup fails. The
manifest contains a window per author, including page counts and errors in
the associated attempts. Reaching the page budget before covering the
lookback leaves the window partial and records a window error. Successful
requests still count as successful. The first complete sample for each author is marked
`baseline: true`, including an empty sample. A partial sample before then
has a null baseline. Subsequent observations carry `baseline: false`.
Use `published_at` to distinguish a new upload from an older video that just
became visible. Deduplication is by aid within this instance. A newly added
author establishes its own baseline without resetting other authors.

## Instance configuration for the standalone discovery command

Use one private JSON file per fetcher outside Git. These are separate synthetic
examples. For another keyword, create another file with a new ID and word.

```json
{
  "fetcher_id": "search-a",
  "keyword": "Example singer",
  "user_agents": ["ExampleSearch/1.0"],
  "overlap_seconds": 86400
}
```

```json
{
  "fetcher_id": "uploads",
  "uploaders": [{"mid": "900000001", "recent_count": 5}],
  "interval_days": [1, 7, 30],
  "user_agents": ["ExampleUploads/1.0"]
}
```

```json
{"fetcher_id": "rank", "issues": [123]}
```

Use a stable ID of up to 64 lowercase ASCII letters, digits, hyphens or
underscores, starting with a letter or digit. The ID is bound to the source
type and exact keyword. Mixed sources, keyword lists and reused IDs with
different bindings are rejected. Use a new ID for a changed word. Uploader
and issue lists can evolve. Count each uploader's recent publications over a
consistent reference period. Counts of four or more, one to three, and zero
select the three intervals in order. The client never guesses the latest issue.

## Independent deployment and scheduling

Use Python 3.9+ on a POSIX host with an IANA time zone database. Install each
fetcher in its own virtual environment from the desired release. For example,
run the following separately with a distinct `ENV_DIR` and chosen `RELEASE_DIR`
for each fetcher. The client uses only the Python standard library.

```sh
python3 -m venv "$ENV_DIR"
"$ENV_DIR/bin/python" -m pip install "$RELEASE_DIR"
```

Use one external scheduler entry per ID, with its own interpreter, config,
fixed initial start, request and page budgets, and log. For example, these
two commands can run on completely different schedules. Use absolute paths
and isolated Python mode so a checkout cannot shadow the installed release.

```sh
"$ENV_A/bin/python" -I -m gleaner.discover "$CONFIG_A" "$ROOT" --start 1700000000 --incremental --budget 10 --pages 3
"$ENV_B/bin/python" -I -m gleaner.discover "$CONFIG_B" "$ROOT" --start 1700000000 --incremental --budget 20 --pages 5
```

The scheduler controls keyword cadence. To pause, upgrade or roll back a
single fetcher, disable its schedule and let the current process exit. Keep
its config and data, point its entry at a compatible release and re-enable it.
Each ID owns a private directory with its identity, single-writer lock,
incremental state and dated run packages. Use the same directory for every
invocation of that ID, including backfills. Each ID can run on its own host.

## Rolling 24-hour keyword job

Schedule the following one-shot command for a single keyword. For example,
running it every six hours gives adjacent windows 18 hours of overlap.

```sh
"$ENV_A/bin/python" -I -m gleaner.discover "$CONFIG_A" "$ROOT" --recent-day --budget 3 --pages 3 --delay 15
```

Each run freezes its end time on startup and searches the preceding 86,400
seconds. Supply `--end` to reproduce the bounds or catch up on a missed day.
The server receives inclusive bounds. Every row is checked locally against
`start <= pubdate < end`. Old results never end keyword pagination early.
Check `before_start` and `at_or_after_end` for rejected dates. This mode
does not advance a checkpoint or guarantee that search returns every match.

Optionally run with `--recent-day --end "$END" --latest-page` to compare
the same interval with a single publication-ordered page without server date
bounds. `search_scope=latest_page` means only page one was requested.
`more_pages` records whether additional pages were reported. This option
is a separate sample and never runs automatically after a rejection.

Both variants append a local pending batch to the same per-ID file queue.
Keep all sealed packages. Each `outbox.jsonl` contains only previously unseen
aids in the ordinary batch format, even when a later page failed. Repeated
observations still appear in `candidates.jsonl`. Compare `duplicate_rows`,
`previously_queued` and `locally_queued` with `submitted` (always zero).
Only read a batch after its checksum file has been atomically published and
verified. The small-volume queue scans past batches on startup. Deleting
packages loses deduplication history. No consumer or delivery receipt is
implemented. Other run modes do not write to this queue.

## Transport and upstream limits

For standalone discovery listings, set the trusted HTTPS endpoint via
`DISCOVERY_WORKER_URL`. Existing private configs with a `worker` object also work.
Each request is a GET with the original listing query parameters and selected
User-Agent. The client reads the HTTP status and response bytes directly.
It does not need AWS credentials, an SDK or a request signature.

The [Node.js 24 handler](../workers/discovery/index.mjs) supports Lambda
[Function URL events](https://docs.aws.amazon.com/lambda/latest/dg/urls-invocation.html).
Use entry point `index.handler` and an 18 second timeout. Provision a random
32-byte secret encoded as 64 lowercase hex digits in the fetcher's
`DISCOVERY_WORKER_TOKEN`. Set the handler's `DISCOVERY_WORKER_TOKEN_SHA256`
to the lowercase hex SHA-256 digest of that ASCII string without a newline.
Keep the secret out of config files, URLs, logs and command arguments.
The client sends it in the
`Authorization` header as a bearer token. The handler rejects missing or
incorrect tokens before forwarding. Do not expose or log raw invocation events.

A Function URL with [auth type NONE](https://docs.aws.amazon.com/lambda/latest/dg/urls-auth.html)
is publicly reachable. Token validation inside the function protects upstream
access, but even rejected invocations can incur charges. Review exposure and
request limits before enabling a URL. Deploy and verify the rejecting handler
first. Disable the URL before rolling back to an incompatible handler.

GET at the root supports the existing search and uploader query shapes. A
client can also use GET at `/search-wbi` with the same video search parameters
to observe the WBI endpoint's response to an anonymous, unsigned request.
Record authorization requirements and upstream rejections with the sample.
Set `"search_api": "wbi"` in a separate keyword fetcher's config to select this
route. The default is `"legacy"`. Bind each API to its own instance ID to keep
first observations and outboxes independent.
Each query maps to a fixed HTTPS endpoint. The handler accepts no target URL and
forwards only the caller's User-Agent, adding fixed headers for each endpoint.
Neither side follows redirects. The token and cookies never go upstream.
The handler returns bounded bytes using the Function URL base64 response flag.
Test with `node --test tests/discovery-worker.test.mjs`.

Listing requests require the worker and have no direct fallback. Ranking
issues use direct anonymous HTTPS. Each instance cycles through its own
`user_agents` starting at `--ua-index`. One entry pins the agent.
No rejection is retried with another agent or worker.

Each fetcher waits `--delay` seconds before each request (minimum two).
Rolling-day jobs retry GET requests after timeouts and HTTP 502 or 504.
They allow two extra attempts per page by default. Use `--retries` to change
this count. Each attempt uses the same URL, worker and headers, consumes one
unit of the run's request budget, and records its outcome. Waits increase
by one `--delay` interval per retry. Check `failed_attempts` for failures
that were followed by a successful response.
HTTP and API errors are recorded alongside the available results. A rejected
page leaves its window incomplete. Each fetcher runs on its own schedule.

## Windows and recovery

```sh
"$ENV_A/bin/python" -I -m gleaner.discover "$CONFIG_A" "$ROOT" --start 1700000000 --end 1700003600 --budget 10 --pages 3
```

Windows use Unix seconds and are half-open. Bounded search uses both bounds
and publication order. Split busy windows until each falls below the result
cap. For fixed or incremental searches, out-of-bounds items prevent checkpoint
advancement after traversal and give a `window_mismatch` stop.
Archive traversal stops at reported exhaustion or when a full page in
descending order predates the window. A sparse or unordered page of old
posts cannot establish the cutoff. An incomplete final page prevents
checkpoint advancement. Listings can change between requests.
Overlap mitigates but cannot guarantee completeness. Ranking requests include
every valid appearance in each configured issue, even for older works.

Incremental runs use the invocation time as the exclusive upper bound.
Completed targets advance only after archiving. Unfinished targets restart
from page one, oldest attempt first. Completed issues are skipped. Window
runs can check revisions without changing incremental state. Use fresh
instance directories for older mixed-source configurations. Preserve old
packages and replay from the earliest unverified bound. Never copy mixed state.

Exit zero means all due targets completed, including when none were due.
On a budget stop, inspect pending targets and adjust the window or allowance.
A source error other than rate limiting sets `halt` in the affected incremental state's `state.json`.
Review the affected instance's run package. For incremental mode, resolve
the failure and clear its halt field while the instance is idle, preserving
its watermarks. Existing sealed packages remain the deduplication history.
When upgrading, check the run referenced by any previous upstream pause
marker so the affected instance receives appropriate recovery treatment.

## Private package

Verify each dated directory with `shasum -a 256 -c CHECKSUMS.sha256`.
Treat missing checksums as incomplete. The manifest records the fetcher and
run IDs, source, attempts, public URLs, worker aliases, actual user agents,
time bounds, failures, filtering, counts and stop reasons. Each origin
references a one-based request and item position. Response bodies are bounded
at 4 MiB. Large worker responses fail without returning the body.

- `candidates.jsonl` combines origins per decimal-string aid in this run.
  Other fetchers retain their own discoveries of the same aid.
- `normal.jsonl` and `force_include.jsonl` contain integer aid and metadata
  with fetcher ID, run ID and origins. Only ranking appearances set persistent
  force-include intent. Use a lossless integer parser and review authorization
  before delivery.
- `aids.csv` is a minimal experiment import for `import-candidates --source sample`.
  It omits provenance and override intent. Never use it for delivery.

A partial package does not prove complete coverage. Discovery checkpoints
do not imply delivery. Track downstream acceptance separately.
