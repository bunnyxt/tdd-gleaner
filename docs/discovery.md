# Candidate discovery

**Fetcher** is the candidate discovery subsystem. Use `tdd-gl fetcher` to
list instances, schedule runs and inspect their output. Fetcher writes
private files and can submit new candidates to [Checker](checker.md) over HTTP.

- A **template** implements a discovery method such as `recent-keyword`.
- An **instance** binds a template to one keyword, one uploader MID or the
  entire evocalrank feed. Its stable `instance_id` identifies its schedule,
  export history and observations.
- The **scheduler** computes each instance's planned times, limits
  concurrency and supervises child processes.
- A **slot** is one planned time for one instance. A skipped slot has no run.
- A **run** executes one instance once. Its `run_id` covers all windows,
  pages, retries and issues in that invocation. A manual run has no slot.
- The **runner** executes a run and publishes files. It has no ID,
  configuration or schedule of its own.
- **Delivery** runs in one scheduler thread. It sends published batches to
  Checker independently of the ten discovery slots.

## Source layout

In [`gleaner/fetcher/`](../gleaner/fetcher), `cli.py` handles commands and
`config.py` expands the registry into individual instances.

| Path | Responsibility |
| --- | --- |
| `instances/` | YAML files declaring one or more instances each. |
| `templates/` | Source-specific discovery, listing checks and local deduplication. |
| `execution/` | Execute an instance, attach provenance, lock state and publish files. |
| `scheduling/` | Plan and preview slots, supervise children and index runs. |
| `delivery.py` | Build Checker requests, send them and retry transient failures. |

## Register instances

Define instances in [`gleaner/fetcher/instances/`](../gleaner/fetcher/instances).
The installed package is the only source of instance YAML. CI checks the
same definitions used by manual runs and scheduled jobs. The synthetic
examples are disabled. Edit the source files, install the updated package
with `python -m pip install '.[fetcher]'` on a POSIX host and verify the
result with `tdd-gl fetcher list` before restarting the scheduler.

One file can give several instances the same schedule and template settings.
For example, this file creates `recent-keyword_example-song` and
`recent-keyword_another-song`. Each instance queries both lookback windows.

```yaml
template: recent-keyword
enabled: true
schedule:
  interval: 10m
params:
  keywords:
    example-song: "Example song"
    another-song: "Another song"
  lookback_hours: [24, 1]
```

| Declaration | Instance ID |
| --- | --- |
| `params.keywords` mapping | `recent-keyword_<key>` for each kebab-case key |
| `params.mids` list or a single `params.mid` | `recent-uploader_<decimal-mid>` for each MID |
| Single `params.keyword` or one evocalrank definition | Filename without `.yaml` or `.yml` |

Use `<template>_<kebab-case-description>` for new IDs. IDs use up to 64
lowercase ASCII letters, digits, hyphens and one separating underscore.
Existing file-based IDs without an underscore still work. A keyword is
bound to its ID on first use. Give a different keyword a new key. When
moving a single keyword to a batch, retain the suffix of its existing ID.

Moving batch entries between files or reordering them preserves their IDs
and state. Keep a filename-based ID stable when changing its schedule.
To run one entry more often, move it to another file and change the schedule.

```sh
tdd-gl fetcher validate
tdd-gl fetcher list
```

`validate` and `list` work offline without a runtime directory.
`list` shows each `instance_id`, its YAML filename (`config_file`) and the
next planned time after the query, ignoring capacity. Disabled instances
have no next time.
`validate [instance_id]` checks the whole registry before selecting any ID.
`run` takes one enabled instance ID, makes real requests and uses the same
export state as the scheduler.

### Registry uniqueness

The **Instance uniqueness** check validates the entire bundled registry on
every pull request. Disabled entries reserve their IDs too. IDs must be
unique after expansion. For example, `"0012"` and `12` identify the same
uploader. Duplicate YAML keys are rejected. Keep all ranking issues in a
single evocalrank definition. Each exact search keyword can appear only once.

Use the following command to check source definitions from the repository root.

```sh
python -m gleaner fetcher validate
```

### Review the schedule in a pull request

The **Fetcher registry** workflow compares the base and proposed definitions
over the same upcoming 30 days in `Asia/Shanghai`. It applies the proposed
configuration loader and scheduler calculations to both sets of files.
The registered count includes disabled instances. Only enabled bundled
instances contribute planned starts.

On same-repository pull requests, GitHub Actions updates one **Fetcher
schedule preview** comment with the comparison, commit and download link.
If the registry check fails, the comment links to the failed run instead of
showing the previous schedule. Fork and Dependabot pull requests can use
the workflow summary and artifact without granting comment access.

The hourly chart groups all 30 days by local hour, from midnight through
23:59. Each bar counts planned instance starts in that hour across the
whole window. Both rows share a scale and a dot means zero starts.

Two or more instances due in the same second count as an overlap. New or
larger overlaps produce a warning. Review the peak and affected IDs before
adding more fixed-time schedules. Actual concurrency and request rates
depend on the work each run performs.

The `fetcher-schedule` artifact contains `summary.md` and `schedule.csv`
for 14 days. Filter the CSV by `overlap` to see new, increased, changed,
unchanged, reduced or resolved overlaps. Rows include the scheduled time,
counts and instance IDs for both revisions.

## Runtime layout

Keep the runtime outside version control. Put operator-maintained files in
`runtime/config/` and give Fetcher write access only to `runtime/fetcher/`.

```text
runtime/
  config/
    bilibili.json     # Shared service settings for keyword and uploader queries
    fetcher.env       # Environment supplied by the launcher
    checker.json      # When running Checker on the same host
  fetcher/            # History, delivery queue, deduplication state and run files
```

Set `GLEANER_FETCHER_ROOT` to the absolute path of `runtime/fetcher/`.
Fetcher creates state files on demand. For keyword and uploader instances,
point `GLEANER_BILIBILI_CONFIG` to [`runtime/config/bilibili.json`](services.md).
Keep worker addresses, user agents and retry settings out of the YAML.
The ranking instance reads issues directly.

Supply these variables and the optional [delivery destination](#delivery-to-checker)
to both manual runs and the scheduler. A service manager can read
`config/fetcher.env` for this purpose. The CLI reads the environment and
does not load an env file itself. [Checker](checker.md#configuration) can
reference the same service file as `"bilibili": "bilibili.json"` from
`config/checker.json`.

## Foreground scheduler

```sh
tdd-gl fetcher start
```

Run one scheduler per runtime. The host crontab stays untouched. Use
`tdd-gl fetcher start --timezone UTC --hours 4` for a bounded session.
Choose one schedule per declaration.

- `schedule: {interval: 30d}` sets a fixed duration in seconds (`s`),
  minutes (`m`), hours (`h`) or 24-hour days (`d`). Starts are spread across
  each period to the second. The offset from the Unix epoch is the first
  eight bytes of SHA-256 of the UTF-8 instance ID, interpreted as an unsigned
  big-endian integer, modulo the period in seconds. A restart, a manual run
  or a late finish leaves the phase unchanged.
- `schedule: {cron: "0 8 * * *"}` sets a calendar time in the scheduler's
  time zone (default `Asia/Shanghai`). Bare five-field expressions such as
  `schedule: "*/10 * * * *"` still work. Cron times stay aligned with the
  expression. Random cron fields are rejected.

Each idle instance has one upcoming slot. The scheduler polls about once a
second and supervises up to ten concurrent runs. At capacity, due slots
wait in time order until a child exits. A backlog has no expiration time.
The timeout starts at dispatch. A manual `run` is outside this concurrency
limit and uses the same per-instance lock.

On restart the scheduler accounts for elapsed slots using the previous
schedule, then applies the new configuration. It never replays started
or skipped slots.

### Upgrading an existing runtime

Stop the old scheduler and back up the entire runtime before upgrading.
If the Fetcher state directory contains `fetchers/` or `instances/`, both
`run` and `start` stop before discovery. Compare those declarations with
the installed registry. Preserve instance IDs and review any declarations
before including them in the package. Move the old registry outside the
state directory and keep the databases and run files in place. Verify the
enabled instances with `tdd-gl fetcher list` before restarting.

The first command that opens the history index renames `fetcher_id` columns
to `instance_id` and adds the slot decision column if needed. This requires
SQLite 3.25 or later. Restore the backup before rolling back to an older
writer. The ID values, schedule offsets and export keys stay the same.
Sealed files keep their original fields. When reading old candidate files
directly, look for `metadata.fetcher_id` if `metadata.instance_id` is absent.

### Cadence and configuration changes

Rolling keyword and uploader runs record the planned cadence as
`interval_seconds`. This is the fixed duration or the time between the
last two cron slots up to and including the query cutoff. For scheduled
runs the cutoff is the planned slot, even after waiting. A manual run
uses the current time. Use `run --timezone UTC` if the scheduler uses UTC.
Missed or failed slots do not extend the interval. Check history for gaps
and backfill explicit windows when necessary.

| Change | When it takes effect |
| --- | --- |
| Roster, filenames, template selection, enablement, schedule, timeout, time zone or scheduler code | Restart the scheduler. A child rejects changed scheduling fields until restart. |
| Compatible parameters such as lookback windows and page limits | The next child checks the source file and reloads its definition if the file changed. |
| Template or service implementation | The next child imports the installed code from the same environment. Restart if scheduler dependencies changed. |
| Contents of the configured service file | The next child reads the file. Restart to change its environment path. |

Set optional top-level `timeout_seconds` alongside `schedule` to override
the scheduled run budget. Defaults are 240 seconds for keywords and rankings
and 540 seconds per uploader. HTTP timeouts are configured separately.
After a child exits, the scheduler records any intervening slots as
`skipped` and takes the next future time from the original schedule.
For example, a five-minute job due at 12:00 starts at 12:07 and exits at
12:11. The 12:05 slot has `skip_reason=previous_pending`, the 12:10 slot
has `skip_reason=previous_running`, and the next start is due at 12:15.
Neither skipped slot creates a run or triggers a catch-up request.

Child processes stop requesting pages shortly before the run limit to save partial
observations. The scheduler sends SIGTERM to a stuck process group at the
limit and SIGKILL after five more seconds. A forced timeout is recorded as
`timed_out`. SIGINT or SIGTERM to the scheduler stops dispatch immediately
and allows up to 30 seconds for existing children to finish before termination.
An in-progress run also remains subject to its own limit and any session end.
After an interruption, committed exports are recovered on the next run.
With delivery enabled, scheduler startup also recovers committed exports
whose publication was interrupted, even for infrequently scheduled instances.
Uncommitted responses remain in a hidden run directory for inspection.
Use `tdd-gl fetcher history --issues` to check for interruptions and skipped slots.

## Recent keyword searches

Each rolling run queries every configured WBI lookback with the same end
time, even when a longer search returns zero results. It filters publication
times locally and combines hits by aid, keeping all matching origins.

The first page often suffices. When more pages are available, the instance
continues until an ordered page crosses `pagination_cutoff`, the later of
the window start and one planned interval before the end. An exact tie
needs another page because more videos can share that second. Every page
uses the original query bounds. For example, with a ten-minute schedule,
an ordered 24-hour page covering eight minutes triggers another request.
All in-window hits count, including those older than ten minutes.

The default rolling limit is two pages per lookback. An explicit
`params.pages` sets the limit for both rolling searches and backfills.
If a busy keyword regularly reaches the limit, run it more frequently.
The manifest records page and attempt counts, unique aids, the contribution
beyond previous windows and `more_pages`. A complete rolling sample may
still have older pages. An exhausted budget, inconsistent ordering or a
nonempty page entirely outside its window leaves a gap. Valid empty
results count as complete. Other lookbacks still run after a failure.

## Candidate files and monitoring

The shared client handles retries. Each send records its call ID, attempt,
worker and agent IDs, response hash when available, and outcome. Scheduled
runs use the planned time as the cutoff. An unsent page has
`sent: false` and does not count as an HTTP attempt.

Published packages live under `data/<instance-id>/runs/<UTC-date>/<run-id>/`.
Read all observations from `candidates.jsonl` and new items from `outbox.jsonl`.
Each line has an integer `aid` and `metadata` with `instance_id`, `run_id`,
`template`, `origins` and, for uploaders, `mid`. Two instances can each
export the same aid. The manifest records request and failure counts,
candidate and local export counts, windows and attempts for this run.
Hidden staging directories are unpublished.

Keyword and ranking state lives in `data/<instance-id>/state.sqlite`.
Uploader instances share `uploader-state.sqlite` under the runtime root.
Export keys include the queried MID and aid. Changing frequency or moving
a MID to a different file preserves its export history. The next uploader
run can publish a committed batch even if its original group was retired.
If recovery of a shared batch fails, the process logs its path to stderr,
keeps it pending and continues with the current instance. Restore the
affected files from backup. Recovery retries on the next uploader run.

The first uploader run upgrading from per-group state matches exported
aids to MIDs using the original outbox files. Keep these files
available. Missing evidence blocks import to prevent an unintended replay.
Old archives and any existing `uploader_baselines` table remain intact.
New runs no longer track or emit a `baseline` flag.

```sh
tdd-gl fetcher status --since 24h
tdd-gl fetcher history recent-keyword_example-song --issues
tdd-gl fetcher history recent-uploader_10001 --since 24h
tdd-gl fetcher status recent-uploader_10001 --since 7d
tdd-gl fetcher show RUN_ID
tdd-gl fetcher trace 10001
```

The shared `schedule-history.sqlite` indexes planned and actual runs. JSON
timestamps for schedule and run times are Unix seconds. A slot waiting for
capacity stays `pending` even after its cron minute. A slot missed during
downtime has status `missing` after reconciliation. Neither state implies
an empty API response. A manual run leaves the slot unfilled. Skipped slots
have no run ID or execution timestamps. Older skip records keep their IDs.
`trace` shows which instance saw a video, the run ID and whether it was
locally queued. Status counts distinct aids separately from export rows.
The monitoring index never controls deduplication.

Older batch archives remain readable. Global history counts an old batch
once. Filtering by MID includes its recorded observations from those batches.
Legacy batch details may include `runner_id` and a `fetchers` list.
New runs identify one instance and report its counts directly.

## Delivery to Checker

By default, runs only publish local files. For delivery, set the private
Checker or gateway origin in the environment of both the scheduler and any
manual runs. Use an HTTP(S) origin without credentials, path, query or
fragment. Keep the endpoint private and restrict access to overrides as
described in the [Checker guide](checker.md#http-api).

```sh
export GLEANER_CHECKER_URL=https://checker.example.invalid
tdd-gl fetcher start
```

Use one runtime per destination. The first opt-in binds the runtime to a
fingerprint of the origin. A later `start` or `run` with a missing or
different origin fails before discovery. Use a separate runtime for local
experiments. Enabling delivery leaves old files and local deduplication
intact. It does not replay earlier exports, so start with a fresh runtime
if those candidates must be discovered again.

Each published run, including a partial run, registers its nonempty
`outbox.jsonl` in the same SQLite transaction that indexes the run. A
manual `run` also queues its output. Only `start` sends requests. If the
scheduler is stopped, outstanding chunks wait for its next start. Back up
`schedule-history.sqlite` together with the runtime. It holds pending
request bodies and the receipts for accepted chunks.

- Each `POST /v1/requests` contains at most 1,000 items and 4 MiB of JSON.
  Chunks follow file order. The key is `<instance_id>:<run_id>:<chunk>`,
  starting at chunk zero. Items keep their aid and full metadata, including
  all origins. The evocalrank flag becomes a request-level
  `override: "force_include"`. Other templates send no override. Check
  [override precedence](checker.md#receiving-candidates-from-fetcher)
  before enabling ranking delivery.
- Discovery uses only the instance's export history. Checker handles
  cross-instance reuse and stock decisions. All requests use `mode=new`.
- A valid `202` receipt or a replayed `200` receipt completes that chunk.
  Timeouts, connection errors, invalid receipts, HTTP 408, 429 and 5xx
  retry the identical body and key after 10 seconds, doubling up to one hour.
  Other HTTP errors and an oversized single item require manual review.
  For a 409, investigate the existing key and payload before any resubmission.
  Repeating discovery cannot repair a failed delivery.

Use `history --issues` to find pending or failed deliveries alongside
discovery problems. `history` and `status` report item counts for
`delivery_pending`, `delivery_failed` and `submitted` by run time.
`submitted` counts accepted items, including reused decisions. It does
not measure inclusions. The sealed manifest always reflects publication
time. `show RUN_ID` adds live counts and per-chunk attempts, errors,
retry times and receipts. Follow `request_id` to
[`GET /v1/requests/{id}`](checker.md#reading) for individual decisions.

## Recent uploads from a list of authors

A file such as `recent-uploader_examples.yaml` can declare two independent
instances with a common cadence.

```yaml
template: recent-uploader
enabled: true
schedule:
  interval: 1h
params:
  mids: ["10001", "10002"]
  lookback_hours: 24
  pages: 4
```

Each run visits one author. For example, `tdd-gl fetcher run recent-uploader_10001`
only queries the first MID. Use distinct positive decimal IDs.
`lookback_hours` sets a minimum of 24 hours by default. Rolling runs use
the longer of this minimum and two planned intervals, so a daily schedule
normally checks 48 hours. The window records the actual duration and
exact start and end times. The default page budget is four per author.

Archive pages can be short or empty anywhere in the list. The instance
follows the reported page size and total through the last page, including
an empty last page. It can stop earlier when publication times are in
descending order within and across pages and a post predates the start.
A short page needs at least two such posts. An ordering reversal disables
early stopping for the rest of that lookup. Posts at the exact start
remain in scope, even across a page boundary.

An upload can appear on a collaborator's page. Both `metadata.mid` and
`metadata.origins[].mid` identify the queried author. When available,
`metadata.origins[].publisher_mid` identifies the
uploader. A different uploader is valid and does not interrupt pagination.
For example, a video uploaded by 101 and listed by both 101 and 102 can
produce one export for each MID. Conflicting publisher fields within a
single item still make that item invalid.

A failed page preserves the results already collected for this author.
Each window records `pages`, `empty_pages` and
`stop_reason`. A change to the reported total or page size, or reaching
the budget before covering the lookback, leaves a partial window.
`next_page` identifies the first gap and `uncovered` gives a conservative
publication interval to check. The interval can include a second already
seen on the last page. Successful requests still count as successful.
Use `published_at` to distinguish a new upload from an older video that just
became visible. The first invocation uses the same deduplication and export
path as every subsequent run.

## Publication windows

Use both bounds to backfill a keyword or uploader instance. Times are positive
Unix seconds with an inclusive start and exclusive end. A manual window
replaces the configured lookback for this run. It bypasses cadence-based
pagination and leaves the schedule unchanged. Optional `--pages` overrides the
per-instance page budget only for this manual window. The manifest records
the effective `params` alongside the original YAML digest.

```sh
tdd-gl fetcher run recent-keyword_example-song --start 1700000000 --end 1700003600
tdd-gl fetcher run recent-uploader_10001 --start 1700000000 --end 1700003600 --pages 60
```

- **Keyword** runs traverse WBI pages up to `params.pages` (default 10).
  A bounded search keeps
  in-range hits and reports out-of-range rows, inconsistent pagination and
  possible result caps. Inspect the manifest and split busy windows.
- **Uploader** runs read the latest posts first and filter publication times
  locally. Set `params.pages` (default 4 per author) high enough to reach the
  start. For a page limit, retry with a larger budget. Each run starts
  from page one because uploads can shift the positions between runs.
- A malformed row leaves a gap. If pagination is valid, the instance keeps
  reading later pages. Interrupting a manual fetch preserves the responses
  already received in a hidden directory. Retry the window to publish them.
- The same instance can retry a window. Earlier exports stay deduplicated.
  A partial run can still produce an outbox. Inspect `history --issues` and
  `show RUN_ID` before assuming coverage. Verify a published run from its
  directory with `shasum -a 256 -c CHECKSUMS.sha256`.

## Ranking issues

Register a single file such as `evocalrank_example.yaml`. Enable
`discover_latest` for ongoing discovery. The default run budget is 240
seconds. Publication bounds for individual videos do not apply to rankings.

```yaml
template: evocalrank
enabled: true
schedule: "0 * * * *"
params:
  discover_latest: true
```

The expected issue advances every Sunday at 08:00 in UTC+8. Scheduled runs
use their planned time and manual runs use their start time, regardless of
the host time zone. The instance checks the expected issue first and then
the previous one to cover a late release across a week boundary. Each
attempted window records `expected_issue` alongside the requested `issue`.

The calendar predicts an issue number. Only a matching, complete document
marks the issue complete in the same transaction as the exported IDs.
A missing document or partial issue stays eligible on the next run while
in scope. Completed issues are skipped. When both issues are complete,
further scheduled runs send no requests until the next weekly slot.

For older gaps, add `issues: [1, 2]` under `params` in the same file. Explicit
issues and automatic targets are combined without duplicate requests.
Configurations with only `issues` retain explicit-only behavior.

Only ranking rows carry a top-level `force_include: true` in both candidate
and outbox files. Each observed appearance retains its issue, section and
position. Existing exports from other instances do not suppress a ranking
candidate. The flag records the source's intent. Authorization and acceptance
belong to the downstream service.
