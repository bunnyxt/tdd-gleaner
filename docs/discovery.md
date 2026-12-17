# Candidate discovery

Use `tdd-gl fetcher` to discover candidates and write private files.
Discovery does not classify or submit videos.

A **fetcher** identifies one source and remembers which aids it exported.
A **runner** owns a YAML file, cron schedule, process, timeout and run directory.
The scheduler starts one process per due runner. Each process visits its
fetchers sequentially using one service client. There is no second timer.

| Runner ID (filename stem) | Logical fetcher IDs |
| --- | --- |
| `recent-keyword_example-song` | `recent-keyword_example-song` |
| `recent-uploader_example-authors` | `recent-uploader_10001`, `recent-uploader_10002` |
| `evocalrank_example` | `evocalrank_example` |

## Source layout

In [`gleaner/fetcher/`](../gleaner/fetcher), `cli.py` handles commands and
`config.py` registers templates and reads instance definitions.

| Directory | Responsibility |
| --- | --- |
| `instances/` | One YAML file per runner. |
| `templates/` | Source-specific discovery, listing checks and per-fetcher deduplication. |
| `execution/` | Execute a runner, attach request provenance, lock state and publish files. |
| `scheduling/` | Plan cron slots, supervise child processes and index manual and scheduled runs. |

## Register a runner

Install with `python -m pip install '.[fetcher]'` on a POSIX host. Set
`GLEANER_FETCHER_ROOT` to a private runtime outside version control.
Put shared definitions in `gleaner/fetcher/instances/` and install them with
the package. The bundled example is disabled. For local definitions, create
`fetchers/` in the runtime instead. This directory replaces the entire bundled
set, even if empty. For example, create `recent-keyword_example-song.yaml`.
The filename without the extension registers a unique runner ID of up to
64 characters.

Use `<template-name>_<parameter-description>` for new runners. Separate the
two kebab-case parts with a single underscore. The first part must match the
YAML `template` exactly. Use lowercase letters, digits and single hyphens to
describe the keyword or author group. Keep the ID stable when changing the
schedule or lookback windows. A new keyword needs its own ID.

Existing IDs without an underscore still work. Reserve `recent-uploader_<digits>`
for logical uploader IDs. Use a named suffix such as `s-001` for a group.
Renaming a runner starts a new schedule history. Keyword and ranking fetchers
also get new export state. Uploader fetchers retain their identity across groups.

```yaml
template: recent-keyword
enabled: true
schedule: "*/10 * * * *"
params:
  keyword: "Example song"
  lookback_hours: [24, 1]
```

Keyword and uploader instances require a private [Bilibili service file](services.md).
Point `GLEANER_BILIBILI_CONFIG` to its path. Keep worker addresses, agent
lists and retry settings out of the instance YAML. Ranking instances read
issues directly. Configuration checks and history queries require no network.

```sh
tdd-gl fetcher validate
tdd-gl fetcher list
tdd-gl fetcher run recent-keyword_example-song
```

`list` and `validate` show the runner ID and its fetcher IDs. Each child reads
only its own file. `run` accepts an enabled runner ID and uses the same
per-fetcher export state as a scheduled run. It performs real requests.

### Registry uniqueness

The **Fetcher uniqueness** CI check loads the entire bundled registry on
every pull request, including disabled definitions. It checks runner IDs
across both file extensions and fetcher IDs after expanding uploader groups.
For example, `"0012"` and `12` identify the same uploader. Each exact search
keyword can appear only once, even under different names or schedules.
Keep all ranking issues in a single evocalrank definition. Duplicate YAML
keys fail validation before they can overwrite another entry.

To check the bundled files locally, run this from the repository root
with the fetcher dependencies installed. The empty runtime prevents private
definitions from replacing the bundled registry.

```sh
python -m gleaner fetcher --root "$(mktemp -d)" validate
```

Private registries still allow keyword experiments with different IDs
and require disjoint MID lists across enabled groups. Validate the entire
registry before changing a running scheduler's roster.

### Review the schedule in a pull request

Open the **Fetcher registry** workflow summary to compare the base and
proposed definitions over the same upcoming 30 days in `Asia/Shanghai`.
The preview uses the scheduler's cron iterator and skips disabled entries.
It runs offline and reads only bundled definitions.

Two or more groups due at the same second count as an overlap. New or
larger overlaps produce a warning and leave the check passing. Review the
peak and affected IDs before adding more fixed-time schedules. A group
of ten uploaders counts as one process start and ten logical fetchers.
Actual durations, request counts and concurrent load depend on execution.

The downloadable `fetcher-schedule` artifact contains `summary.md` and
`schedule.csv` for 14 days. Filter the CSV by `overlap` to see new,
increased, changed, unchanged, reduced or resolved collisions. Rows
include the scheduled time, both sets of group IDs and the proposed
fetcher count. The report contains no responses or service settings.

## Foreground scheduler

```sh
tdd-gl fetcher start
```

Run one scheduler per runtime. It uses five-field cron expressions in
`Asia/Shanghai` by default and leaves the host crontab untouched. Use
`tdd-gl fetcher start --timezone UTC --hours 4` for a bounded session.
The duration starts when the process starts. Each invocation computes a
fresh schedule. Stop the running scheduler before switching versions.
Each idle runner has one upcoming slot. The scheduler starts at most ten
children at once. At capacity it leaves due slots in time order until a
child exits. Waiting does not consume the execution timeout. A manual
`run` is outside this scheduler limit.

On restart the scheduler reconciles elapsed slots using the previous
schedule, then applies the new configuration. It never replays started
or skipped slots. The first use of the new history index adds a column to
`slots` in place. Back up the stopped runtime before upgrading if you
need to roll back to an older writer.

Rolling keyword and uploader runs use the time between the last two cron
slots up to and including the query cutoff. The manifest records this as
`interval_seconds`. For scheduled runs the cutoff is the planned slot.
A one-off `run` uses the current time and the same cron calculation.
Use `run --timezone UTC` if the scheduler uses UTC. The calculation
respects calendar changes and never consults past runs. Missed or failed
slots do not extend the interval. Check history for gaps and backfill
explicit windows when necessary.

| Change | When it takes effect |
| --- | --- |
| Adding or removing runners, template selection, enablement, cron, timeout, time zone or scheduler code | Restart the scheduler. A run with changed scheduling fields is rejected until restart. |
| Compatible `params` such as lookback windows or the author list | The next child reads the updated YAML. Keep the keyword binding stable. |
| Template or service implementation | The next child imports the installed code from the same environment. Restart if scheduler dependencies changed. |
| Contents of the configured service file | The next child reads the file. Restart to change its environment path. |

Set optional top-level `timeout_seconds` alongside `schedule` to override
the scheduled run budget. Defaults are 240 seconds for keywords and rankings
and 540 seconds for uploader lists. HTTP timeouts are configured separately.
After a child exits, the scheduler records any intervening slots as
`skipped` and takes the next future time from the original schedule.
For example, a five-minute job due at 12:00 starts at 12:07 and exits at
12:11. The 12:05 slot has `skip_reason=previous_pending`, the 12:10 slot
has `skip_reason=previous_running`, and the next start is due at 12:15.
Neither skipped slot creates a run or triggers a catch-up request.

Runner processes stop requesting pages shortly before the run limit to save partial
observations. The scheduler sends SIGTERM to a stuck process group at the
limit and SIGKILL after five more seconds. A forced timeout is recorded as
`timed_out`. SIGINT or SIGTERM to the scheduler stops dispatch immediately
and allows up to 30 seconds for existing children to finish before termination.
An in-progress run also remains subject to its own limit and any session end.
After an interruption, committed exports are recovered on the next run.
Uncommitted responses remain in a hidden run directory for inspection.
Use `tdd-gl fetcher history --issues` to check for interruptions and skipped slots.

## Recent keyword searches

Each rolling run queries every configured WBI lookback with the same end
time, even when a longer search returns zero results. It filters publication
times locally and combines hits by aid, keeping all matching origins.

The first page often suffices. When more pages are available, the fetcher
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

Published packages live under `data/<runner-id>/runs/<UTC-date>/<run-id>/`.
Read all observations from `candidates.jsonl` and new items from `outbox.jsonl`.
Each line has an integer `aid` and `metadata` with `fetcher_id`, `runner_id`,
`run_id`, `template`, `origins` and, for uploaders, `mid`. A batch can contain
the same aid once per logical source. The manifest reports row counts and
a `fetchers` breakdown with request counts, failures, candidates and local
exports. Windows and attempts also identify the logical fetcher.
Hidden staging directories are unpublished. No HTTP delivery is performed.

Keyword and ranking state lives in `data/<runner-id>/state.sqlite`.
Uploader runners share `uploader-state.sqlite` under the runtime root.
Exports are keyed by MID and aid. A change of group or cadence retains
the MID's export history. The next uploader
run can publish a committed batch even if its original group was retired.
If recovery of a shared batch fails, the process logs its path to stderr,
keeps it pending and continues with the current group. Restore the affected
files from backup. Recovery retries on the next uploader run.

When upgrading, stop old processes and back up the entire runtime together.
The first uploader run upgrading from per-group state matches exported
aids to MIDs using the original outbox files. Keep these files
available. Missing evidence blocks import to prevent an unintended replay.
Old archives and any existing `uploader_baselines` table remain intact.
New runs no longer track or emit a `baseline` flag.

```sh
tdd-gl fetcher status --since 24h
tdd-gl fetcher history recent-keyword_example-song --issues
tdd-gl fetcher history recent-uploader_example-authors --since 24h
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
Unfiltered reports describe runners. Pass a logical uploader
ID to `history` or `status` to follow that MID across runners. These queries
report recorded observations only. Check runner history for missed slots,
skips and hard timeouts. `trace` shows both IDs for each observation and
whether it was locally queued. Status counts distinct aids separately from
export rows. The monitoring index never controls deduplication.

## Recent uploads from a list of authors

Register a batch runner with a YAML file, for example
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

Group authors by activity and assign each list its own cron schedule and ID.
Each invocation visits every listed author. Use distinct positive decimal IDs.
`lookback_hours` sets a minimum of 24 hours by default. Rolling runs use
the longer of this minimum and two planned intervals, so a daily schedule
normally checks 48 hours. The window records the actual duration and
exact start and end times. The default page budget is four per author.

Archive pages can be short or empty anywhere in the list. The fetcher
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

If one lookup fails, the template keeps partial results and moves on to
the next author. Each author window records `pages`, `empty_pages` and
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
pagination and leaves the cron schedule unchanged. Optional `--pages` overrides the
per-fetcher page budget only for this manual window. The manifest records
the effective `params` alongside the original YAML digest.

```sh
tdd-gl fetcher run recent-keyword_example-song --start 1700000000 --end 1700003600
tdd-gl fetcher run recent-uploader_example-authors --start 1700000000 --end 1700003600 --pages 60
```

- **Keyword** runs traverse WBI pages up to `params.pages` (default 10).
  A bounded search keeps
  in-range hits and reports out-of-range rows, inconsistent pagination and
  possible result caps. Inspect the manifest and split busy windows.
- **Uploader** runs read the latest posts first and filter publication times
  locally. Set `params.pages` (default 4 per author) high enough to reach the
  start. For a page limit, retry with a larger budget. Each run starts
  from page one because uploads can shift the positions between runs.
- A malformed row leaves a gap. If pagination is valid, the fetcher keeps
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
the host time zone. The fetcher checks the expected issue first and then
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
