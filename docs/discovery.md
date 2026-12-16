# Candidate discovery

Use `tdd-gl fetcher` to run a keyword, uploader list or set of ranking issues.
Manual and scheduled runs share the same service clients, per-instance state
and private candidate files. The fetcher does not classify or submit videos.

## Source layout

In [`gleaner/fetcher/`](../gleaner/fetcher), `cli.py` handles commands and
`config.py` registers templates and reads instance definitions.

| Directory | Responsibility |
| --- | --- |
| `instances/` | One YAML file per instance. |
| `templates/` | Source-specific discovery, listing checks and per-instance deduplication. |
| `execution/` | Run a single instance, attach request provenance, lock state and publish files. |
| `scheduling/` | Plan cron slots, supervise child processes and index manual and scheduled runs. |

## Register an instance

Install with `python -m pip install '.[fetcher]'` on a POSIX host. Set
`GLEANER_FETCHER_ROOT` to a private runtime outside version control.
Put shared definitions in `gleaner/fetcher/instances/` and install them with
the package. The bundled example is disabled. For local definitions, create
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

Keyword and uploader instances require a private [Bilibili service file](services.md).
Point `GLEANER_BILIBILI_CONFIG` to its path. Keep worker addresses, agent
lists and retry settings out of the instance YAML. Ranking instances read
issues directly. Configuration checks and history queries require no network.

```sh
tdd-gl fetcher validate
tdd-gl fetcher list
tdd-gl fetcher run recent-keyword_example-song
```

`run` performs a real one-off fetch using the same export state as the
scheduled instance. Only enabled instances can run. Configuration validation
checks instance files, without checking access to external services.

## Foreground scheduler

```sh
tdd-gl fetcher start
```

Run one scheduler per runtime. It uses five-field cron expressions in
`Asia/Shanghai` by default and leaves the host crontab untouched. Use
`tdd-gl fetcher start --timezone UTC --hours 4` for a bounded session.
The duration starts when the process starts. Each invocation computes a
fresh schedule. Stop the running scheduler before switching versions.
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
the scheduled run budget. Defaults are 240 seconds for keywords and rankings
and 540 seconds for uploader lists. HTTP timeouts are configured separately.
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

## Candidate files and monitoring

A rolling keyword run samples **one WBI page per lookback** in list order against one
cutoff. Publication times are filtered locally to each half-open window.
An aid found in several windows retains every origin. The manifest shows
each window's unique count, contribution beyond preceding windows, whether
more pages were reported, and any failed attempts. A complete sample can
have additional pages. A failed window leaves other windows usable.
The shared client handles retries. Each send records its call ID, attempt,
worker and agent IDs, response hash when available, and outcome. Scheduled
runs use the planned time as the cutoff. An unsent page has
`sent: false` and does not count as an HTTP attempt.

Each template owns its deduplication state in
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

## Recent uploads from a list of authors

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

Group authors by activity and assign each list its own cron schedule and ID.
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

## Publication windows

Use both bounds to backfill a keyword or uploader instance. Times are positive
Unix seconds with an inclusive start and exclusive end. A manual window
replaces the configured lookback for this run. It leaves the cron schedule
and rolling uploader baselines unchanged.

```sh
tdd-gl fetcher run recent-keyword_example-song --start 1700000000 --end 1700003600
tdd-gl fetcher run recent-uploader_example-authors --start 1700000000 --end 1700003600
```

- **Keyword** runs traverse WBI pages up to `params.pages` (default 10).
  Rolling runs always sample one page per lookback. A bounded search keeps
  in-range hits and reports out-of-range rows, inconsistent pagination and
  possible result caps. Inspect the manifest and split busy windows.
- **Uploader** runs read the latest posts first and filter publication times
  locally. Set `params.pages` (default 2 per author) high enough to reach the
  start. An incomplete final page or exhausted page budget leaves a gap.
- A malformed row leaves a gap. If pagination is valid, the fetcher keeps
  reading later pages. Interrupting a manual fetch preserves the responses
  already received in a hidden directory. Retry the window to publish them.
- The same instance can retry a window. Earlier exports stay deduplicated.
  A partial run can still produce an outbox. Inspect `history --issues` and
  `show RUN_ID` before assuming coverage. Verify a published run from its
  directory with `shasum -a 256 -c CHECKSUMS.sha256`.

## Ranking issues

Register a file such as `evocalrank_example.yaml`. Specify the issue numbers
explicitly. The default run budget is 240 seconds. Publication bounds do
not apply to rankings.

```yaml
template: evocalrank
enabled: true
schedule: "0 8 * * *"
params:
  issues: [1, 2]
```

The ranking client reads each pending issue directly. A complete issue is
remembered in the same transaction as the exported IDs. Incomplete issues
remain eligible for another run. A run with no pending issues sends no
requests. Add new issue numbers to the list as they become available.

Only ranking rows carry a top-level `force_include: true` in both candidate
and outbox files. Each observed appearance retains its issue, section and
position. Existing exports from other instances do not suppress a ranking
candidate. The flag records the source's intent. Authorization and acceptance
belong to the downstream service.
