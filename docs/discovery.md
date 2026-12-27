# Candidate discovery

**Fetcher** is the candidate discovery subsystem. Use `tdd-gl fetcher` to
list instances, schedule runs and inspect their output. Fetcher stores observations in
PostgreSQL and can submit new candidates to [Checker](checker.md) over HTTP.

- A **template** implements a discovery method such as `recent-keyword`.
- An **instance** binds a template to one keyword, one uploader MID or the
  entire evocalrank feed. Its stable `instance_id` identifies its schedule,
  export history and observations.
- The **scheduler** computes each instance's planned times, limits
  concurrency and supervises child processes.
- A **slot** is one planned time for one instance. A skip before dispatch has no run.
- A **run** executes one instance once. Its `run_id` covers all windows,
  pages, retries and issues in that invocation. A manual run has no slot.
- The **runner** executes a run and commits its results. It has no ID,
  configuration or schedule of its own.
- **Delivery** runs in one scheduler thread. It sends published batches to
  Checker independently of the ten discovery slots.

## Source layout

In [`gleaner/fetcher/`](../gleaner/fetcher), `cli.py` handles commands and
`config.py` expands the registry into individual instances.

| Path | Responsibility |
| --- | --- |
| `instances/` | Instance YAML and the uploader exclusion list. |
| `uploader_registry.py` | Filter uploader plans and generate uploader YAML offline. |
| `templates/` | Source-specific discovery, listing checks, local deduplication and Checker submissions. |
| `execution/` | Execute an instance, attach provenance and commit results. |
| `scheduling/` | Plan and preview slots, supervise children and index runs. |
| `database.py`, [`schema.sql`](../gleaner/fetcher/schema.sql) | Scope connections and persist discovery state. |
| `delivery.py` | Split submissions into HTTP requests, send them and retry transient failures. |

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

### Uploader exclusions

[excluded_mids.txt](../gleaner/fetcher/instances/excluded_mids.txt) contains
one positive decimal MID per line. Use canonical digits only, without a
header, leading zeros, duplicates, comments or blank lines. Keep the file
empty if there are no exclusions. To exclude an uploader, add its MID and
remove it from all uploader YAML files in the same change. To restore
polling, remove the MID and register it again.

The registry check rejects any overlap, including disabled definitions and
zero-padded YAML IDs. Scheduled children check the list even when reusing
cached definitions. This applies to uploader polling and uploader backfills.
It leaves tracked videos, keyword searches and ranking feeds unchanged.

Use the list for exceptions that would otherwise qualify. If an uploader
loses eligibility, remove its YAML entry and omit it from the next roster.
It can then return when it qualifies again.

To rebuild the standard uploader groups offline, supply a CSV of currently
eligible uploaders and their assigned intervals.

```csv
mid,interval
101,1h
202,1d
303,7d
404,30d
```

```sh
python -m gleaner fetcher build-uploaders roster.csv proposed
python -m gleaner fetcher filter-uploaders windows.csv filtered
```

Both commands read the packaged list and write `effective.csv` and
`excluded.csv` in a new directory. They preserve all input columns.
Keep those CSVs outside version control. A row can use a canonical
`instance_id` such as `recent-uploader_101` in place of `mid`. If both are
present they must agree. Use uploader-only inputs.

- `build-uploaders` requires one row per MID and a supported interval.
  It groups the remaining MIDs into deterministic YAML files under
  `proposed/instances/`. Review the complete set of enabled uploader
  files, including obsolete groups that disappear. Preserve the disabled
  examples and other templates. Run `python -m gleaner fetcher validate`
  after updating the source registry.
- `filter-uploaders` accepts repeated MIDs for separate windows. It applies the
  exclusion list only. Intersect old windows with the current eligible roster
  before preparing a backfill or retry. Neither command
  issues requests, modifies the installed registry or starts a schedule.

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

Keep the runtime outside version control on a single POSIX host. Set
`GLEANER_FETCHER_ROOT` to the absolute path of `runtime/`. The service
needs read access to its private configuration and write access for locks
and logs. Restrict access to these directories.

```text
runtime/
  config/
    bilibili.json     # Shared service settings for keyword and uploader queries
    fetcher.env       # Environment supplied by the launcher
    checker.json      # When running Checker on the same host
  scheduler.lock
  locks/<instance-id>/run.lock
  logs/fetcher/<UTC-date>/<instance-id>/<run-id>/raw/
```

The first writer binds the schema to a hash of the resolved root path.
Always run manual and scheduled commands for that schema on the same
host and root so they share the same file locks. Keep active locks in
place. Logs can be archived independently. Raw responses are private
diagnostics and may be absent after a log write failure. There is no
automatic pruning. Recovery uses PostgreSQL alone.

For keyword and uploader instances,
point `GLEANER_BILIBILI_CONFIG` to [`runtime/config/bilibili.json`](services.md).
Keep worker addresses, user agents and retry settings out of the YAML.
The ranking instance reads issues directly.

Supply these variables and the optional [delivery destination](#delivery-to-checker)
to both manual runs and the scheduler. A service manager can read
`config/fetcher.env` for this purpose. The CLI reads the environment and
does not load an env file itself. [Checker](checker.md#configuration) can
reference the same service file as `"bilibili": "bilibili.json"` from
`config/checker.json`.

### PostgreSQL setup

Use an empty, dedicated schema. Fetcher may share a database with Checker
and works with a separate connection role. Communication with Checker
uses HTTP. No permissions on Checker or collection tables are needed.

As a schema owner with database CREATE privilege, create the schema and
apply [the DDL](../gleaner/fetcher/schema.sql) once from a checkout. The
example assumes an existing application role named `fetcher_app`.

```sql
CREATE SCHEMA tdd_gleaner_fetcher;
```

```sh
psql -X -v ON_ERROR_STOP=1 -f gleaner/fetcher/schema.sql
```

Grant the application role access to this schema.

```sql
GRANT USAGE ON SCHEMA tdd_gleaner_fetcher TO fetcher_app;
GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA tdd_gleaner_fetcher TO fetcher_app;
GRANT UPDATE ON tdd_gleaner_fetcher.instance, tdd_gleaner_fetcher.schedule_history,
    tdd_gleaner_fetcher.delivery, tdd_gleaner_fetcher.delivery_target TO fetcher_app;
GRANT DELETE ON tdd_gleaner_fetcher.schedule_history TO fetcher_app;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA tdd_gleaner_fetcher TO fetcher_app;
```

Set `GLEANER_FETCHER_DSN` to the libpq connection string for that role,
for example `dbname=example user=fetcher_app`. Supply credentials privately.
To use a different schema, change the schema name in the setup commands
and DDL, then set `GLEANER_FETCHER_SCHEMA` to that name. The default is
`tdd_gleaner_fetcher`. Run `tdd-gl fetcher status` to check connectivity
before starting. Fetcher connections allow 10 seconds to connect, 3 seconds
to acquire a database lock and 60 seconds per statement. `validate`, `list`
and schedule previews work without a DSN.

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
or skipped slots. Missed slots are written in batches, so a long outage
does not have to fit in one database statement.

### Upgrading an existing runtime

This version replaces SQLite and file-based run packages. Stop old writers,
drain or reconcile all pending requests, and back up the entire old runtime.
Keep the old version available for reading that history. Use a fresh root
and a separate schema for new experiments. The CLI rejects old SQLite
history or uploader databases and private registries in the selected root.

There is no automatic import. An empty schema has no deduplication keys,
completed ranking issues or receipts. For a live installation, migrate and
verify these records before resuming delivery. Starting over can replay
ranking overrides. Avoid switching writers while any requests are in flight.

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
| Compatible parameters such as lookback windows and uploader page limits | The next child checks the source file and reloads its definition if the file changed. |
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
At startup the scheduler checks the instance lock before closing an
interrupted run. Committed deliveries survive process restarts. Results
still in memory at a hard stop need a new query. A late failure or timeout
cannot overwrite a committed outcome.

Use `tdd-gl fetcher history --issues` to check for interruptions and skipped slots.

## Recent keyword searches

For each keyword and publication window, Fetcher requests all available
WBI pages in publication order. The same rule applies to scheduled runs,
rolling manual runs and explicit backfills. Each page uses the original
inclusive start and exclusive end. The schedule controls how often a run
starts. Its interval has no effect on pagination or which hits qualify.

Rolling runs query every configured lookback with the same end time.
A failure or empty result in one lookback leaves the others eligible.
Each window has a fixed safety limit of 50 pages. Remove any legacy
keyword `params.pages` or `--pages` overrides before upgrading. If results
remain after page 50, split the publication window and query it again.

- `failed` means no usable page was received. The window records the
  error and a null `unique_count`. This includes a deadline before page one.
- `partial` means at least one page was received but coverage is uncertain.
  The window records the reason, such as a later request failure, a page
  limit, changing totals, invalid rows, duplicates, unexpected order or
  out-of-window posts. A final count of exactly 1,000 may also indicate
  upstream truncation.
- `complete` requires a consistent last page. A valid empty search is
  complete with a `unique_count` of zero.

Fetcher keeps reading available pages when pagination can still advance.
It retains valid in-window hits, merges origins by aid and queues new
candidates through the usual export path even on partial runs.

Inspect `windows` and `attempts` for the bounds, pages, counts, remaining
pages and reasons for gaps. Completion describes the search results
available at query time. Late indexing and changes in visibility can
still affect later searches.

## Candidate history and monitoring

The shared client handles retries. Each send records its call ID, attempt,
worker and agent IDs, response hash when available, and outcome. Scheduled
runs use the planned time as the cutoff. An unsent page has
`sent: false` and does not count as an HTTP attempt.

The database keeps the following records.

| Table | Contents |
| --- | --- |
| `instance` | Stable template and source identity, plus the previous schedule for restart recovery. YAML controls registration. |
| `schedule_history` | One scheduled slot or manual invocation per row, with parameters, windows, request summaries, counts and errors. |
| `candidate` | One aid per run, with publication time when known, first observation time, all origins and optional delivery chunk. |
| `exported_aid` | First local export of each aid for each instance. Templates may use this helper or own other state. |
| `evocalrank_issue` | Completed issues, including those with no new aids. |
| `delivery` | Frozen pending or failed requests and accepted receipts. |
| `delivery_target` | Runtime path and optional Checker origin fingerprints. |

A run commits observations, template state, request chunks and its outcome
in one transaction. Network calls happen outside that transaction.
Repeated observations stay queryable. Export keys use the stable instance
ID, so changing frequency or moving a MID between files preserves its
history. Two instances can each export the same aid. Back up the schema
as a unit. Keep export keys and completed issues when archiving old logs.

```sh
tdd-gl fetcher status --since 24h
tdd-gl fetcher history recent-keyword_example-song --issues
tdd-gl fetcher history recent-uploader_10001 --since 24h
tdd-gl fetcher status recent-uploader_10001 --since 7d
tdd-gl fetcher show RUN_ID
tdd-gl fetcher trace 10001
```

The CLI returns Unix seconds for scheduled and actual run times. A slot
waiting for capacity stays `pending`. A slot missed during downtime becomes
`missing` after reconciliation. Manual runs leave those slots unfilled.
A skip before dispatch has no run ID. A child that finds its instance
locked has an ID and records `instance_busy`. A failed observation has
a null candidate count. A successful empty observation has zero.

`trace` reports every matching run, its origins, local export flag and
delivery reference. `status` counts distinct aids separately from export
rows. `show` reads the effective parameters, windows, attempts and delivery
details from the database, even after logs have been moved.

## Delivery to Checker

By default, runs store results in PostgreSQL with delivery disabled. For delivery, set the private
Checker or gateway origin in the environment of both the scheduler and any
manual runs. Use an HTTP(S) origin without credentials, path, query or
fragment. Keep the endpoint private and restrict access to overrides as
described in the [Checker guide](checker.md#http-api).

```sh
export GLEANER_CHECKER_URL=https://checker.example.invalid
tdd-gl fetcher start
```

The first opt-in binds the schema to a fingerprint of the Checker origin.
After that, `start` and `run` reject a missing or different origin before
discovery. Configure delivery before the first run if every export should
reach Checker. A run with delivery disabled still records its local exports.
Enabling delivery later leaves those exports deduplicated and unsent.

Each run, including a partial or manual run, can enqueue new candidates.
Only `start` sends them. Pending chunks wait across scheduler restarts.
With all instances disabled, `start` can drain an existing queue and exit.
Each accepted chunk retains the receipt and releases its frozen body.

After deduplication, the template's `submission(run, candidates)` chooses
the request metadata, each item's metadata and one override for the
whole submission. The bundled templates use [`with_origins`](../gleaner/fetcher/templates/submission.py)
to preserve every origin. The uploader template adds the queried MID.
The ranking template sets `force_include`. Both listing templates use
`null`. The runner checks that the exported aids stay in discovery order.
Delivery uses the instance ID as the source and repeats the supplied
metadata and override on every chunk without interpreting the metadata.

- Each `POST /v1/requests` contains at most 1,000 items and 4 MiB of JSON.
  Chunks follow discovery order. The key is `<instance_id>:<run_id>:<chunk>`,
  starting at chunk zero. Check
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
not measure inclusions. `show RUN_ID` adds live counts and per-chunk attempts, errors,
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
replaces the configured lookback for this run and leaves the schedule
unchanged. For uploaders only, `--pages` overrides the page budget for
this manual window. The run records
the effective `params` alongside the original YAML digest.

```sh
tdd-gl fetcher run recent-keyword_example-song --start 1700000000 --end 1700003600
tdd-gl fetcher run recent-uploader_10001 --start 1700000000 --end 1700003600 --pages 60
```

- **Keyword** runs use the same [50-page safety limit](#recent-keyword-searches)
  as scheduled searches. Inspect `show RUN_ID` and split busy windows.
- **Uploader** runs read the latest posts first and filter publication times
  locally. Set `params.pages` (default 4 per author) high enough to reach the
  start. For a page limit, retry with a larger budget. Each run starts
  from page one because uploads can shift the positions between runs.
- A malformed row leaves a gap. If pagination is valid, the instance keeps
  reading later pages. Retry an interrupted window to collect uncommitted
  observations again.
- The same instance can retry a window. Earlier exports stay deduplicated.
  A partial run can still queue deliveries. Inspect `history --issues` and
  `show RUN_ID` before assuming coverage.

## Ranking issues

The bundled [weekly ranking instance](../gleaner/fetcher/instances/evocalrank_weekly.yaml)
runs at the top of every hour. Edit this file to change the schedule or
add backfill issues. Keep its filename stable to preserve export history.
The default run budget is 240 seconds. Publication bounds for individual
videos do not apply to rankings.

```yaml
template: evocalrank
enabled: true
schedule:
  cron: "0 * * * *"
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

Only ranking deliveries use the request-level `override=force_include`.
Each observed appearance retains its issue, section and
position. Existing exports from other instances do not suppress a ranking
candidate. The flag records the source's intent. Authorization and acceptance
belong to the downstream service.
