<img src="https://gw.alipayobjects.com/zos/antfincdn/R8sN%24GNdh6/language.svg" width="18"> English | [简体中文](./README_zh-CN.md)

# tdd-gleaner

**Gathering virtual singer creations from the community.**

tdd-gleaner is the video discovery, inclusion, and recheck project for [TianDian Daily](https://tdd.bunnyxt.com) (TDD). Fetcher finds candidate videos, Checker evaluates content eligibility, and the inclusion workflow manages tracking eligibility.

## Current stage

The project is in its evaluation phase. It currently contains criteria, an evaluation plan, synthetic examples, and an offline experiment store for building the evaluation dataset, and an evaluation harness for comparing models. The harness has been tested with synthetic responses only; no real model evaluation has been run. The [discovery command](docs/discovery.md) stores candidate observations in PostgreSQL. Each keyword and uploader has its own Fetcher instance. A single instance handles all evocalrank issues. A YAML file can register multiple instances, each with an independent schedule, history and export state.

The [checker service](docs/checker.md) judges submitted videos, keeps a permanent decision archive in PostgreSQL and writes include or untrack messages for the collector.

The first milestone is to manually label 50 pilot samples and compare Jev with OpenAI Decisions using the same titles, descriptions, and tags. Record classification errors, cost, latency, and failures, then expand the evaluation dataset.

## Command line

Install `tdd-gleaner` from a checkout with `python -m pip install .` and run
`tdd-gl --help`. The `gleaner` and `tdd-gleaner` aliases and `python -m gleaner`
accept the same command groups.

- `tdd-gl fetcher --help` lists discovery and scheduling commands.
- `tdd-gl lab --help` lists experiment storage, annotation and evaluation commands.
- `tdd-gl checker --help` lists the checker service commands.

When upgrading scripts, insert `lab` before the existing experiment options
or commands. Existing data directories and environment variables still work.

For discovery, install the optional dependencies
with `python -m pip install '.[fetcher]'`. The package includes the
[instance YAML](gleaner/fetcher/instances) and the [MID exclusion list](docs/discovery.md#uploader-exclusions).
Use `tdd-gl fetcher build-uploaders` to generate uploader files and `tdd-gl fetcher filter-uploaders`
to filter a backfill plan offline. Keep operator settings in
[`runtime/config/`](docs/discovery.md#runtime-layout). Initialize a dedicated
[PostgreSQL schema](docs/discovery.md#postgresql-setup) and set
`GLEANER_FETCHER_DSN` and `GLEANER_FETCHER_ROOT`. Existing SQLite runtimes
require a [separate transition](docs/discovery.md#upgrading-an-existing-runtime).
After verifying the enabled instances, run
`tdd-gl fetcher start` in the foreground. The [scheduler guide](docs/discovery.md#foreground-scheduler)
covers cron and staggered intervals, bounded sessions and per-instance history.
Set `GLEANER_CHECKER_URL` before the first run to enable
[background delivery to Checker](docs/discovery.md#delivery-to-checker).

The [shared API clients](docs/services.md) provide single-page Bilibili requests
and direct ranking reads. Use the same `tdd-gl fetcher run` command for
[publication windows](docs/discovery.md#publication-windows) and
[automatic weekly ranking discovery or explicit issues](docs/discovery.md#ranking-issues).

For the checker, install `python -m pip install '.[checker]'`. Use
`tdd-gl checker shadow <aid>` to inspect one video without side effects, and
`tdd-gl checker start` to run the service. See the [checker guide](docs/checker.md).

## Experiment store

The experiment store uses only the Python 3.9+ standard library. Its `tdd-gl lab` commands import candidate aids, acquire titles, descriptions, and tags into immutable input snapshots, export and import human annotations as CSV, and write verifiable data bundles. Experiment data lives in a data directory you choose explicitly, outside version control.

```bash
tdd-gl lab --data-dir /path/outside/the/repo init
```

See the [experiment store guide](docs/experiment-store.md) for the full workflow and an offline walkthrough with synthetic data.

## Evaluation harness

`tdd-gl lab` builds hashed dataset manifests with fixed dev and acceptance splits, sends each snapshot to Jev and OpenAI Decisions with both questions in one request, keeps every attempt with its request, response, usage, timing and errors, stops at configured call and cost limits, and computes thresholds and reports offline. See the [evaluation harness guide](docs/evaluation-harness.md).

## Tests

The [test suite](tests/) follows the `fetcher`, `checker`, `service` and
`lab` packages. Cross-module tests live in `tests/integration/`.
Run these commands from the repository root.

```sh
python -m pip install '.[fetcher,checker]'
python -m unittest discover -s tests -t .
node --test tests/service/*.test.mjs
```

Without `GLEANER_CHECKER_TEST_DSN`, Python skips the database and
Fetcher-to-Checker HTTP tests. For a full run, use a
[dedicated disposable PostgreSQL instance](docs/checker.md#tests).
CI runs the full suite with PostgreSQL and Node.js 22. External APIs use
synthetic responses.

## Documentation

- [Inclusion and annotation criteria (Chinese)](docs/criteria.md)
- [Dataset and evaluation plan (Chinese)](docs/evaluation.md)
- [Checker service](docs/checker.md)
- [Experiment store](docs/experiment-store.md)
- [Evaluation harness](docs/evaluation-harness.md)
- [Synthetic sample format](examples/sample.json) and [synthetic acquisition fixtures](examples/synthetic/)

## System boundaries

- Discovery sources are extensible. Finding the same video again should not trigger inference again by default, but every request must remain traceable.
- The checker supports both initial inclusion and rechecks. Content labels, tracking eligibility, and collection frequency are separate concerns.
- Persistent administrator overrides for inclusion or exclusion take precedence over automated decisions.
- Ongoing collection for newly included videos requires frequency controls and filtering by tracking status.

The [checker guide](docs/checker.md) describes the request interface, storage and access controls required at the gateway. Evaluation samples have a separate format.
