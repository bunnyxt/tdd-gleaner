# Candidate discovery

Run from a checkout with Python 3.9+ and an IANA time zone database.
Discovery writes private files only. It neither classifies videos nor submits them.
The following values illustrate the file format. Replace them before use.

```json
{
  "worker": {"id": "sample", "region": "example-region", "function": "sample-function"},
  "user_agents": ["ExampleClient/1.0"],
  "source_user_agents": {
    "keyword": ["ExampleSearch/1.0"],
    "uploader": ["ExampleUploads/1.0"]
  },
  "keywords": ["Example singer"],
  "uploaders": [{"mid": "900000001", "recent_count": 5}],
  "issues": [123],
  "keyword_hours": 6,
  "interval_days": [1, 7, 30],
  "overlap_seconds": 86400
}
```

Use a private JSON file outside Git. Omit unused sources. Provide unique uploader
IDs from an existing collection and count their recent publications over a
consistent reference period. Counts of four or more, one to three, and zero
select the three intervals in order. Refresh the input as the collection changes.
Supply explicit issue numbers. The client never guesses the latest issue.

## Transport

For keyword and uploader requests install the optional dependency with
`python3 -m pip install '.[discovery]'`. Use the standard AWS credential chain
with only synchronous invocation access to the intended function. Keep credentials
out of the input file. Use a private Node.js 24 Lambda with
[the handler](../workers/discovery/index.mjs) at the package root, entry point
`index.handler`, and an 18 second timeout. Do not expose a public function URL.
The handler builds only two fixed HTTPS requests, ignores caller credentials,
does not follow redirects, and returns status and base64 body. Setting
`probe: true` on an invocation returns diagnostics only. The regular client
never sets this flag. Test the handler with `node --test tests/discovery-worker.test.mjs`.

A worker is mandatory for both listing sources. There is no direct fallback.
Ranking issues use direct anonymous HTTPS and need no AWS dependencies.
Requests are serial, with a minimum two-second pause between attempts in a run.
An optional `source_user_agents` entry for `keyword`, `uploader` or `evocalrank`
overrides the shared `user_agents` list for that source. Each configured pool
rotates independently starting at `--ua-index`. A single entry pins the agent
for a controlled comparison. The manifest records the selected agent. A
rejection stops the run without trying another agent or worker.

## Window and recurring commands

```sh
python3 -m gleaner.discover "$CONFIG" "$PRIVATE_RUNS" --start 1700000000 --end 1700003600 --budget 10 --pages 3
python3 -m gleaner.discover "$CONFIG" "$PRIVATE_RUNS" --start 1700000000 --state "$PRIVATE_STATE" --budget 10 --pages 3
```

Use Unix seconds and half-open publication windows. Search requests include
both bounds and use publication order. Split busy search windows until each
falls below the result cap. Archive pages use descending submission order.
A sparse page alone does not end traversal. Stop at reported exhaustion or
after an entire nonempty archive page predates the window. Listings can change
between requests. Overlap mitigates but cannot guarantee completeness.
Explicit ranking issues include every valid appearance, including older works.

Use an external scheduler with a single-writer lock. Set a fixed start and a
private state file in an existing directory. Each recurring invocation uses its
start time as the exclusive upper bound. Completed targets advance only after
writing the package. Unfinished targets restart from the first page, oldest
attempt first. Completed issues are skipped. Use a window run to check revisions.
Exit zero means every due target completed, including a run with none due.
On a page or request budget stop, inspect pending targets and adjust the
window or allowance before a catch-up. A source error, including rate limiting,
halts the run and sets the incremental state's halt field. Pause the scheduler,
review the named package and address the cause. Only then remove that field
atomically, preserving all target watermarks. Never loop on a failed window.

## Private package

Each run creates a new dated directory. Verify from inside with
`shasum -a 256 -c CHECKSUMS.sha256`. Treat missing checksums as incomplete.
The manifest records attempts, public source URLs, worker aliases, actual user
agents, time bounds, failures, filtering, counts and stop reasons. Each origin
references a one-based request and item position. Response bodies are bounded
at 4 MiB. Large worker responses fail without returning the body.

- `candidates.jsonl` combines all origins per decimal-string aid. Valid ranking
  appearances set persistent force-include intent without changing content labels.
- `normal.jsonl` and `force_include.jsonl` partition those rows by intent for
  separate batches. Each contains integer aid and metadata with run ID and
  origins. Use a lossless integer parser. Review source authorization separately.
- `aids.csv` is a minimal experiment import for `import-candidates --source sample`.
  It deliberately omits provenance and override intent. Never use it for delivery.

A partial package is evidence, not proof of complete coverage. Discovery
checkpoints do not imply delivery. Retain the original package and track
downstream acceptance separately.
