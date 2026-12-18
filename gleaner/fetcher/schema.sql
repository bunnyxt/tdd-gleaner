-- Apply once to an empty schema as its owner. The application needs DML
-- privileges only. See docs/discovery.md for the database setup.
BEGIN;
SET LOCAL search_path TO tdd_gleaner_fetcher;

CREATE TABLE instance (
    instance_id text PRIMARY KEY,
    template text NOT NULL,
    source_key text NOT NULL,
    schedule text,
    timezone text,
    ends_at timestamptz,
    last_planned_at timestamptz,
    CHECK ((schedule IS NULL) = (timezone IS NULL))
);

CREATE TABLE schedule_history (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    instance_id text NOT NULL REFERENCES instance,
    scheduled_at timestamptz,
    run_id uuid UNIQUE,
    started_at timestamptz,
    finished_at timestamptz,
    status text NOT NULL CHECK (status IN
        ('pending','missing','skipped','running','complete','partial','failed','timed_out')),
    skip_reason text,
    config_sha256 text,
    params jsonb,
    windows jsonb,
    attempts jsonb,
    requests integer CHECK (requests >= 0),
    failed_attempts integer CHECK (failed_attempts BETWEEN 0 AND requests),
    candidates integer CHECK (candidates >= 0),
    locally_queued integer CHECK (locally_queued >= 0 AND locally_queued <= candidates),
    delivery_enabled boolean,
    error text,
    UNIQUE (instance_id, scheduled_at),
    UNIQUE (instance_id, run_id),
    CHECK (scheduled_at IS NOT NULL OR run_id IS NOT NULL),
    CHECK (status NOT IN ('complete','partial') OR
           (candidates IS NOT NULL AND locally_queued IS NOT NULL AND delivery_enabled IS NOT NULL)),
    CHECK ((run_id IS NULL) = (started_at IS NULL)),
    CHECK ((status = 'skipped') = (skip_reason IS NOT NULL)),
    CHECK (CASE WHEN run_id IS NULL THEN
                 status IN ('pending','missing','skipped') AND finished_at IS NULL
                ELSE status NOT IN ('pending','missing') AND
                     ((status = 'running') = (finished_at IS NULL)) END)
);
CREATE INDEX history_time ON schedule_history ((coalesce(scheduled_at, started_at)));
CREATE INDEX history_active ON schedule_history (instance_id)
    WHERE status IN ('pending','running');

CREATE TABLE delivery_target (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    root_sha256 text NOT NULL,
    origin_sha256 text
);

CREATE TABLE delivery (
    run_id uuid NOT NULL REFERENCES schedule_history(run_id),
    chunk integer NOT NULL CHECK (chunk >= 0),
    request_key text UNIQUE NOT NULL,
    items integer NOT NULL CHECK (items BETWEEN 1 AND 1000),
    body bytea,
    status text NOT NULL CHECK (status IN ('pending','delivered','failed')),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at timestamptz,
    last_attempt_at timestamptz,
    last_error text,
    checker_request_id bigint CHECK (checker_request_id > 0),
    receipt jsonb,
    accepted_at timestamptz,
    PRIMARY KEY (run_id, chunk),
    CHECK ((status = 'pending') = (next_attempt_at IS NOT NULL)),
    CHECK (status <> 'pending' OR octet_length(body) <= 4194304),
    CHECK ((status = 'delivered') = (body IS NULL)),
    CHECK ((status = 'delivered') = (checker_request_id IS NOT NULL)),
    CHECK ((status = 'delivered') = (receipt IS NOT NULL)),
    CHECK ((status = 'delivered') = (accepted_at IS NOT NULL))
);
CREATE INDEX delivery_due ON delivery (next_attempt_at) WHERE status = 'pending';

CREATE TABLE candidate (
    run_id uuid NOT NULL REFERENCES schedule_history(run_id),
    aid bigint NOT NULL CHECK (aid > 0),
    discovered_at timestamptz NOT NULL,
    published_at timestamptz,
    origins jsonb NOT NULL CHECK (jsonb_typeof(origins) = 'array' AND jsonb_array_length(origins) > 0),
    locally_queued boolean NOT NULL,
    chunk integer,
    PRIMARY KEY (run_id, aid),
    FOREIGN KEY (run_id, chunk) REFERENCES delivery(run_id, chunk),
    CHECK (chunk IS NULL OR locally_queued)
);
CREATE INDEX candidate_aid ON candidate (aid);

CREATE TABLE exported_aid (
    instance_id text NOT NULL,
    aid bigint NOT NULL CHECK (aid > 0),
    first_run_id uuid NOT NULL,
    PRIMARY KEY (instance_id, aid),
    FOREIGN KEY (instance_id, first_run_id) REFERENCES schedule_history(instance_id, run_id)
);

CREATE TABLE evocalrank_issue (
    instance_id text NOT NULL,
    issue integer NOT NULL CHECK (issue > 0),
    completed_run_id uuid NOT NULL,
    PRIMARY KEY (instance_id, issue),
    FOREIGN KEY (instance_id, completed_run_id) REFERENCES schedule_history(instance_id, run_id)
);
COMMIT;
