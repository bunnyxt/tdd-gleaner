-- Checker schema. Rendered by `tdd-gl checker schema`, which quotes the schema
-- name, sets search_path and wraps everything in one transaction.
--
-- Archive tables are append-only: request, request_item, override_event,
-- snapshot, judgment, checker, policy, batch, batch_event, decision, emission.
-- Mutable working tables: job (queue), emission_queue (outbox), video_state
-- (current state; can be rebuilt from decision and override_event).

CREATE TABLE checker (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text NOT NULL,
    provider text NOT NULL,
    model text NOT NULL,
    input_schema text NOT NULL,
    questions jsonb NOT NULL,
    questions_sha256 text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (name, provider, model, input_schema, questions_sha256)
);

CREATE TABLE policy (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text NOT NULL,
    rule jsonb NOT NULL,
    rule_sha256 text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (name, rule_sha256)
);

CREATE TABLE batch (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text NOT NULL UNIQUE,
    kind text NOT NULL CHECK (kind IN ('stock', 'recheck', 'rollback')),
    policy_id bigint REFERENCES policy (id),
    rollback_of bigint REFERENCES batch (id),
    created_by text,
    note text,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE batch_event (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id bigint NOT NULL REFERENCES batch (id),
    event text NOT NULL,
    actor text,
    detail jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE request (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    request_key text NOT NULL UNIQUE,
    content_sha256 text NOT NULL,
    source text NOT NULL,
    mode text NOT NULL CHECK (mode IN ('new', 'stock', 'recheck')),
    override text CHECK (override IN ('force_include', 'force_exclude', 'auto')),
    batch_id bigint REFERENCES batch (id),
    note text,
    metadata jsonb NOT NULL DEFAULT '{}',
    item_count integer NOT NULL,
    result jsonb NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE override_event (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    aid bigint NOT NULL,
    value text NOT NULL CHECK (value IN ('force_include', 'force_exclude', 'auto')),
    request_id bigint REFERENCES request (id),
    note text,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX override_event_aid ON override_event (aid, id);

CREATE TABLE snapshot (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    aid bigint NOT NULL,
    status text NOT NULL CHECK (status IN ('ok', 'unavailable', 'failed')),
    input_text text,
    input_sha256 text,
    view_outcome text NOT NULL,
    tags_outcome text,
    view_code integer,
    tags_code integer,
    attempts integer NOT NULL,
    worker_ids text[] NOT NULL DEFAULT '{}',
    error text,
    fetched_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((status = 'ok') = (input_text IS NOT NULL))
);
CREATE INDEX snapshot_aid ON snapshot (aid, id);

CREATE TABLE judgment (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    snapshot_id bigint NOT NULL REFERENCES snapshot (id),
    checker_id bigint NOT NULL REFERENCES checker (id),
    status text NOT NULL,
    p_uses_voicebank double precision,
    p_is_vocal_work double precision,
    returned_model text,
    usage jsonb,
    input_tokens integer,
    cost_usd double precision,
    latency_ms integer,
    attempts integer NOT NULL,
    raw_response jsonb,
    error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((status = 'ok') = (p_uses_voicebank IS NOT NULL AND p_is_vocal_work IS NOT NULL))
);
CREATE INDEX judgment_snapshot ON judgment (snapshot_id);

CREATE TABLE job (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    aid bigint NOT NULL,
    kind text NOT NULL CHECK (kind IN ('new', 'override', 'stock', 'recheck')),
    override text CHECK (override IN ('force_include', 'force_exclude')),
    batch_id bigint REFERENCES batch (id),
    policy_id bigint NOT NULL REFERENCES policy (id),
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'running', 'done')),
    claim_token uuid,
    lease_until timestamptz,
    not_before timestamptz NOT NULL DEFAULT now(),
    tries integer NOT NULL DEFAULT 0,
    snapshot_id bigint REFERENCES snapshot (id),
    judgment_id bigint REFERENCES judgment (id),
    decision_id bigint,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((kind = 'override') = (override IS NOT NULL))
);
-- At most one unfinished job per video: concurrent suggestions share it.
CREATE UNIQUE INDEX job_one_open ON job (aid) WHERE status <> 'done';
CREATE INDEX job_ready ON job (id) WHERE status <> 'done';
CREATE INDEX job_batch ON job (batch_id) WHERE batch_id IS NOT NULL;

CREATE TABLE request_item (
    request_id bigint NOT NULL REFERENCES request (id),
    aid bigint NOT NULL,
    metadata jsonb NOT NULL DEFAULT '{}',
    disposition text NOT NULL CHECK (disposition IN
        ('queued', 'coalesced', 'reused', 'already_collected', 'skipped', 'override_cleared')),
    job_id bigint REFERENCES job (id),
    decision_id bigint,
    PRIMARY KEY (request_id, aid)
);
CREATE INDEX request_item_aid ON request_item (aid);
CREATE INDEX request_item_job ON request_item (job_id) WHERE job_id IS NOT NULL;

CREATE TABLE decision (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    aid bigint NOT NULL,
    job_id bigint REFERENCES job (id),
    batch_id bigint REFERENCES batch (id),
    action text NOT NULL CHECK (action IN ('include', 'untrack', 'none')),
    reason text NOT NULL,
    judgment_id bigint REFERENCES judgment (id),
    policy_id bigint REFERENCES policy (id),
    prev_decision_id bigint REFERENCES decision (id),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX decision_aid ON decision (aid, id);
CREATE INDEX decision_batch ON decision (batch_id, id) WHERE batch_id IS NOT NULL;

-- Outbox: decisions recorded but not yet written to the message table.
CREATE TABLE emission_queue (
    decision_id bigint PRIMARY KEY REFERENCES decision (id)
);

CREATE TABLE emission (
    decision_id bigint PRIMARY KEY REFERENCES decision (id),
    message_id bigint NOT NULL,
    emitted_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE video_state (
    aid bigint PRIMARY KEY,
    override text NOT NULL DEFAULT 'auto' CHECK (override IN ('force_include', 'force_exclude', 'auto')),
    last_action text CHECK (last_action IN ('include', 'untrack')),
    last_decision_id bigint REFERENCES decision (id),         -- latest decision of any kind
    last_change_decision_id bigint REFERENCES decision (id),  -- latest include/untrack
    stock_judged_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT now()
);
