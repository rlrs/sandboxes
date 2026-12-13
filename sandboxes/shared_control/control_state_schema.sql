-- Additive gateway/autoscaler control tables in the shared PostgreSQL routing schema.
-- Executed idempotently on fresh and upgraded deployments by PostgresRoutingStore.migrate().

CREATE TABLE IF NOT EXISTS control_records (
    namespace TEXT NOT NULL CHECK (namespace IN ('heartbeat', 'bootstrap')),
    record_id TEXT NOT NULL CHECK (length(record_id) > 0),
    payload TEXT NOT NULL,
    PRIMARY KEY (namespace, record_id)
);

CREATE TABLE IF NOT EXISTS metric_events (
    sequence BIGSERIAL PRIMARY KEY,
    timestamp TEXT NOT NULL,
    timestamp_epoch DOUBLE PRECISION NOT NULL,
    kind TEXT NOT NULL,
    data_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS metric_events_kind_sequence
    ON metric_events (kind, sequence DESC);

CREATE INDEX IF NOT EXISTS metric_events_timestamp
    ON metric_events (timestamp_epoch);

CREATE TABLE IF NOT EXISTS provider_operations (
    operation_id TEXT PRIMARY KEY,
    intent_key TEXT NOT NULL,
    kind TEXT NOT NULL,
    deployment_id TEXT NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('sandbox', 'builder')),
    state TEXT NOT NULL,
    request_json TEXT NOT NULL,
    response_json TEXT NOT NULL,
    target_job_ids_json TEXT NOT NULL,
    created_at_us BIGINT NOT NULL,
    updated_at_us BIGINT NOT NULL,
    last_error TEXT NOT NULL,
    UNIQUE (deployment_id, kind, intent_key)
);

CREATE INDEX IF NOT EXISTS provider_operations_state_idx
    ON provider_operations (kind, state, updated_at_us);

CREATE TABLE IF NOT EXISTS operation_slots (
    deployment_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    base_key TEXT NOT NULL,
    incarnation BIGINT NOT NULL,
    state TEXT NOT NULL,
    updated_at_us BIGINT NOT NULL,
    PRIMARY KEY (deployment_id, kind, base_key)
);

CREATE TABLE IF NOT EXISTS pending_delete_attempts (
    deployment_id TEXT NOT NULL,
    sandbox_id TEXT NOT NULL,
    delete_operation_id TEXT NOT NULL,
    attempted_at_us BIGINT NOT NULL,
    PRIMARY KEY (deployment_id, sandbox_id, delete_operation_id)
);

CREATE TABLE IF NOT EXISTS stuck_start_sightings (
    deployment_id TEXT NOT NULL,
    job_id TEXT NOT NULL,
    sandbox_id TEXT NOT NULL,
    generation BIGINT NOT NULL,
    operation_id TEXT NOT NULL,
    first_seen_us BIGINT NOT NULL,
    PRIMARY KEY (deployment_id, job_id, sandbox_id, generation, operation_id)
);

CREATE TABLE IF NOT EXISTS drain_intents (
    deployment_id TEXT NOT NULL,
    job_id TEXT NOT NULL,
    role TEXT NOT NULL,
    token TEXT NOT NULL UNIQUE,
    state TEXT NOT NULL,
    created_at_us BIGINT NOT NULL,
    updated_at_us BIGINT NOT NULL,
    PRIMARY KEY (deployment_id, job_id)
);
