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

CREATE TABLE IF NOT EXISTS registry_meta (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    generation BIGINT NOT NULL DEFAULT 0 CHECK (generation >= 0)
);
INSERT INTO registry_meta (singleton, generation) VALUES (TRUE, 0) ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS registry_images (
    image_ref TEXT NOT NULL,
    repository TEXT NOT NULL,
    tag TEXT NOT NULL,
    last_used_at TEXT NOT NULL,
    PRIMARY KEY (repository, tag)
);

CREATE TABLE IF NOT EXISTS registry_leases (
    repository TEXT NOT NULL,
    tag TEXT NOT NULL,
    owner TEXT NOT NULL,
    acquired_at TEXT NOT NULL,
    renewed_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    digest TEXT NOT NULL,
    PRIMARY KEY (repository, tag, owner)
);

CREATE TABLE IF NOT EXISTS image_roots (
    repository TEXT NOT NULL,
    manifest_digest TEXT NOT NULL,
    config_digest TEXT NOT NULL,
    old_root TEXT NOT NULL,
    new_root TEXT NOT NULL,
    wave TEXT NOT NULL,
    state TEXT NOT NULL,
    build_input INTEGER NOT NULL,
    updated DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (repository, manifest_digest)
);
CREATE INDEX IF NOT EXISTS image_roots_wave ON image_roots (wave, state);

CREATE TABLE IF NOT EXISTS image_roots_journal (
    seq BIGSERIAL PRIMARY KEY,
    at DOUBLE PRECISION NOT NULL,
    repository TEXT NOT NULL,
    manifest_digest TEXT NOT NULL,
    from_state TEXT,
    to_state TEXT NOT NULL,
    new_root TEXT NOT NULL,
    detail TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS image_tags (
    repository TEXT NOT NULL,
    tag TEXT NOT NULL,
    manifest_digest TEXT NOT NULL,
    recorded DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (repository, tag)
);

CREATE TABLE IF NOT EXISTS image_oci_releases (
    repository TEXT NOT NULL,
    manifest_digest TEXT NOT NULL,
    layer_bytes BIGINT NOT NULL,
    released DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (repository, manifest_digest)
);

CREATE TABLE IF NOT EXISTS toolkits (
    name TEXT NOT NULL,
    tag TEXT NOT NULL,
    root TEXT NOT NULL,
    recorded DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (name, tag)
);

CREATE TABLE IF NOT EXISTS toolkit_roots (
    name TEXT NOT NULL,
    root TEXT NOT NULL,
    recorded DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (name, root)
);

CREATE TABLE IF NOT EXISTS toolkit_compositions (
    image_root TEXT NOT NULL,
    toolkits TEXT NOT NULL,
    root TEXT NOT NULL,
    recorded DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (image_root, toolkits)
);

CREATE TABLE IF NOT EXISTS recipes (
    name TEXT PRIMARY KEY,
    image_id TEXT NOT NULL,
    retention TEXT NOT NULL,
    registered DOUBLE PRECISION NOT NULL,
    environment TEXT,
    source TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS recipes_by_image ON recipes (image_id);
CREATE INDEX IF NOT EXISTS recipes_by_environment ON recipes (environment, name);

CREATE TABLE IF NOT EXISTS recipe_images (
    image_id TEXT PRIMARY KEY,
    recipe_sha256 TEXT NOT NULL,
    recipe TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'absent',
    build_id TEXT,
    error TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    changed DOUBLE PRECISION NOT NULL,
    oci TEXT NOT NULL DEFAULT 'present',
    kind TEXT NOT NULL DEFAULT 'build',
    base TEXT
);

CREATE TABLE IF NOT EXISTS name_tasks (
    environment TEXT NOT NULL,
    task_id TEXT NOT NULL,
    name TEXT NOT NULL,
    PRIMARY KEY (environment, task_id)
);
CREATE INDEX IF NOT EXISTS name_tasks_by_name ON name_tasks (name);

CREATE TABLE IF NOT EXISTS gateway_images (
    record_id TEXT PRIMARY KEY,
    record_json TEXT NOT NULL
);
