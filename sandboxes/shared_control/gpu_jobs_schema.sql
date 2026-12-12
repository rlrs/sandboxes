-- Durable serverless GPU job queue (Mode B: CPU sandbox -> pooled GPU workers).
-- Mirrors relay_schema.sql conventions: immutable job specs, lease-fenced
-- worker transitions, and streaming event log.
CREATE TABLE IF NOT EXISTS gpu_jobs_schema_version (
    singleton boolean PRIMARY KEY CHECK(singleton),
    version integer NOT NULL
);
INSERT INTO gpu_jobs_schema_version (singleton, version)
VALUES (true, 1)
ON CONFLICT (singleton) DO NOTHING;

CREATE TABLE IF NOT EXISTS gpu_jobs (
    deployment_id text NOT NULL,
    job_id text NOT NULL,
    pool_name text NOT NULL DEFAULT '',
    caller_sandbox_id text NOT NULL DEFAULT '',
    caller_sandbox_generation bigint NOT NULL DEFAULT 0,
    idempotency_key text,
    request_digest text NOT NULL,
    gpu_model text NOT NULL DEFAULT '',
    gpu_count integer NOT NULL DEFAULT 1 CHECK(gpu_count >= 1),
    min_vram_mb integer NOT NULL DEFAULT 0 CHECK(min_vram_mb >= 0),
    image text NOT NULL DEFAULT '',
    command_json jsonb NOT NULL,
    workdir text NOT NULL DEFAULT '/workspace',
    env_json jsonb NOT NULL DEFAULT '{}'::jsonb,
    allow_egress boolean NOT NULL DEFAULT false,
    timeout_seconds integer NOT NULL DEFAULT 1800 CHECK(timeout_seconds >= 1),
    input_archive_ref text NOT NULL DEFAULT '',
    output_archive_ref text NOT NULL DEFAULT '',
    output_paths_json jsonb NOT NULL DEFAULT '[]'::jsonb,
    state text NOT NULL CHECK(
        state IN ('queued', 'leased', 'succeeded', 'failed', 'cancelled', 'timed_out')
    ),
    attempt integer NOT NULL DEFAULT 0 CHECK(attempt >= 0),
    max_attempts integer NOT NULL DEFAULT 2 CHECK(max_attempts >= 1),
    worker_id text NOT NULL DEFAULT '',
    lease_token text NOT NULL DEFAULT '',
    lease_expires_at timestamptz,
    exit_code integer,
    stdout_tail text NOT NULL DEFAULT '',
    error text NOT NULL DEFAULT '',
    output_uploaded boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    started_at timestamptz,
    completed_at timestamptz,
    PRIMARY KEY (deployment_id, job_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS gpu_jobs_idempotency_idx
    ON gpu_jobs (deployment_id, caller_sandbox_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL AND idempotency_key <> '';

CREATE INDEX IF NOT EXISTS gpu_jobs_queued_idx
    ON gpu_jobs (deployment_id, pool_name, created_at)
    WHERE state = 'queued';

CREATE INDEX IF NOT EXISTS gpu_jobs_lease_idx
    ON gpu_jobs (deployment_id, lease_expires_at)
    WHERE state = 'leased';

CREATE INDEX IF NOT EXISTS gpu_jobs_caller_idx
    ON gpu_jobs (deployment_id, caller_sandbox_id, caller_sandbox_generation);

CREATE TABLE IF NOT EXISTS gpu_job_events (
    deployment_id text NOT NULL,
    job_id text NOT NULL,
    seq bigint NOT NULL,
    stream text NOT NULL CHECK(stream IN ('stdout', 'stderr', 'status')),
    data text NOT NULL,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (deployment_id, job_id, seq),
    FOREIGN KEY (deployment_id, job_id)
        REFERENCES gpu_jobs (deployment_id, job_id)
        ON DELETE CASCADE
);
