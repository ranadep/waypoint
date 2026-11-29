CREATE TABLE IF NOT EXISTS jobs (
    id           BIGSERIAL PRIMARY KEY,
    queue        TEXT        NOT NULL DEFAULT 'default',
    kind         TEXT        NOT NULL,
    payload      JSONB       NOT NULL DEFAULT '{}',
    status       TEXT        NOT NULL DEFAULT 'queued'
                 CHECK (status IN ('queued', 'running', 'succeeded', 'dead')),
    priority     INT         NOT NULL DEFAULT 0,
    attempts     INT         NOT NULL DEFAULT 0,
    max_attempts INT         NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
    run_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_until  TIMESTAMPTZ,
    last_error   TEXT,
    -- Enqueue with an existing key returns that job instead of creating a duplicate.
    idempotency_key TEXT UNIQUE,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Only unfinished jobs are ever scanned by Claim.
CREATE INDEX IF NOT EXISTS jobs_claimable
    ON jobs (queue, priority DESC, run_at)
    WHERE status IN ('queued', 'running');

-- Durable execution: each finished step of a run is saved once and replayed on retry.
CREATE TABLE IF NOT EXISTS steps (
    job_id     BIGINT      NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    name       TEXT        NOT NULL,
    output     JSONB       NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, name)
);

-- Optional cap on how many jobs of a queue run at once, across all workers.
CREATE TABLE IF NOT EXISTS queues (
    name        TEXT PRIMARY KEY,
    max_running INT  NOT NULL CHECK (max_running > 0)
);
