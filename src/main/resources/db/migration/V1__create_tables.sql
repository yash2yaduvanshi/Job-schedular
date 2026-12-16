CREATE TABLE jobs (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    type            TEXT        NOT NULL,
    payload         JSONB       NOT NULL,
    priority        INT         NOT NULL CHECK (priority BETWEEN 0 AND 9),
    status          TEXT        NOT NULL DEFAULT 'QUEUED'
                    CHECK (status IN ('QUEUED', 'RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED')),
    run_at          TIMESTAMPTZ NOT NULL,
    attempts        INT         NOT NULL DEFAULT 0,
    max_attempts    INT         NOT NULL CHECK (max_attempts > 0),
    claimed_by      TEXT,
    lease_until     TIMESTAMPTZ,
    last_error      TEXT,
    idempotency_key TEXT        UNIQUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at     TIMESTAMPTZ,
    -- A running job always has an owner and a lease, and no other job has either.
    CHECK ((status = 'RUNNING') = (claimed_by IS NOT NULL AND lease_until IS NOT NULL))
);

-- Partial indexes: they hold only waiting or running jobs, so they stay small and fast
-- however many finished jobs pile up.
CREATE INDEX jobs_waiting ON jobs (priority DESC, run_at, id) WHERE status = 'QUEUED';
CREATE INDEX jobs_leases ON jobs (lease_until) WHERE status = 'RUNNING';
CREATE INDEX jobs_by_status ON jobs (status, id DESC);

-- One row for every time a job was tried.
CREATE TABLE job_attempts (
    job_id      BIGINT      NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    attempt     INT         NOT NULL,
    worker      TEXT        NOT NULL,
    started_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    outcome     TEXT        CHECK (outcome IN ('SUCCEEDED', 'FAILED', 'LOST', 'RELEASED')),
    error       TEXT,
    PRIMARY KEY (job_id, attempt)
);

-- Every running copy of the application, for the dashboard.
CREATE TABLE workers (
    id         TEXT        PRIMARY KEY,
    slots      INT         NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Used by the demo payment job. The primary key is what stops a job that runs twice from
-- paying twice.
CREATE TABLE demo_payments (
    job_id  BIGINT      PRIMARY KEY,
    amount  BIGINT      NOT NULL,
    paid_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
