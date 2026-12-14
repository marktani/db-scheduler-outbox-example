-- =============================================================================
-- V1: Minimal Production-Ready Outbox Schema (db-scheduler + PostgreSQL 16+)
-- Copy tables 1-3 directly into a Liquibase/Flyway migration.
-- =============================================================================

-- 1. db-scheduler active queue (hot mutable table)
--    PK (task_name, task_instance) enforces concurrency automatically across pods.
CREATE TABLE scheduled_tasks (
    task_name             TEXT                     NOT NULL,
    task_instance         TEXT                     NOT NULL,
    task_data             BYTEA,
    execution_time        TIMESTAMPTZ              NOT NULL,
    picked                BOOLEAN                  NOT NULL,
    picked_by             TEXT,
    last_success          TIMESTAMPTZ,
    last_failure          TIMESTAMPTZ,
    consecutive_failures  INT,
    last_heartbeat        TIMESTAMPTZ,
    version               BIGINT                   NOT NULL,
    priority              SMALLINT,
    PRIMARY KEY (task_name, task_instance)
);

CREATE INDEX execution_time_idx ON scheduled_tasks (execution_time);
CREATE INDEX last_heartbeat_idx ON scheduled_tasks (last_heartbeat);
CREATE INDEX priority_execution_time_idx ON scheduled_tasks (priority DESC, execution_time ASC);

-- High-churn queue table: vacuum every 5,000 dead tuples regardless of total table size.
ALTER TABLE scheduled_tasks SET (
    autovacuum_vacuum_scale_factor = 0.0,
    autovacuum_vacuum_threshold = 5000,
    autovacuum_analyze_scale_factor = 0.0,
    autovacuum_analyze_threshold = 5000
);

-- 2. Permanent Dead-Letter Queue (zero silent drops; partial-indexed for fast alerts & ops)
CREATE TABLE outbox_dead_letters (
    id                UUID        PRIMARY KEY,
    aggregate_id      TEXT        NOT NULL,
    job_type          TEXT        NOT NULL,
    failed_step       TEXT        NOT NULL,
    payload           JSONB       NOT NULL DEFAULT '{}'::jsonb,
    reason            TEXT        NOT NULL DEFAULT 'UNSPECIFIED',
    error_message     TEXT        NULL,
    attempts          INT         NOT NULL,
    failure_count     INT         NOT NULL DEFAULT 1,
    last_failed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    status            TEXT        NOT NULL CHECK (status IN ('DEAD', 'REDRIVEN', 'DISCARDED', 'RESOLVED')),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at       TIMESTAMPTZ NULL,
    resolved_by       TEXT        NULL,
    resolution_note   TEXT        NULL
);

-- Covering partial index: supports O(limit) listing by last_failed_at DESC AND Index-Only Scans for GROUP BY reason.
CREATE INDEX idx_dead_letters_active
    ON outbox_dead_letters (last_failed_at DESC, created_at DESC)
    INCLUDE (reason)
    WHERE status = 'DEAD';

-- Enforces at most ONE open DEAD row per (aggregate_id, job_type); subsequent failures upsert latest state & bump failure_count.
CREATE UNIQUE INDEX uq_dead_letters_one_active
    ON outbox_dead_letters (aggregate_id, job_type)
    WHERE status = 'DEAD';

CREATE INDEX idx_dead_letters_aggregate_id
    ON outbox_dead_letters (aggregate_id, created_at DESC);

-- 3. Append-only immutable step history (pure INSERTs -> zero MVCC dead tuples)
CREATE TABLE outbox_step_history (
    id                BIGSERIAL   PRIMARY KEY,
    aggregate_id      TEXT        NOT NULL,
    job_type          TEXT        NOT NULL,
    step_name         TEXT        NOT NULL,
    attempt           INT         NOT NULL,
    outcome           TEXT        NOT NULL CHECK (outcome IN (
                          'ENQUEUED',
                          'SUCCEEDED',
                          'RECONCILED',
                          'RETRYABLE_FAILURE',
                          'FATAL_ABORTED',
                          'DEAD_LETTERED',
                          'REDRIVEN',
                          'DISCARDED',
                          'RESOLVED'
                      )),
    reason            TEXT        NOT NULL DEFAULT 'UNSPECIFIED',
    duration_ms       BIGINT      NOT NULL DEFAULT 0,
    actor             TEXT        NOT NULL,
    error_message     TEXT        NULL,
    recorded_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_step_history_aggregate_timeline
    ON outbox_step_history (aggregate_id, recorded_at ASC, id ASC);

-- 4. Toy e-commerce order table (delete/replace with your real domain table in prod)
CREATE TABLE example_orders (
    id                UUID        PRIMARY KEY,
    status            TEXT        NOT NULL CHECK (status IN ('CREATED', 'PROCESSING', 'SHIPPED', 'FAILED')),
    sku               TEXT        NOT NULL,
    amount_cents      INT         NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
