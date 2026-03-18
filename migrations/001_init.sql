-- Task queue schema

CREATE TABLE IF NOT EXISTS tasks (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    queue_name TEXT NOT NULL DEFAULT 'default',
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'processing', 'completed')),
    priority SMALLINT NOT NULL DEFAULT 5,
    payload JSONB NOT NULL,
    scheduled_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    max_retries SMALLINT NOT NULL DEFAULT 3 CONSTRAINT chk_max_retries CHECK (max_retries >= 0),
    retry_count SMALLINT NOT NULL DEFAULT 0 CONSTRAINT chk_retry_count CHECK (retry_count >= 0),
    visibility_timeout_secs INTEGER NOT NULL DEFAULT 30 CONSTRAINT chk_visibility_timeout CHECK (visibility_timeout_secs >= 1),
    retry_backoff_base_secs INTEGER NOT NULL DEFAULT 1 CONSTRAINT chk_retry_backoff CHECK (retry_backoff_base_secs >= 0),
    locked_by TEXT,
    visible_after TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    last_error TEXT
);

-- Dequeue: find the highest-priority pending task ready to run.
CREATE INDEX IF NOT EXISTS idx_tasks_dequeue
    ON tasks (queue_name, priority, scheduled_at)
    WHERE status = 'pending';

-- Reclaim sweep: find timed-out processing tasks.
CREATE INDEX IF NOT EXISTS idx_tasks_reclaimable
    ON tasks (queue_name, visible_after)
    WHERE status = 'processing';

-- Archival: find completed tasks older than retention.
CREATE INDEX IF NOT EXISTS idx_tasks_archival
    ON tasks (completed_at)
    WHERE status = 'completed';

-- Aggressive autovacuum for high-churn table
ALTER TABLE tasks SET (
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_vacuum_threshold = 100,
    autovacuum_vacuum_cost_delay = 0
);

-- Dead letter queue
CREATE TABLE IF NOT EXISTS dead_letter_tasks (
    id UUID PRIMARY KEY,
    queue_name TEXT NOT NULL,
    payload JSONB NOT NULL,
    priority SMALLINT NOT NULL,
    max_retries SMALLINT NOT NULL,
    retry_count SMALLINT NOT NULL,
    last_error TEXT,
    original_created_at TIMESTAMPTZ NOT NULL,
    moved_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
