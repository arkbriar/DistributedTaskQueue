use std::collections::HashSet;

use chrono::{DateTime, Utc};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    error::TaskQueueError,
    metrics::MetricsCollector,
    models::*,
};

/// Persistent task store backed by PostgreSQL.
#[derive(Clone)]
pub struct TaskStore {
    pool: PgPool,
    metrics: MetricsCollector,
}

impl TaskStore {
    /// Create a new `TaskStore`.
    pub fn new(pool: PgPool, metrics: MetricsCollector) -> Self {
        Self { pool, metrics }
    }

    /// Validate a task submission's queue name, priority, and timing fields.
    fn validate_submission(task: &TaskSubmission) -> Result<(), TaskQueueError> {
        if !validate_queue_name(&task.queue_name) {
            return Err(TaskQueueError::InvalidQueueName(task.queue_name.clone()));
        }
        if !(0..=9).contains(&task.priority) {
            return Err(TaskQueueError::InvalidPriority(task.priority));
        }
        if task.max_retries < 0 {
            return Err(TaskQueueError::InvalidField {
                field: "max_retries",
                reason: "must be >= 0".to_string(),
            });
        }
        if task.visibility_timeout_secs < 1 {
            return Err(TaskQueueError::InvalidField {
                field: "visibility_timeout_secs",
                reason: "must be >= 1".to_string(),
            });
        }
        if task.retry_backoff_base_secs < 0 {
            return Err(TaskQueueError::InvalidField {
                field: "retry_backoff_base_secs",
                reason: "must be >= 0".to_string(),
            });
        }
        if task.delay_secs < 0 {
            return Err(TaskQueueError::InvalidField {
                field: "delay_secs",
                reason: "must be >= 0".to_string(),
            });
        }
        Ok(())
    }

    /// Enqueue a single task. Returns the new task's id.
    /// INSERT and NOTIFY are wrapped in a single transaction so that a NOTIFY
    /// failure cannot leave a committed-but-unreported task (which would cause
    /// callers who retry on error to produce duplicates).
    pub async fn enqueue(&self, task: &TaskSubmission) -> Result<Uuid, TaskQueueError> {
        Self::validate_submission(task)?;

        let mut tx = self.pool.begin().await?;

        let id: (Uuid,) = sqlx::query_as(
            r#"
            INSERT INTO tasks (queue_name, payload, priority, max_retries, visibility_timeout_secs, retry_backoff_base_secs, scheduled_at)
            VALUES ($1, $2, $3, $4, $5, $6, now() + make_interval(secs => $7))
            RETURNING id
            "#,
        )
        .bind(&task.queue_name)
        .bind(&task.payload)
        .bind(task.priority)
        .bind(task.max_retries)
        .bind(task.visibility_timeout_secs)
        .bind(task.retry_backoff_base_secs)
        .bind(f64::from(task.delay_secs))
        .fetch_one(&mut *tx)
        .await?;

        // Only NOTIFY for immediately-runnable tasks inside the transaction.
        if task.delay_secs == 0 {
            sqlx::query(&format!("NOTIFY new_task_{}", task.queue_name))
                .execute(&mut *tx)
                .await?;
        }

        tx.commit().await?;

        self.metrics.inc_enqueued(&task.queue_name, 1);

        Ok(id.0)
    }

    /// Enqueue a batch of tasks in a single transaction. Returns the ids of all inserted tasks.
    pub async fn enqueue_batch(&self, tasks: &[TaskSubmission]) -> Result<Vec<Uuid>, TaskQueueError> {
        // Validate all tasks upfront before starting the transaction.
        for task in tasks {
            Self::validate_submission(task)?;
        }

        let mut tx = self.pool.begin().await?;
        let mut ids = Vec::with_capacity(tasks.len());
        let mut queues = HashSet::new();

        for task in tasks {
            let id: (Uuid,) = sqlx::query_as(
                r#"
                INSERT INTO tasks (queue_name, payload, priority, max_retries, visibility_timeout_secs, retry_backoff_base_secs, scheduled_at)
                VALUES ($1, $2, $3, $4, $5, $6, now() + make_interval(secs => $7))
                RETURNING id
                "#,
            )
            .bind(&task.queue_name)
            .bind(&task.payload)
            .bind(task.priority)
            .bind(task.max_retries)
            .bind(task.visibility_timeout_secs)
            .bind(task.retry_backoff_base_secs)
            .bind(f64::from(task.delay_secs))
            .fetch_one(&mut *tx)
            .await?;

            ids.push(id.0);
            queues.insert(task.queue_name.clone());
        }

        // Only NOTIFY queues that have at least one immediately-runnable task.
        let immediate_queues: HashSet<&String> = tasks
            .iter()
            .filter(|t| t.delay_secs == 0)
            .map(|t| &t.queue_name)
            .collect();
        for queue_name in &immediate_queues {
            sqlx::query(&format!("NOTIFY new_task_{}", queue_name))
                .execute(&mut *tx)
                .await?;
        }

        tx.commit().await?;

        // Update metrics after successful commit.
        for queue_name in &queues {
            let count = tasks.iter().filter(|t| &t.queue_name == queue_name).count() as u64;
            self.metrics.inc_enqueued(queue_name, count);
        }

        Ok(ids)
    }

    /// Dequeue up to `batch_size` pending tasks for the given queue, locking them for the worker.
    pub async fn dequeue(
        &self,
        queue_name: &str,
        worker_id: &str,
        batch_size: i32,
    ) -> Result<Vec<Task>, TaskQueueError> {
        let mut tasks: Vec<Task> = sqlx::query_as(
            r#"
            WITH candidate AS (
                SELECT id FROM tasks
                WHERE queue_name = $1
                  AND status = 'pending'
                  AND scheduled_at <= now()
                ORDER BY priority, scheduled_at
                FOR UPDATE SKIP LOCKED
                LIMIT $3
            )
            UPDATE tasks t
            SET status = 'processing',
                visible_after = now() + make_interval(secs => t.visibility_timeout_secs),
                locked_by = $2,
                updated_at = now()
            FROM candidate
            WHERE t.id = candidate.id
            RETURNING t.*
            "#,
        )
        .bind(queue_name)
        .bind(worker_id)
        .bind(batch_size)
        .fetch_all(&self.pool)
        .await?;

        // RETURNING from UPDATE doesn't preserve CTE ordering; sort in application.
        tasks.sort_by(|a, b| a.priority.cmp(&b.priority).then(a.scheduled_at.cmp(&b.scheduled_at)));

        if !tasks.is_empty() {
            self.metrics.inc_dequeued(queue_name, tasks.len() as u64);
        }

        Ok(tasks)
    }

    /// Acknowledge successful processing of a task (mark completed).
    /// Returns the number of rows affected (0 or 1).
    pub async fn ack(&self, task_id: Uuid, worker_id: &str) -> Result<u64, TaskQueueError> {
        let row: Option<(String,)> = sqlx::query_as(
            r#"
            UPDATE tasks SET status = 'completed', completed_at = now(), locked_by = NULL, updated_at = now()
            WHERE id = $1 AND locked_by = $2 AND status = 'processing'
            RETURNING queue_name
            "#,
        )
        .bind(task_id)
        .bind(worker_id)
        .fetch_optional(&self.pool)
        .await?;

        match row {
            Some((queue_name,)) => {
                self.metrics.inc_completed(&queue_name);
                Ok(1)
            }
            None => Ok(0),
        }
    }

    /// Negative-acknowledge a task: retry if retries remain, otherwise move to DLQ.
    /// Returns the number of rows affected. Metrics are only incremented when a
    /// state change actually occurred (wrong-worker / duplicate nack = no metrics).
    pub async fn nack(
        &self,
        task_id: Uuid,
        worker_id: &str,
        error_message: &str,
    ) -> Result<u64, TaskQueueError> {
        let mut tx = self.pool.begin().await?;

        // Statement 1: attempt retry (retry_count < max_retries).
        // Use RETURNING to get queue_name only when we actually changed a row.
        let retry_row: Option<(String,)> = sqlx::query_as(
            r#"
            UPDATE tasks SET status = 'pending',
                scheduled_at = now() + make_interval(secs => least(retry_backoff_base_secs * power(2, retry_count), 3600)),
                retry_count = retry_count + 1, locked_by = NULL, last_error = $3, updated_at = now()
            WHERE id = $1 AND locked_by = $2 AND status = 'processing' AND retry_count < max_retries
            RETURNING queue_name
            "#,
        )
        .bind(task_id)
        .bind(worker_id)
        .bind(error_message)
        .fetch_optional(&mut *tx)
        .await?;

        if let Some((queue_name,)) = retry_row {
            tx.commit().await?;
            self.metrics.inc_failed(&queue_name, 1);
            // No NOTIFY here — the consumer's next_pending_at timer handles
            // waking at the right time for backoff-delayed retries.
            return Ok(1);
        }

        // Statement 2: move to DLQ (retry_count >= max_retries).
        // The CTE DELETE returns rows only when locked_by/status match, so
        // dlq_row is Some only when we actually moved the task.
        let dlq_row: Option<(String,)> = sqlx::query_as(
            r#"
            WITH removed AS (
                DELETE FROM tasks WHERE id = $1 AND locked_by = $2 AND status = 'processing' AND retry_count >= max_retries RETURNING *
            )
            INSERT INTO dead_letter_tasks (id, queue_name, payload, priority, max_retries, retry_count, last_error, original_created_at)
            SELECT id, queue_name, payload, priority, max_retries, retry_count, $3, created_at FROM removed
            RETURNING queue_name
            "#,
        )
        .bind(task_id)
        .bind(worker_id)
        .bind(error_message)
        .fetch_optional(&mut *tx)
        .await?;

        tx.commit().await?;

        if let Some((queue_name,)) = dlq_row {
            self.metrics.inc_failed(&queue_name, 1);
            self.metrics.inc_dead_lettered(&queue_name, 1);
            tracing::warn!(
                task_id = %task_id,
                queue_name = %queue_name,
                "task moved to dead letter queue after exhausting retries"
            );
            return Ok(1);
        }

        // Neither statement matched — task was already reclaimed, acked, or
        // this is a duplicate nack. No metrics incremented.
        Ok(0)
    }

    /// Extend the visibility timeout for a task currently being processed.
    /// Returns the number of rows affected (0 or 1).
    pub async fn extend_visibility(
        &self,
        task_id: Uuid,
        worker_id: &str,
        additional_secs: i32,
    ) -> Result<u64, TaskQueueError> {
        if additional_secs < 1 {
            return Err(TaskQueueError::InvalidField {
                field: "additional_secs",
                reason: "must be >= 1".to_string(),
            });
        }
        let result = sqlx::query(
            r#"
            UPDATE tasks SET visible_after = GREATEST(visible_after, now()) + make_interval(secs => $3), updated_at = now()
            WHERE id = $1 AND locked_by = $2 AND status = 'processing'
            "#,
        )
        .bind(task_id)
        .bind(worker_id)
        .bind(additional_secs)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected())
    }

    /// Reclaim timed-out tasks that still have retries remaining.
    /// Returns the ids of reclaimed tasks.
    pub async fn reclaim_timed_out(
        &self,
        queue_name: &str,
        batch_size: i32,
    ) -> Result<Vec<Uuid>, TaskQueueError> {
        let rows: Vec<(Uuid,)> = sqlx::query_as(
            r#"
            WITH reclaimable AS (
                SELECT id FROM tasks
                WHERE queue_name = $1 AND status = 'processing' AND visible_after < now() AND retry_count < max_retries
                FOR UPDATE SKIP LOCKED LIMIT $2
            )
            UPDATE tasks t SET status = 'pending',
                scheduled_at = now() + make_interval(secs => least(t.retry_backoff_base_secs * power(2, t.retry_count), 3600)),
                retry_count = t.retry_count + 1, locked_by = NULL, updated_at = now()
            FROM reclaimable WHERE t.id = reclaimable.id RETURNING t.id
            "#,
        )
        .bind(queue_name)
        .bind(batch_size)
        .fetch_all(&self.pool)
        .await?;

        let ids: Vec<Uuid> = rows.into_iter().map(|r| r.0).collect();

        if !ids.is_empty() {
            self.metrics.inc_retried(queue_name, ids.len() as u64);
            tracing::warn!(
                queue_name = %queue_name,
                count = ids.len(),
                "reclaimed timed-out tasks"
            );
        }

        Ok(ids)
    }

    /// Sweep retry-exhausted, timed-out tasks into the dead letter queue.
    /// Returns the number of tasks moved.
    pub async fn sweep_to_dlq(
        &self,
        queue_name: &str,
        batch_size: i32,
    ) -> Result<u64, TaskQueueError> {
        let result = sqlx::query(
            r#"
            WITH expired AS (
                SELECT id FROM tasks
                WHERE queue_name = $1 AND status = 'processing' AND visible_after < now() AND retry_count >= max_retries
                FOR UPDATE SKIP LOCKED LIMIT $2
            ),
            removed AS (
                DELETE FROM tasks t USING expired WHERE t.id = expired.id RETURNING t.*
            )
            INSERT INTO dead_letter_tasks (id, queue_name, payload, priority, max_retries, retry_count, last_error, original_created_at)
            SELECT id, queue_name, payload, priority, max_retries, retry_count, last_error, created_at FROM removed
            "#,
        )
        .bind(queue_name)
        .bind(batch_size)
        .execute(&self.pool)
        .await?;

        let rows = result.rows_affected();

        if rows > 0 {
            self.metrics.inc_failed(queue_name, rows);
            self.metrics.inc_dead_lettered(queue_name, rows);
            tracing::warn!(
                queue_name = %queue_name,
                count = rows,
                "swept tasks to dead letter queue"
            );
        }

        Ok(rows)
    }

    /// Archive (delete) completed tasks older than `retention_secs` for a
    /// specific queue. Returns the number of tasks deleted.
    pub async fn archive_completed(
        &self,
        queue_name: &str,
        retention_secs: i64,
        batch_size: i32,
    ) -> Result<u64, TaskQueueError> {
        if retention_secs < 0 {
            return Err(TaskQueueError::InvalidField {
                field: "retention_secs",
                reason: "must be >= 0".to_string(),
            });
        }
        let result = sqlx::query(
            r#"
            DELETE FROM tasks WHERE id IN (
                SELECT id FROM tasks WHERE queue_name = $1 AND status = 'completed'
                    AND completed_at < now() - make_interval(secs => $2)
                FOR UPDATE SKIP LOCKED LIMIT $3
            )
            "#,
        )
        .bind(queue_name)
        .bind(retention_secs as f64)
        .bind(batch_size)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected())
    }

    /// Return the count of pending tasks in a queue.
    pub async fn queue_depth(&self, queue_name: &str) -> Result<i64, TaskQueueError> {
        let row: (i64,) = sqlx::query_as(
            "SELECT count(*) FROM tasks WHERE queue_name = $1 AND status = 'pending'",
        )
        .bind(queue_name)
        .fetch_one(&self.pool)
        .await?;

        self.metrics.set_queue_depth(queue_name, row.0);

        Ok(row.0)
    }

    /// Return the earliest `scheduled_at` for pending tasks that are not yet
    /// runnable (scheduled_at > now()). Returns `None` if there are no such tasks.
    /// Used by the consumer to set a timer for the next delayed/retried task.
    pub async fn next_pending_at(
        &self,
        queue_name: &str,
    ) -> Result<Option<DateTime<Utc>>, TaskQueueError> {
        let row: Option<(DateTime<Utc>,)> = sqlx::query_as(
            r#"
            SELECT scheduled_at FROM tasks
            WHERE queue_name = $1 AND status = 'pending' AND scheduled_at > now()
            ORDER BY scheduled_at
            LIMIT 1
            "#,
        )
        .bind(queue_name)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(|(ts,)| ts))
    }
}
