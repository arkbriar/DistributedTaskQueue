# Distributed Task Queue

## Meta

- **Consumer**: coding agent implementing directly from this design
- **Scope**:
  - Task submission with payload, priority, retry policy, and scheduling delay
  - Concurrent task claiming with at-least-once delivery
  - Visibility-timeout-based redelivery of unacknowledged tasks
  - Priority-ordered dequeue
  - Delayed/scheduled task support
  - Durable persistence in PostgreSQL — no data loss on crash
  - Dead letter queue (DLQ) for tasks exceeding max retries
  - Metrics: queue depth, processing latency, retry counts, dead letter counts
  - Horizontal scaling: multiple producers and consumers across processes
- **Out of scope**:
  - Exactly-once delivery (at-least-once is the guarantee; consumers must be idempotent)
  - Task dependencies or DAG workflows
  - Multi-tenant queue isolation
  - Task result storage (consumers handle results externally)
  - Admin UI or REST API (library-level API only)
  - Automatic PG schema migrations (SQL files provided; migration tool is the consumer's choice)
  - Rate limiting or throttling
- **Detail level**: component-level behavior, PostgreSQL schema, SQL query patterns, Rust module structure

## Context

The system distributes work across multiple consumers with a guarantee that every submitted task is processed at least once, even if consumers crash mid-processing. PostgreSQL is the sole infrastructure dependency — no Redis, no RabbitMQ, no additional message brokers.

**Critical path**: the task lifecycle from claim through processing to completion or redelivery. Two constraints create a fundamental tension:

1. The claiming transaction **must not** remain open during processing. PostgreSQL's MVCC means a long-held transaction prevents VACUUM from cleaning dead tuples across the entire database, causing unbounded table and index bloat that degrades and eventually crashes the system. This is a well-documented failure mode of PostgreSQL-backed queues.
2. The system **must** redeliver tasks when a consumer crashes mid-processing, to satisfy the at-least-once guarantee.

These two constraints together force a two-transaction design: one short transaction to claim the task (setting a visibility timeout), processing outside any transaction, and a second short transaction to acknowledge completion. Crash recovery relies on the visibility timeout expiring, making the task available to other consumers.

**Why the standard approach is sufficient**: `SELECT ... FOR UPDATE SKIP LOCKED` (PostgreSQL 9.5+) provides row-level locking with non-blocking skip semantics, which is the industry-standard pattern for concurrent task claiming from PostgreSQL. Combined with visibility timeouts and partial indexes, this handles high throughput without additional infrastructure.

**Design parameters** (from stakeholder input during design review, not from input requirements):

- Task processing duration is short and predictable (<60s). This informed the choice of visibility timeout over heartbeat/lease (D1). If task durations become variable or long-running, the extend_visibility API provides a safety valve, but the heartbeat model should be reconsidered.
- Target throughput is 1K-10K tasks/sec. This informed the single-table strategy with aggressive autovacuum and background archival (D3, D9). At significantly higher throughput, architectural changes (partitioning, sharding) may be needed.

**Ambiguity interpretations**:

- "Retry policy" (from the input requirement "metadata (priority, retry policy, scheduling delay)") is interpreted as three parameters: `max_retries` (redelivery attempts before DLQ), `visibility_timeout_secs` (how long before a claimed task is considered abandoned), and `retry_backoff_base_secs` (base for exponential backoff delay: `base * 2^retry_count` seconds). Exponential backoff was chosen over simpler alternatives (fixed delay, no delay) because it reduces thundering-herd effects on retries — multiple tasks failing simultaneously will spread their retries over increasing intervals rather than all retrying at the same time. The specific formula and base value are implementer-configurable defaults, not hard requirements.
- "Configurable timeout" is interpreted as per-task, set by the producer at submission time. An alternative interpretation (system-wide configuration) was considered but rejected: per-task timeouts are strictly more flexible and cost nothing extra (one column in the schema).
- The schema includes a `queue_name` column (default: `'default'`) enabling multiple logical queues in a single table. The input describes "a distributed task queue" (singular). This addition costs one column and one WHERE clause in the dequeue index — it does not add architectural complexity, and it enables natural separation of workloads without schema changes.

**Constraints discovered during research**:

- LISTEN/NOTIFY requires a dedicated PostgreSQL connection that bypasses connection poolers (PgBouncer in transaction mode drops LISTEN state). Each consumer needs one non-pooled connection for notifications.
- At high throughput, completed rows accumulate rapidly. Without active cleanup, the tasks table grows unboundedly, degrading dequeue index performance. Batch archival with aggressive autovacuum tuning is necessary.
- Partial indexes (`WHERE status = 'pending'`) are critical for dequeue performance — they keep the index small (only active work) regardless of total table size.
- `FOR UPDATE SKIP LOCKED` in a CTE subquery is the correct pattern for atomic claim-and-update. The subquery selects the candidate, the outer UPDATE claims it, and SKIP LOCKED ensures concurrent consumers never block each other.

## Decision Log

| # | Decision | Choice | Alternative | What's Lost |
|---|----------|--------|-------------|-------------|
| D1 | Task claim mechanism | Visibility timeout with extend API | Lease+heartbeat | Auto-adaptation to variable duration (acceptable: tasks are <60s) |
| D2 | Consumer notification | LISTEN/NOTIFY + poll fallback (5s) | Polling only | Single-connection simplicity (need 1 dedicated conn per consumer) |
| D3 | Table strategy | Single `tasks` table + background archival | Time-based partitioning | Instant partition drops (mitigated by batch DELETE; partitioning complicates dequeue for delayed tasks spanning partitions) |
| D4 | Dead letter storage | Separate `dead_letter_tasks` table | Inline status in main table | Single-table simplicity (but at high throughput, dead rows bloat the hot dequeue index) |
| D5 | Priority dequeue | Composite partial index `(priority, scheduled_at) WHERE status='pending'` | Separate table per priority | Zero cross-priority contention (composite index sufficient at this scale) |
| D6 | Delayed tasks | `scheduled_at` column, filtered in dequeue WHERE clause | Separate delayed queue | Separation of concerns (one table + one WHERE clause is simpler) |
| D7 | Metrics | Application-level Prometheus counters + periodic PG queries for queue depth | Custom PG counters table | Real-time DB-side counters (app metrics are more flexible and standard) |
| D8 | Rust stack | tokio + sqlx (compile-time query verification) | diesel-async, tokio-postgres | Diesel's schema-level type safety (sqlx compile-time checks + async-native is better fit) |
| D9 | Completed task cleanup | Background archival: batch DELETE completed tasks beyond retention | Per-ack DELETE | Immediate cleanup (but per-row DELETE at high throughput adds txn overhead; batch is cheaper) |
| D10 | Connection management | Dedicated NOTIFY conn + sqlx connection pool | Single pool for everything | Uniform connection handling (NOTIFY requires non-pooled conn regardless) |

**D1: Visibility Timeout**

On claim, the worker sets `visible_after = now() + visibility_timeout`. The dequeue query only matches tasks where `status = 'pending' AND scheduled_at <= now()`. Separately, a reclaim sweep (running every poll cycle on every consumer, using `SKIP LOCKED` to distribute work) finds timed-out tasks (`status = 'processing' AND visible_after < now()`) and resets them to `pending` with a backoff delay on `scheduled_at`. No dedicated reaper process is needed — the sweep is distributed across consumers.

Alternative — lease+heartbeat: requires a background reaper process, per-task heartbeat threads, and fencing tokens (generation counter) to prevent stale workers from overwriting reclaimed tasks. The additional complexity is not justified when task durations are short and predictable (<60s). The visibility extend API provides a safety valve for unexpectedly long tasks.

**D3: Single Table + Background Archival**

Time-based partitioning was rejected because delayed tasks (submitted with `scheduled_at` in the future) span creation-time partitions, forcing the dequeue query to scan across partitions. Status-based list partitioning was rejected because PostgreSQL implements cross-partition row moves as DELETE+INSERT, doubling write amplification on every status change.

Instead: a single `tasks` table with partial indexes keeps the dequeue path fast. The partial index `WHERE status = 'pending'` contains only active work — its size is proportional to queue depth, not total rows. Aggressive autovacuum settings (`autovacuum_vacuum_scale_factor = 0.01`) keep dead tuples from the frequent status UPDATEs under control. A background archival process periodically batch-deletes completed rows older than a configurable retention period.

## Design

### Schema

**Responsibility**: define the PostgreSQL tables, indexes, and constraints that durably store task state.

**Tables**:

`tasks` — the single hot table for all active task lifecycle:

| Column | Type | Default | Purpose |
|--------|------|---------|---------|
| `id` | `UUID` | `gen_random_uuid()` | Primary key. Passed to consumers as the task handle. |
| `queue_name` | `TEXT NOT NULL` | `'default'` | Logical queue name. Allows multiple independent queues in one table. |
| `status` | `TEXT NOT NULL` | `'pending'` | One of: `pending`, `processing`, `completed`. CHECK constraint enforces valid values. |
| `priority` | `SMALLINT NOT NULL` | `5` | 0 = highest priority, 9 = lowest. Lower value dequeues first. |
| `payload` | `JSONB NOT NULL` | — | Task payload. Consumers deserialize this. |
| `scheduled_at` | `TIMESTAMPTZ NOT NULL` | `now()` | Earliest time the task may be dequeued. Set to the future for delayed tasks. On retry, set to `now() + backoff`. |
| `created_at` | `TIMESTAMPTZ NOT NULL` | `now()` | Insertion time. Immutable after creation. |
| `updated_at` | `TIMESTAMPTZ NOT NULL` | `now()` | Last modification time. Updated on every status change. |
| `max_retries` | `SMALLINT NOT NULL` | `3` | Maximum redelivery attempts before routing to DLQ. |
| `retry_count` | `SMALLINT NOT NULL` | `0` | Total delivery attempts beyond the first. Incremented by both timeout reclaims and explicit nacks — both are delivery failures. A task with `max_retries = 3` gets at most 4 total delivery attempts (1 original + 3 retries). A timeout followed by a nack on the next attempt consumes 2 retry slots: the timeout was a failed delivery, and the nack is another. This matches SQS's `ApproximateReceiveCount` semantics. |
| `visibility_timeout_secs` | `INTEGER NOT NULL` | `30` | Seconds before a claimed task becomes reclaimable. Per-task, set by the producer. |
| `retry_backoff_base_secs` | `INTEGER NOT NULL` | `1` | Base for exponential backoff on retry: delay = min(base * 2^retry_count, 3600) seconds. Capped at 3600s (1 hour) to prevent overflow with high retry counts. |
| `locked_by` | `TEXT` | `NULL` | Worker ID that currently holds this task. NULL when pending or completed. |
| `visible_after` | `TIMESTAMPTZ NOT NULL` | `now()` | Time after which a `processing` task becomes reclaimable. Set to `now() + visibility_timeout_secs` on claim. |
| `completed_at` | `TIMESTAMPTZ` | `NULL` | When the task was acknowledged as completed. NULL until completion. Used by archival. |
| `last_error` | `TEXT` | `NULL` | Error message from the most recent failed attempt. Updated on nack. Not in input requirements, but necessary for DLQ inspection — without it, a dead-lettered task provides no diagnostic context for why it failed. |

`dead_letter_tasks` — tasks that exhausted all retries:

| Column | Type | Default | Purpose |
|--------|------|---------|---------|
| `id` | `UUID` | — | Original task ID. Primary key. |
| `queue_name` | `TEXT NOT NULL` | — | Original queue name. |
| `payload` | `JSONB NOT NULL` | — | Original payload, preserved for inspection and replay. |
| `priority` | `SMALLINT NOT NULL` | — | Original priority. |
| `max_retries` | `SMALLINT NOT NULL` | — | How many retries were allowed. |
| `retry_count` | `SMALLINT NOT NULL` | — | Final retry count (equals max_retries). |
| `last_error` | `TEXT` | — | Error from the final attempt. |
| `original_created_at` | `TIMESTAMPTZ NOT NULL` | — | When the task was originally submitted. |
| `moved_at` | `TIMESTAMPTZ NOT NULL` | `now()` | When the task was moved to DLQ. |

**Indexes**:

```sql
-- Dequeue: find the highest-priority pending task ready to run.
-- Partial index keeps size proportional to queue depth, not total rows.
CREATE INDEX idx_tasks_dequeue
    ON tasks (queue_name, priority, scheduled_at)
    WHERE status = 'pending';

-- Reclaim sweep: find timed-out processing tasks.
CREATE INDEX idx_tasks_reclaimable
    ON tasks (queue_name, visible_after)
    WHERE status = 'processing';

-- Archival: find completed tasks older than retention.
CREATE INDEX idx_tasks_archival
    ON tasks (completed_at)
    WHERE status = 'completed';
```

**Edge cases**:

- **Payload size**: PostgreSQL TOAST handles payloads up to ~1 GB transparently, but large payloads degrade dequeue performance because the row data must be fetched. Producers should store large data externally and reference it in the payload. The schema does not enforce a size limit — this is the producer's responsibility.
- **Clock skew**: All timestamps use PostgreSQL's `now()` (transaction start time) or `statement_timestamp()`, never application-side clocks. This ensures consistency across producers and consumers on different hosts.
- **Queue name validation**: Queue names are used in PostgreSQL NOTIFY channel identifiers (`new_task_{queue_name}`). They must contain only alphanumeric characters and underscores (`[a-zA-Z0-9_]+`). The TaskStore and Consumer must validate queue names at construction time and reject invalid ones. Queue names are plain text with no enforcement of uniqueness or namespacing — consumers must agree on naming conventions.

**Autovacuum tuning** (applied via `ALTER TABLE`):

```sql
ALTER TABLE tasks SET (
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_vacuum_threshold = 100,
    autovacuum_vacuum_cost_delay = 0
);
```

This triggers autovacuum when 1% of rows are dead (vs default 20%), starts after just 100 dead rows, and removes the cost-based delay so vacuum runs at full speed. Essential for a table with constant UPDATE churn.

### TaskStore

**Responsibility**: encapsulate all PostgreSQL operations for the task lifecycle behind an async Rust interface.

**Behavior**:

- **enqueue(task)**: INSERT a row into `tasks` with status `pending`. Set `scheduled_at` to `now()` for immediate tasks or a future timestamp for delayed tasks. After INSERT, execute `NOTIFY new_task_{queue_name}` on the queue's notification channel. Returns the generated task `id`.

- **dequeue(queue_name, worker_id, batch_size)**: claim up to `batch_size` tasks in a single transaction:
  ```sql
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
  RETURNING t.*;
  ```
  Returns a `Vec<Task>`. Empty vec means no work available. Batch dequeue (`LIMIT > 1`) is used instead of single-task dequeue to reduce database round-trips under high throughput — one query claims N tasks rather than N queries claiming 1 each.

  **Ordering semantics**: tasks are dequeued in `(priority ASC, scheduled_at ASC)` order. Within the same priority, earlier `scheduled_at` values dequeue first. For delayed tasks that become eligible simultaneously, this means they dequeue in the order of their scheduled time, not their submission time. Tasks submitted later with an earlier `scheduled_at` will dequeue first — this is intentional: `scheduled_at` represents the producer's intended execution order.

- **ack(task_id, worker_id)**: mark task as completed:
  ```sql
  UPDATE tasks
  SET status = 'completed',
      completed_at = now(),
      locked_by = NULL,
      updated_at = now()
  WHERE id = $1 AND locked_by = $2 AND status = 'processing';
  ```
  The `locked_by` check ensures only the owning worker can ack. Returns the number of rows affected (0 means the task was already reclaimed by another worker — the current worker should discard its result).

- **nack(task_id, worker_id, error_message)**: explicitly report a processing failure. Runs two statements in a single transaction. First, attempt retry (reset to pending with backoff). If that affects 0 rows (retries exhausted), move to DLQ. Exactly one path executes per call:
  ```sql
  BEGIN;

  -- Statement 1: retry (if retries remaining)
  UPDATE tasks
  SET status = 'pending',
      scheduled_at = now() + make_interval(secs => least(retry_backoff_base_secs * power(2, retry_count), 3600)),
      retry_count = retry_count + 1,
      locked_by = NULL,
      last_error = $3,
      updated_at = now()
  WHERE id = $1 AND locked_by = $2 AND status = 'processing'
    AND retry_count < max_retries;
  -- Check rows_affected. If > 0, skip statement 2.

  -- Statement 2: DLQ (only if statement 1 affected 0 rows)
  WITH removed AS (
      DELETE FROM tasks
      WHERE id = $1 AND locked_by = $2 AND status = 'processing'
        AND retry_count >= max_retries
      RETURNING *
  )
  INSERT INTO dead_letter_tasks (id, queue_name, payload, priority, max_retries, retry_count, last_error, original_created_at)
  SELECT id, queue_name, payload, priority, max_retries, retry_count, $3, created_at
  FROM removed;

  COMMIT;
  ```
  If the task was already reclaimed (`locked_by` mismatch), both statements affect 0 rows — the nack is a no-op. This is correct: the reclaiming consumer is now responsible for the task.

- **extend_visibility(task_id, worker_id, additional_secs)**: extend the visibility timeout for a task currently being processed. Not in input requirements but directly implied by the visibility timeout model (D1): without it, any task exceeding its timeout is redelivered with no recourse. This is the safety valve that makes fixed timeouts viable for occasional slow tasks:
  ```sql
  UPDATE tasks
  SET visible_after = now() + make_interval(secs => $3),
      updated_at = now()
  WHERE id = $1 AND locked_by = $2 AND status = 'processing';
  ```
  Returns rows affected. 0 means the task was already reclaimed — the worker should stop processing.

- **reclaim_timed_out(queue_name, batch_size)**: find timed-out tasks and reset them for redelivery:
  ```sql
  WITH reclaimable AS (
      SELECT id FROM tasks
      WHERE queue_name = $1
        AND status = 'processing'
        AND visible_after < now()
        AND retry_count < max_retries
      FOR UPDATE SKIP LOCKED
      LIMIT $2
  )
  UPDATE tasks t
  SET status = 'pending',
      scheduled_at = now() + make_interval(secs => least(t.retry_backoff_base_secs * power(2, t.retry_count), 3600)),
      retry_count = t.retry_count + 1,
      locked_by = NULL,
      updated_at = now()
  FROM reclaimable
  WHERE t.id = reclaimable.id
  RETURNING t.id;
  ```
  Uses `SKIP LOCKED` so multiple consumers can run this concurrently without contention — each claims different expired rows.

- **sweep_to_dlq(queue_name, batch_size)**: move retry-exhausted tasks to the dead letter table:
  ```sql
  WITH expired AS (
      SELECT id FROM tasks
      WHERE queue_name = $1
        AND status = 'processing'
        AND visible_after < now()
        AND retry_count >= max_retries
      FOR UPDATE SKIP LOCKED
      LIMIT $2
  ),
  removed AS (
      DELETE FROM tasks t
      USING expired
      WHERE t.id = expired.id
      RETURNING t.*
  )
  INSERT INTO dead_letter_tasks (id, queue_name, payload, priority, max_retries, retry_count, last_error, original_created_at)
  SELECT id, queue_name, payload, priority, max_retries, retry_count, last_error, created_at
  FROM removed;
  ```

- **archive_completed(retention_secs, batch_size)**: delete completed tasks older than the retention period:
  ```sql
  DELETE FROM tasks
  WHERE id IN (
      SELECT id FROM tasks
      WHERE status = 'completed'
        AND completed_at < now() - make_interval(secs => $1)
      FOR UPDATE SKIP LOCKED
      LIMIT $2
  );
  ```
  Uses `FOR UPDATE SKIP LOCKED` so multiple consumers running archival concurrently select non-overlapping rows, avoiding redundant DELETE attempts and serialization conflicts. Returns number of rows deleted. Caller repeats until 0 rows deleted.

- **queue_depth(queue_name)**: count pending tasks. For high throughput, use the approximate count from `pg_class.reltuples` as a fast path, falling back to exact `SELECT count(*)` when precision is needed. The approximate count is per-table, not per-queue, so for queue-specific depth, an exact count query with the partial index is necessary:
  ```sql
  SELECT count(*) FROM tasks
  WHERE queue_name = $1 AND status = 'pending';
  ```
  This hits the `idx_tasks_dequeue` partial index and counts only pending rows.

**Interfaces**: Rust `TaskStore` struct. All methods are `async` and return `Result<T, TaskQueueError>`.

```rust
pub struct TaskStore {
    pool: sqlx::PgPool,
    metrics: MetricsCollector,
}

impl TaskStore {
    pub async fn new(pool: sqlx::PgPool, metrics: MetricsCollector) -> Result<Self, TaskQueueError>;
    // ... all methods described above
}
```

The `MetricsCollector` is passed at construction time. TaskStore increments the relevant counters (enqueued, dequeued, completed, failed, retried, dead_lettered) within each operation.

**Edge cases**:

- **ack/nack after reclaim**: If a worker's task was reclaimed (visibility expired) and another worker claimed it, the original worker's ack/nack will affect 0 rows (due to `locked_by` check). The worker must check the return value and discard its result. This is a normal condition under at-least-once delivery.
- **Concurrent nack and reclaim**: A consumer's explicit nack and the reclaim sweep may race on the same task. Both use `locked_by` and `status = 'processing'` as conditions, so exactly one will succeed. The other will be a no-op (0 rows affected).
- **Connection pool exhaustion**: All operations acquire a connection from the pool for the duration of a single short transaction. If the pool is exhausted, operations will wait up to the pool's connection timeout, then return an error. The consumer should back off and retry.

### Producer

**Responsibility**: accept task submissions and persist them durably.

**Behavior**: Calls `TaskStore::enqueue`. The producer is a thin wrapper — it constructs the task parameters and delegates to TaskStore. Multiple producers across processes submit concurrently; PostgreSQL serializes the INSERTs.

The producer fires a `NOTIFY` after each enqueue. For batch submissions (multiple tasks in one call), the producer enqueues all tasks in a single transaction and fires one `NOTIFY` at the end. Consumers that wake up will drain all available work, so a single notification is sufficient.

**Interfaces**:

```rust
pub struct TaskSubmission {
    pub queue_name: String,       // default: "default"
    pub payload: serde_json::Value,
    pub priority: i16,            // 0-9, default: 5
    pub max_retries: i16,         // default: 3
    pub visibility_timeout_secs: i32, // default: 30
    pub retry_backoff_base_secs: i32, // default: 1
    pub delay_secs: i32,          // default: 0 (immediate)
}

pub async fn submit(&self, task: TaskSubmission) -> Result<Uuid, TaskQueueError>;
pub async fn submit_batch(&self, tasks: Vec<TaskSubmission>) -> Result<Vec<Uuid>, TaskQueueError>;
```

**Edge cases**:

- **NOTIFY failure**: If the NOTIFY fails after a successful INSERT, the task is still persisted. The poll fallback will pick it up within 5 seconds. NOTIFY is best-effort — it is not transactionally critical.
- **Batch partial failure**: `submit_batch` runs in a single transaction. If any INSERT fails, the entire batch rolls back. The producer receives an error and must retry the whole batch.

### Consumer

**Responsibility**: orchestrate the claim-process-acknowledge loop for a single worker.

**Behavior**: A consumer runs a continuous loop with two wake-up sources:

1. **NOTIFY wake-up**: The NotificationListener receives a notification on the queue's channel. The consumer immediately attempts to dequeue.
2. **Poll timer**: Every 5 seconds, regardless of notifications. This catches missed notifications (consumer was disconnected when NOTIFY fired) and is the trigger for sweep operations.

On each iteration (whether triggered by NOTIFY or poll):

1. Call `TaskStore::reclaim_timed_out(queue_name, 100)` — reclaim expired tasks, distributed across consumers via SKIP LOCKED.
2. Call `TaskStore::sweep_to_dlq(queue_name, 100)` — move retry-exhausted tasks to DLQ.
3. Call `TaskStore::dequeue(queue_name, worker_id, available_slots)` — claim tasks up to the number of available processing slots.
4. For each claimed task, spawn a tokio task that:
   a. Calls the user-registered handler function with the task payload.
   b. On success: calls `TaskStore::ack(task_id, worker_id)`. If ack returns 0 rows (task was reclaimed by another consumer during processing), log a warning and release the concurrency permit — the other consumer is now responsible. No further action.
   c. On failure (handler returns Err or panics): calls `TaskStore::nack(task_id, worker_id, error_message)`.
   d. If any TaskStore call (ack or nack) fails due to a DB error, log the error and release the concurrency permit. No retry queue is maintained — the task's visibility timeout will expire and it will be reclaimed. This is correct under at-least-once semantics and avoids the complexity of a local retry buffer.
5. Periodically (every 60 seconds), call `TaskStore::archive_completed(retention_secs, 1000)` in a loop until 0 rows are returned.

The consumer maintains a concurrency semaphore (configurable, default: 10). `available_slots = semaphore.available_permits()`. When all slots are occupied, the consumer skips dequeue and waits for a slot to free.

**Interfaces**:

```rust
pub struct ConsumerConfig {
    pub queue_name: String,
    pub worker_id: String,            // unique per consumer instance
    pub concurrency: usize,           // max simultaneous tasks, default: 10
    pub poll_interval_secs: u64,      // default: 5 (see justification below)
    pub batch_size: usize,            // max tasks per dequeue, default: 10
    pub archival_retention_secs: i64, // default: 3600 (1 hour)
    pub shutdown_grace_period_secs: u64, // default: 30
    pub notify_pg_url: Option<String>,   // direct PG URL for LISTEN/NOTIFY; None = poll-only mode
}

pub struct Consumer {
    store: TaskStore,       // shared; TaskStore is Clone (wraps Arc<PgPool>)
    config: ConsumerConfig,
    listener: Option<NotificationListener>, // created from notify_pg_url if provided
    metrics: MetricsCollector,              // same instance as TaskStore's
}

impl Consumer {
    pub async fn new(
        store: TaskStore,
        config: ConsumerConfig,
        metrics: MetricsCollector,
    ) -> Result<Self, TaskQueueError>;

    pub async fn run<F, Fut>(&self, handler: F) -> Result<(), TaskQueueError>
    where
        F: Fn(Task) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), anyhow::Error>> + Send;

    pub async fn shutdown(&self);
}
```

`poll_interval_secs` defaults to 5 seconds. This balances redelivery latency (worst-case 5s delay to discover a timed-out task) against database load (one sweep + dequeue per interval per consumer). For lower latency, reduce to 1-2s at the cost of more queries. For lower DB load, increase to 10-30s.

`notify_pg_url` provides the dedicated (non-pooled) PostgreSQL connection URL for LISTEN/NOTIFY. If `None`, the consumer runs in poll-only mode — fully functional but with higher dequeue latency (average half the poll interval). This allows consumers to opt out of the extra connection cost.

The Consumer creates the NotificationListener internally from `notify_pg_url`. The LISTEN channel name (`new_task_{queue_name}`) is derived from `config.queue_name`.

**Edge cases**:

- **Handler panic**: The spawned tokio task catches panics via `std::panic::AssertUnwindSafe` + `FutureExt::catch_unwind`. A panic is treated as a nack with the panic message as the error.
- **Graceful shutdown**: `shutdown()` sets a cancellation flag. The consumer stops dequeuing new tasks. In-flight tasks are given `shutdown_grace_period_secs` (default: 30s) to complete. Tasks that complete during the grace period are acked/nacked normally (if the DB is reachable; if not, the visibility timeout handles recovery). After the grace period, remaining tokio tasks are aborted (via `JoinHandle::abort`). No nack is sent for aborted tasks — their visibility timeouts will expire and they will be reclaimed by other consumers. The `shutdown()` future resolves once all tasks have either completed or been aborted.
- **Database unavailability**: If a TaskStore operation (dequeue, ack, nack, sweep) fails due to a connection error, the consumer logs the error and waits for the next poll interval before retrying. It does not crash. During sustained DB unavailability: dequeue returns empty (no new work), ack/nack failures for in-flight tasks are retried on the next poll tick, and tasks whose acks never land will be reclaimed by other consumers once the DB recovers and visibility timeouts expire. The consumer's loop continues running so that it resumes immediately when the DB becomes available.
- **Empty dequeue**: When dequeue returns an empty vec, the consumer waits for either a NOTIFY or the next poll timer, whichever comes first. No busy-looping.
- **All workers competing for few tasks**: With many consumers and few pending tasks, most dequeue calls return empty (SKIP LOCKED causes concurrent consumers to skip already-claimed rows). This is expected and handled by the NOTIFY + poll backoff pattern — consumers idle efficiently.

### NotificationListener

**Responsibility**: maintain a dedicated PostgreSQL connection for LISTEN/NOTIFY and bridge notifications into the async runtime.

**Behavior**: Connects directly to PostgreSQL (not through a connection pooler) using the raw connection URL. Executes `LISTEN new_task_{queue_name}` on the channel. When a notification arrives, sends a signal to the consumer's wake-up channel (tokio `mpsc` or `broadcast`). The payload of the NOTIFY is not used — it serves only as a wake-up signal. The consumer decides what to dequeue based on its own query.

Maintains the connection with automatic reconnection: if the connection drops, reconnects with exponential backoff (1s, 2s, 4s, capped at 30s). During disconnection, the consumer falls back to poll-only mode — it continues to function, just with higher latency.

**Interfaces**: NotificationListener is an internal component created and owned by Consumer. It is not part of the public API — consumers of the library interact only with Consumer, which manages the listener's lifecycle.

```rust
// Internal to the library; not exported
struct NotificationListener {
    async fn new(pg_url: &str, queue_name: &str) -> Result<Self, TaskQueueError>;
    fn subscribe(&self) -> tokio::sync::mpsc::Receiver<()>;
}
```

**Edge cases**:

- **PgBouncer in transaction mode**: LISTEN state is dropped when PgBouncer returns the connection to its pool. The NotificationListener must use a direct connection that bypasses the pooler. The consumer's constructor should accept two connection strings: one for the pool (transactional operations) and one for LISTEN/NOTIFY.
- **Notification flood**: If a producer submits 10,000 tasks in rapid succession, 10,000 NOTIFYs fire. The listener collapses these into a single wake-up signal — the consumer dequeues in batches, not one-per-notification. The mpsc channel is bounded (capacity 1); extra notifications are dropped since one wake-up is sufficient to trigger a dequeue cycle.
- **Connection drop during quiet period**: Without incoming notifications, a TCP connection may silently die (half-open). The listener sends a periodic keepalive query (`SELECT 1`) every 30 seconds to detect broken connections promptly.

### MetricsCollector

**Responsibility**: track and expose queue health metrics via Prometheus-compatible counters and gauges.

**Behavior**: Registers metrics in a `prometheus::Registry` at startup. The TaskStore and Consumer increment counters as operations occur:

| Metric | Type | Labels | Incremented by |
|--------|------|--------|----------------|
| `taskqueue_tasks_enqueued_total` | Counter | `queue_name` | TaskStore::enqueue |
| `taskqueue_tasks_dequeued_total` | Counter | `queue_name` | TaskStore::dequeue |
| `taskqueue_tasks_completed_total` | Counter | `queue_name` | TaskStore::ack |
| `taskqueue_tasks_failed_total` | Counter | `queue_name` | TaskStore::nack |
| `taskqueue_tasks_retried_total` | Counter | `queue_name` | TaskStore::reclaim_timed_out |
| `taskqueue_tasks_dead_lettered_total` | Counter | `queue_name` | TaskStore::sweep_to_dlq |
| `taskqueue_queue_depth` | Gauge | `queue_name` | Periodic query (every poll cycle) |
| `taskqueue_processing_duration_seconds` | Histogram | `queue_name` | Consumer (measured around handler call) |

Queue depth is refreshed every poll cycle (5s) via `TaskStore::queue_depth`. This is an exact count using the partial index — acceptable overhead at one query per 5 seconds per consumer.

**Interfaces**: The MetricsCollector is not a standalone process — it is a `prometheus::Registry` passed to TaskStore and Consumer at construction time. The consumer of this library is responsible for exposing the registry via an HTTP endpoint (e.g., using `axum` or `hyper`).

```rust
/// Clone is cheap — wraps Arc internally. Pass the same instance to TaskStore and Consumer.
#[derive(Clone)]
pub struct MetricsCollector {
    // Internal: Arc<MetricsCollectorInner> holding the registry and counter/histogram handles
}

impl MetricsCollector {
    pub fn new() -> Self;
    pub fn registry(&self) -> &prometheus::Registry;
}
```

**Edge cases**:

- **High-cardinality labels**: Only `queue_name` is used as a label. No per-task-id or per-worker-id labels, which would cause metric explosion.
- **Metric drift**: Counters are incremented in application code, not derived from database state. If a consumer crashes after completing a task but before incrementing the counter, the metric will undercount. This is acceptable — Prometheus metrics are best-effort. The queue depth gauge (derived from a database query) is authoritative.

### Interactions

**Critical path flow**: Producer submits → task persisted → consumer notified → consumer claims → consumer processes → consumer acknowledges.

**Concrete example: high-priority task with one crash and successful retry**

Initial state:
- Queue `build` has 3 consumers (A, B, C) each with concurrency=10
- Queue is empty

**Step 1 — Producer submits**

Producer calls `submit(TaskSubmission { queue_name: "build", payload: {"image": "app:v2"}, priority: 1, max_retries: 2, visibility_timeout_secs: 30, retry_backoff_base_secs: 2, delay_secs: 0 })`.

TaskStore executes:
```sql
INSERT INTO tasks (queue_name, status, priority, payload, scheduled_at, max_retries,
    visibility_timeout_secs, retry_backoff_base_secs)
VALUES ('build', 'pending', 1, '{"image":"app:v2"}', now(), 2, 30, 2)
RETURNING id;
-- Returns: id = 'aaa-bbb-ccc'
```
Then: `NOTIFY new_task_build`.

State after: `tasks` has one row: `{id: aaa-bbb-ccc, status: pending, priority: 1, scheduled_at: 14:00:00, retry_count: 0}`.

**Step 2 — Consumer A wakes and claims**

Consumer A's NotificationListener receives the NOTIFY. Consumer A runs the poll cycle:

1. `reclaim_timed_out('build', 100)` — returns empty (no timed-out tasks).
2. `sweep_to_dlq('build', 100)` — returns empty.
3. `dequeue('build', 'worker-A', 10)`:
   ```sql
   WITH candidate AS (
       SELECT id FROM tasks
       WHERE queue_name = 'build' AND status = 'pending' AND scheduled_at <= now()
       ORDER BY priority, scheduled_at
       FOR UPDATE SKIP LOCKED LIMIT 10
   )
   UPDATE tasks t SET status = 'processing',
       visible_after = now() + interval '30 seconds',
       locked_by = 'worker-A', updated_at = now()
   FROM candidate WHERE t.id = candidate.id
   RETURNING t.*;
   ```
   Returns task `aaa-bbb-ccc`.

State after: `{id: aaa-bbb-ccc, status: processing, locked_by: worker-A, visible_after: 14:00:30, retry_count: 0}`.

Consumers B and C also wake (they received the same NOTIFY), run the same dequeue, but find no pending tasks (the row is locked by A's completed UPDATE). They return to waiting.

**Step 3 — Consumer A crashes**

Consumer A begins processing at 14:00:00. At 14:00:15, the process crashes. No ack or nack is sent. The task remains in `processing` status with `visible_after = 14:00:30`.

**Step 4 — Visibility timeout expires, Consumer B reclaims**

At 14:00:32 (Consumer B's next poll tick), Consumer B runs its poll cycle:

1. `reclaim_timed_out('build', 100)`:
   ```sql
   WITH reclaimable AS (
       SELECT id FROM tasks
       WHERE queue_name = 'build' AND status = 'processing'
         AND visible_after < now() AND retry_count < max_retries
       FOR UPDATE SKIP LOCKED LIMIT 100
   )
   UPDATE tasks t SET status = 'pending',
       scheduled_at = now() + interval '2 seconds',  -- backoff: 2 * 2^0 = 2s
       retry_count = 1, locked_by = NULL, updated_at = now()
   FROM reclaimable WHERE t.id = reclaimable.id
   RETURNING t.id;
   ```
   Returns `aaa-bbb-ccc`. Retry count metric incremented.

State after: `{id: aaa-bbb-ccc, status: pending, scheduled_at: 14:00:34, retry_count: 1, locked_by: NULL}`.

2. `sweep_to_dlq('build', 100)` — returns empty (retry_count(1) < max_retries(2)).
3. `dequeue('build', 'worker-B', 10)` — the task has `scheduled_at = 14:00:34` which is in the future. Returns empty.

At 14:00:37 (next poll tick), Consumer B (or C) dequeues:
- Task `aaa-bbb-ccc` now has `scheduled_at = 14:00:34 <= now()`. Claimed by Consumer B.

State after: `{id: aaa-bbb-ccc, status: processing, locked_by: worker-B, visible_after: 14:01:07, retry_count: 1}`.

**Step 5 — Consumer B completes**

Consumer B processes successfully and calls `ack('aaa-bbb-ccc', 'worker-B')`:
```sql
UPDATE tasks SET status = 'completed', completed_at = now(),
    locked_by = NULL, updated_at = now()
WHERE id = 'aaa-bbb-ccc' AND locked_by = 'worker-B' AND status = 'processing';
```

State after: `{id: aaa-bbb-ccc, status: completed, completed_at: 14:00:45}`.

Completed metric and processing duration histogram updated.

**Step 6 — Archival**

60 seconds later, a consumer's archival cycle runs:
```sql
DELETE FROM tasks WHERE id IN (
    SELECT id FROM tasks WHERE status = 'completed'
      AND completed_at < now() - interval '3600 seconds' LIMIT 1000
);
```
Task `aaa-bbb-ccc` is not yet eligible (completed_at is too recent). After the retention period (default 1 hour), it is deleted.

**Additional example: retry exhaustion leading to DLQ**

Starting from Step 4 above, assume the task has `retry_count = 2` and `max_retries = 2` (retries exhausted).

Consumer B's poll cycle:

1. `reclaim_timed_out('build', 100)` — task has `retry_count(2) >= max_retries(2)`, so this query's WHERE clause (`retry_count < max_retries`) does not match. Returns empty.
2. `sweep_to_dlq('build', 100)`:
   ```sql
   WITH expired AS (
       SELECT id FROM tasks
       WHERE queue_name = 'build' AND status = 'processing'
         AND visible_after < now() AND retry_count >= max_retries
       FOR UPDATE SKIP LOCKED LIMIT 100
   ),
   removed AS (
       DELETE FROM tasks t USING expired WHERE t.id = expired.id RETURNING t.*
   )
   INSERT INTO dead_letter_tasks (id, queue_name, payload, priority, max_retries,
       retry_count, last_error, original_created_at)
   SELECT id, queue_name, payload, priority, max_retries, retry_count, last_error, created_at
   FROM removed;
   ```
   Task `aaa-bbb-ccc` is moved to `dead_letter_tasks`. Dead letter count metric incremented.

## Known Limitations

- **At-least-once, not exactly-once**: Under crash and timeout scenarios, a task may be processed more than once. Specifically: if Consumer A completes a task but crashes before calling ack, the visibility timeout expires and the task is redelivered to Consumer B. Both A (before crash) and B process the same task. Consumers must be idempotent. Mitigation (exactly-once) was explored but rejected: it requires application-level deduplication (idempotency keys) which is outside the scope of the queue library.

- **Visibility timeout is a fixed guess**: The timeout must be set conservatively — long enough for the slowest expected processing, short enough for timely redelivery on crash. If a task takes longer than the timeout, it will be redelivered while still being processed (duplicate). The extend API mitigates this but requires the worker to proactively call it. There is no automatic detection of "still processing but slow." This is an inherent trade-off of the visibility timeout model; the heartbeat/lease model was rejected for simplicity (D1).

- **Queue depth metric cost**: Exact queue depth (`SELECT count(*)`) requires scanning the partial index. At very high queue depths (millions of pending tasks), this query may take hundreds of milliseconds. The alternative — `pg_class.reltuples` — gives a per-table approximate count that is not filterable by queue_name or status. For systems with a single queue, `reltuples` is a viable fast path. For multi-queue systems, the exact count is necessary, accepting the cost.

- **Single-table bloat ceiling**: At sustained 10K tasks/sec, the tasks table processes ~860M status UPDATEs per day. Even with aggressive autovacuum, index bloat accumulates. Periodic `REINDEX CONCURRENTLY` (which does not block reads or writes) is needed to reclaim index space. This is an operational procedure, not an architectural solution. Partitioning was rejected (D3) due to its interaction with delayed tasks.

- **LISTEN/NOTIFY connection overhead**: Each consumer requires one dedicated PostgreSQL connection for LISTEN/NOTIFY, separate from the connection pool. With 100 consumers, this is 100 additional connections to PostgreSQL. This is an inherent cost of the notification model; the alternative (polling-only) was rejected for its latency penalty (D2). Consumers that cannot afford the extra connection can disable LISTEN/NOTIFY and rely solely on polling by setting `notify_pg_url = None`.

- **Timeouts consume retry slots**: `retry_count` is incremented by both timeout reclaims and explicit nacks. A task that times out (slow processing) and then fails on the next attempt consumes two retry slots for what might be one "real" failure. This is intentional: a timeout is a delivery failure (the consumer did not complete in time), and it should count against the retry budget. However, with aggressive visibility timeouts and low `max_retries`, tasks may reach the DLQ primarily due to timeouts rather than handler errors. Mitigating this requires the producer to set `max_retries` and `visibility_timeout_secs` in concert.

- **Poison pill tasks**: A task whose payload causes immediate handler failure (e.g., deserialization error, invalid data) will cycle through claim → fail → nack → pending → claim → fail until retries are exhausted. Each cycle occupies a consumer slot briefly (handler fails fast) but the backoff delay accumulates. With `max_retries = 3` and `retry_backoff_base_secs = 1`, a poison pill reaches the DLQ in under 15 seconds. The design does not include rapid-failure detection (skipping backoff for tasks that fail within milliseconds). This was considered but rejected: distinguishing "fast fail = poison pill" from "fast fail = transient error" requires heuristics that add complexity without clear benefit. The retry budget is the correct mechanism — poison pills exhaust it quickly and land in the DLQ.

- **Exponential backoff is a design default, not a requirement**: The input specifies "retry policy" without mandating a backoff strategy. Exponential backoff (`base * 2^retry_count`, capped at 3600s) was chosen as a reasonable default that spreads retries over time. The formula and cap are implementer-configurable via `retry_backoff_base_secs`. Simpler alternatives (fixed delay, immediate retry) are valid for workloads where retry storms are not a concern.

- **queue_name is a scope addition**: The input describes "a distributed task queue" (singular). The `queue_name` column and its propagation through indexes, NOTIFY channels, and metrics labels adds surface area beyond what was strictly required. It was included because it enables workload separation at negligible cost and was approved during design review. For single-queue deployments, use the default (`'default'`) and ignore the parameter.
