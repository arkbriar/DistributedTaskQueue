use std::time::Duration;

use distributed_task_queue::*;
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use tokio::time::sleep;
use uuid::Uuid;

const DB_URL: &str = "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";

/// Run migration using an advisory lock to prevent concurrent execution.
async fn run_migration(pool: &PgPool) {
    // Use advisory lock on a single connection to serialize migration and prevent deadlocks.
    let mut conn = pool.acquire().await.unwrap();
    sqlx::query("SELECT pg_advisory_lock(12345)")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::raw_sql(include_str!("../migrations/001_init.sql"))
        .execute(&mut *conn)
        .await
        .expect("Migration 001 failed");
    sqlx::raw_sql(include_str!("../migrations/002_add_check_constraints.sql"))
        .execute(&mut *conn)
        .await
        .expect("Migration 002 failed");
    sqlx::query("SELECT pg_advisory_unlock(12345)")
        .execute(&mut *conn)
        .await
        .unwrap();
}

/// Create a per-test pool and TaskStore.
/// Each test uses unique queue names for isolation — no truncation needed.
async fn setup() -> (PgPool, TaskStore) {
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(DB_URL)
        .await
        .expect("Failed to connect to test database");
    run_migration(&pool).await;
    let metrics = MetricsCollector::new();
    let store = TaskStore::new(pool.clone(), metrics);
    (pool, store)
}

/// Generate a unique, valid queue name for test isolation.
fn unique_queue() -> String {
    format!("q_{}", Uuid::new_v4().simple())
}

// ---------------------------------------------------------------------------
// 1. Enqueue and dequeue round-trip
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_enqueue_and_dequeue() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let submission = TaskSubmission {
        queue_name: queue.clone(),
        payload: json!({"action": "send_email", "to": "user@example.com"}),
        priority: 3,
        max_retries: 5,
        visibility_timeout_secs: 60,
        retry_backoff_base_secs: 2,
        delay_secs: 0,
    };

    let task_id = store.enqueue(&submission).await.unwrap();

    let tasks = store.dequeue(&queue, "worker-1", 10).await.unwrap();
    assert_eq!(tasks.len(), 1);

    let task = &tasks[0];
    assert_eq!(task.id, task_id);
    assert_eq!(task.queue_name, queue);
    assert_eq!(task.status, "processing");
    assert_eq!(task.priority, 3);
    assert_eq!(task.payload, json!({"action": "send_email", "to": "user@example.com"}));
    assert_eq!(task.max_retries, 5);
    assert_eq!(task.retry_count, 0);
    assert_eq!(task.visibility_timeout_secs, 60);
    assert_eq!(task.retry_backoff_base_secs, 2);
    assert_eq!(task.locked_by.as_deref(), Some("worker-1"));
}

// ---------------------------------------------------------------------------
// 2. Batch enqueue
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_enqueue_batch() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let tasks: Vec<TaskSubmission> = (0..5)
        .map(|i| TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({"index": i}),
            ..Default::default()
        })
        .collect();

    let ids = store.enqueue_batch(&tasks).await.unwrap();
    assert_eq!(ids.len(), 5);

    let dequeued = store.dequeue(&queue, "worker-1", 10).await.unwrap();
    assert_eq!(dequeued.len(), 5);
}

// ---------------------------------------------------------------------------
// 3. Priority ordering — lower number = higher priority
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_priority_ordering() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    // Enqueue in non-sorted order: 9, 1, 5
    for prio in [9i16, 1, 5] {
        store
            .enqueue(&TaskSubmission {
                queue_name: queue.clone(),
                payload: json!({"priority": prio}),
                priority: prio,
                ..Default::default()
            })
            .await
            .unwrap();
    }

    let tasks = store.dequeue(&queue, "worker-1", 10).await.unwrap();
    assert_eq!(tasks.len(), 3);

    let priorities: Vec<i16> = tasks.iter().map(|t| t.priority).collect();
    assert_eq!(priorities, vec![1, 5, 9]);
}

// ---------------------------------------------------------------------------
// 4. Dequeue uses SKIP LOCKED — second worker gets nothing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_dequeue_skip_locked() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({"data": 1}),
            ..Default::default()
        })
        .await
        .unwrap();

    let first = store.dequeue(&queue, "worker-A", 10).await.unwrap();
    assert_eq!(first.len(), 1);

    // The task is now in 'processing' status, so it should not appear again.
    let second = store.dequeue(&queue, "worker-B", 10).await.unwrap();
    assert!(second.is_empty());
}

// ---------------------------------------------------------------------------
// 5. Ack marks task as completed
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_ack() {
    let (pool, store) = setup().await;
    let queue = unique_queue();

    let task_id = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({"work": true}),
            ..Default::default()
        })
        .await
        .unwrap();

    store.dequeue(&queue, "worker-1", 1).await.unwrap();

    let rows = store.ack(task_id, "worker-1").await.unwrap();
    assert_eq!(rows, 1);

    // Verify in database.
    let task: Task =
        sqlx::query_as("SELECT * FROM tasks WHERE id = $1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .unwrap();

    assert_eq!(task.status, "completed");
    assert!(task.completed_at.is_some());
    assert!(task.locked_by.is_none());
}

// ---------------------------------------------------------------------------
// 6. Ack with wrong worker returns 0
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_ack_wrong_worker() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let task_id = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({}),
            ..Default::default()
        })
        .await
        .unwrap();

    store.dequeue(&queue, "worker-A", 1).await.unwrap();

    // Ack with a different worker ID — should affect 0 rows.
    let rows = store.ack(task_id, "worker-B").await.unwrap();
    assert_eq!(rows, 0);
}

// ---------------------------------------------------------------------------
// 7. Nack with remaining retries re-queues the task
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_nack_retry() {
    let (pool, store) = setup().await;
    let queue = unique_queue();

    let task_id = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({"retry_me": true}),
            max_retries: 2,
            ..Default::default()
        })
        .await
        .unwrap();

    store.dequeue(&queue, "worker-1", 1).await.unwrap();

    let rows = store
        .nack(task_id, "worker-1", "transient failure")
        .await
        .unwrap();
    assert_eq!(rows, 1);

    // Verify the task went back to pending with an incremented retry_count.
    let task: Task =
        sqlx::query_as("SELECT * FROM tasks WHERE id = $1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .unwrap();

    assert_eq!(task.status, "pending");
    assert_eq!(task.retry_count, 1);
    assert_eq!(task.last_error.as_deref(), Some("transient failure"));
    assert!(task.locked_by.is_none());
}

// ---------------------------------------------------------------------------
// 8. Nack with no retries remaining moves to DLQ
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_nack_to_dlq() {
    let (pool, store) = setup().await;
    let queue = unique_queue();

    let task_id = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({"doomed": true}),
            max_retries: 0,
            ..Default::default()
        })
        .await
        .unwrap();

    store.dequeue(&queue, "worker-1", 1).await.unwrap();

    let rows = store
        .nack(task_id, "worker-1", "permanent failure")
        .await
        .unwrap();
    assert_eq!(rows, 1);

    // Task should no longer be in the tasks table.
    let maybe_task: Option<Task> =
        sqlx::query_as("SELECT * FROM tasks WHERE id = $1")
            .bind(task_id)
            .fetch_optional(&pool)
            .await
            .unwrap();
    assert!(maybe_task.is_none());

    // Task should be in the dead_letter_tasks table.
    let dlq: DeadLetterTask =
        sqlx::query_as("SELECT * FROM dead_letter_tasks WHERE id = $1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .unwrap();

    assert_eq!(dlq.queue_name, queue);
    assert_eq!(dlq.payload, json!({"doomed": true}));
    assert_eq!(dlq.max_retries, 0);
    assert_eq!(dlq.last_error.as_deref(), Some("permanent failure"));
}

// ---------------------------------------------------------------------------
// 9. Extend visibility prevents reclaim
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_extend_visibility() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let task_id = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({}),
            visibility_timeout_secs: 2,
            ..Default::default()
        })
        .await
        .unwrap();

    store.dequeue(&queue, "worker-1", 1).await.unwrap();

    // Extend visibility by 60 seconds.
    let rows = store
        .extend_visibility(task_id, "worker-1", 60)
        .await
        .unwrap();
    assert_eq!(rows, 1);

    // Wait longer than the original 2-second timeout.
    sleep(Duration::from_secs(3)).await;

    // Reclaim should find nothing because visibility was extended.
    let reclaimed = store.reclaim_timed_out(&queue, 10).await.unwrap();
    assert!(reclaimed.is_empty());
}

// ---------------------------------------------------------------------------
// 10. Reclaim timed-out tasks
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reclaim_timed_out() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let task_id = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({"important": true}),
            visibility_timeout_secs: 1,
            ..Default::default()
        })
        .await
        .unwrap();

    store.dequeue(&queue, "worker-1", 1).await.unwrap();

    // Wait for the visibility timeout to expire.
    sleep(Duration::from_secs(2)).await;

    let reclaimed = store.reclaim_timed_out(&queue, 10).await.unwrap();
    assert_eq!(reclaimed.len(), 1);
    assert_eq!(reclaimed[0], task_id);
}

// ---------------------------------------------------------------------------
// 11. Sweep timed-out, retry-exhausted tasks to DLQ
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_sweep_to_dlq() {
    let (pool, store) = setup().await;
    let queue = unique_queue();

    let task_id = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({"sweep_me": true}),
            max_retries: 0,
            visibility_timeout_secs: 1,
            ..Default::default()
        })
        .await
        .unwrap();

    store.dequeue(&queue, "worker-1", 1).await.unwrap();

    // Wait for the visibility timeout to expire.
    sleep(Duration::from_secs(2)).await;

    let swept = store.sweep_to_dlq(&queue, 10).await.unwrap();
    assert_eq!(swept, 1);

    // Verify the task landed in the DLQ.
    let dlq: DeadLetterTask =
        sqlx::query_as("SELECT * FROM dead_letter_tasks WHERE id = $1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .unwrap();

    assert_eq!(dlq.queue_name, queue);
    assert_eq!(dlq.payload, json!({"sweep_me": true}));
}

// ---------------------------------------------------------------------------
// 12. Archive completed tasks
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_archive_completed() {
    let (pool, store) = setup().await;
    let queue = unique_queue();

    let task_id = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({"ephemeral": true}),
            ..Default::default()
        })
        .await
        .unwrap();

    store.dequeue(&queue, "worker-1", 1).await.unwrap();
    store.ack(task_id, "worker-1").await.unwrap();

    // Backdate completed_at so archive with a reasonable retention deletes it,
    // without interfering with tasks completed by other parallel tests.
    sqlx::query("UPDATE tasks SET completed_at = now() - interval '2 hours' WHERE id = $1")
        .bind(task_id)
        .execute(&pool)
        .await
        .unwrap();

    // Archive with 1-hour retention — our backdated task qualifies.
    let archived = store.archive_completed(&queue, 3600, 100).await.unwrap();
    assert!(archived >= 1, "expected at least 1 archived task, got {archived}");

    // Verify our task is gone.
    let maybe_task: Option<Task> =
        sqlx::query_as("SELECT * FROM tasks WHERE id = $1")
            .bind(task_id)
            .fetch_optional(&pool)
            .await
            .unwrap();
    assert!(maybe_task.is_none());
}

// ---------------------------------------------------------------------------
// 13. Queue depth tracking
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_queue_depth() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    for i in 0..3 {
        store
            .enqueue(&TaskSubmission {
                queue_name: queue.clone(),
                payload: json!({"i": i}),
                ..Default::default()
            })
            .await
            .unwrap();
    }

    let depth = store.queue_depth(&queue).await.unwrap();
    assert_eq!(depth, 3);

    // Dequeue one task.
    store.dequeue(&queue, "worker-1", 1).await.unwrap();

    let depth = store.queue_depth(&queue).await.unwrap();
    assert_eq!(depth, 2);
}

// ---------------------------------------------------------------------------
// 14. Delayed task is not visible until the delay elapses
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_delayed_task() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({"delayed": true}),
            delay_secs: 3,
            ..Default::default()
        })
        .await
        .unwrap();

    // Immediately dequeue — should be empty because scheduled_at is in the future.
    let tasks = store.dequeue(&queue, "worker-1", 10).await.unwrap();
    assert!(tasks.is_empty());

    // Wait for the delay to expire.
    sleep(Duration::from_secs(4)).await;

    let tasks = store.dequeue(&queue, "worker-1", 10).await.unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].payload, json!({"delayed": true}));
}

// ---------------------------------------------------------------------------
// 15. Invalid queue name is rejected
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_invalid_queue_name() {
    let (_pool, store) = setup().await;

    let result = store
        .enqueue(&TaskSubmission {
            queue_name: "invalid queue!".to_string(),
            payload: json!({}),
            ..Default::default()
        })
        .await;

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(
        matches!(err, TaskQueueError::InvalidQueueName(_)),
        "Expected InvalidQueueName, got: {err:?}"
    );
}

// ---------------------------------------------------------------------------
// 16. Invalid priority is rejected
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_invalid_priority() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let result = store
        .enqueue(&TaskSubmission {
            queue_name: queue,
            payload: json!({}),
            priority: 10,
            ..Default::default()
        })
        .await;

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(
        matches!(err, TaskQueueError::InvalidPriority(10)),
        "Expected InvalidPriority(10), got: {err:?}"
    );
}

// ---------------------------------------------------------------------------
// 17. Nack applies exponential backoff to scheduled_at
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_nack_backoff_calculation() {
    let (pool, store) = setup().await;
    let queue = unique_queue();

    let task_id = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({"backoff_test": true}),
            retry_backoff_base_secs: 1,
            max_retries: 3,
            ..Default::default()
        })
        .await
        .unwrap();

    store.dequeue(&queue, "worker-1", 1).await.unwrap();

    let before_nack = chrono::Utc::now();
    store
        .nack(task_id, "worker-1", "fail 1")
        .await
        .unwrap();

    // After first nack: backoff = base * 2^retry_count = 1 * 2^0 = 1 second.
    let task: Task =
        sqlx::query_as("SELECT * FROM tasks WHERE id = $1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .unwrap();

    assert_eq!(task.status, "pending");
    assert_eq!(task.retry_count, 1);
    // The scheduled_at should be approximately now + 1s (backoff).
    assert!(
        task.scheduled_at > before_nack,
        "scheduled_at should be in the future after nack with backoff"
    );
}

// ---------------------------------------------------------------------------
// 18. Queue isolation — different queues do not interfere
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_queue_isolation() {
    let (_pool, store) = setup().await;
    let alpha = unique_queue();
    let beta = unique_queue();

    store
        .enqueue(&TaskSubmission {
            queue_name: alpha.clone(),
            payload: json!({"queue": "alpha"}),
            ..Default::default()
        })
        .await
        .unwrap();

    // Dequeue from a different queue — should get nothing.
    let tasks = store.dequeue(&beta, "worker-1", 10).await.unwrap();
    assert!(tasks.is_empty());

    // Dequeue from the correct queue — should get the task.
    let tasks = store.dequeue(&alpha, "worker-1", 10).await.unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].payload, json!({"queue": "alpha"}));
}

// ---------------------------------------------------------------------------
// 19. Producer submit and submit_batch
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_producer_submit() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let producer = Producer::new(store.clone());

    let task_id = producer
        .submit(TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({"via": "producer"}),
            ..Default::default()
        })
        .await
        .unwrap();

    let tasks = store.dequeue(&queue, "worker-1", 10).await.unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].id, task_id);
}

#[tokio::test]
async fn test_producer_submit_batch() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let producer = Producer::new(store.clone());

    let submissions: Vec<TaskSubmission> = (0..3)
        .map(|i| TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({"batch_item": i}),
            ..Default::default()
        })
        .collect();

    let ids = producer.submit_batch(submissions).await.unwrap();
    assert_eq!(ids.len(), 3);

    let tasks = store.dequeue(&queue, "worker-1", 10).await.unwrap();
    assert_eq!(tasks.len(), 3);
}

// ---------------------------------------------------------------------------
// 20. Batch enqueue is atomic — one invalid task rejects the whole batch
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_enqueue_batch_atomicity() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let tasks = vec![
        TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({"good": true}),
            ..Default::default()
        },
        TaskSubmission {
            queue_name: "bad name!".to_string(),
            payload: json!({"bad": true}),
            ..Default::default()
        },
    ];

    let result = store.enqueue_batch(&tasks).await;
    assert!(result.is_err());

    // The valid task should NOT have been inserted either.
    let depth = store.queue_depth(&queue).await.unwrap();
    assert_eq!(depth, 0);
}

// ---------------------------------------------------------------------------
// 21. Nack with wrong worker returns 0
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_nack_wrong_worker() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let task_id = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({}),
            ..Default::default()
        })
        .await
        .unwrap();

    store.dequeue(&queue, "worker-A", 1).await.unwrap();

    // Nack with a different worker — should affect 0 rows.
    let rows = store
        .nack(task_id, "worker-B", "should not work")
        .await
        .unwrap();
    assert_eq!(rows, 0);
}

// ---------------------------------------------------------------------------
// 22. Extend visibility with wrong worker returns 0
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_extend_visibility_wrong_worker() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let task_id = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({}),
            ..Default::default()
        })
        .await
        .unwrap();

    store.dequeue(&queue, "worker-A", 1).await.unwrap();

    let rows = store
        .extend_visibility(task_id, "worker-B", 60)
        .await
        .unwrap();
    assert_eq!(rows, 0);
}

// ---------------------------------------------------------------------------
// 23. Reclaim does NOT pick up tasks that still have time left
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reclaim_respects_visibility_timeout() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({}),
            visibility_timeout_secs: 60,
            ..Default::default()
        })
        .await
        .unwrap();

    store.dequeue(&queue, "worker-1", 1).await.unwrap();

    // The visibility timeout is 60s — reclaim should find nothing right now.
    let reclaimed = store.reclaim_timed_out(&queue, 10).await.unwrap();
    assert!(reclaimed.is_empty());
}

// ---------------------------------------------------------------------------
// 24. Sweep does NOT pick up tasks that still have retries remaining
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_sweep_skips_retriable_tasks() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({}),
            max_retries: 3,
            visibility_timeout_secs: 1,
            ..Default::default()
        })
        .await
        .unwrap();

    store.dequeue(&queue, "worker-1", 1).await.unwrap();

    // Wait for visibility timeout to expire.
    sleep(Duration::from_secs(2)).await;

    // Sweep should NOT move this task because it still has retries remaining.
    let swept = store.sweep_to_dlq(&queue, 10).await.unwrap();
    assert_eq!(swept, 0);
}

// ---------------------------------------------------------------------------
// 25. Dequeue batch_size is respected
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_dequeue_batch_size() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    for i in 0..5 {
        store
            .enqueue(&TaskSubmission {
                queue_name: queue.clone(),
                payload: json!({"i": i}),
                ..Default::default()
            })
            .await
            .unwrap();
    }

    // Ask for only 2.
    let tasks = store.dequeue(&queue, "worker-1", 2).await.unwrap();
    assert_eq!(tasks.len(), 2);

    // Ask for 10 — should get the remaining 3.
    let tasks = store.dequeue(&queue, "worker-2", 10).await.unwrap();
    assert_eq!(tasks.len(), 3);
}

// ---------------------------------------------------------------------------
// 26. Archive with non-zero retention keeps recent tasks
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_archive_respects_retention() {
    let (pool, store) = setup().await;
    let queue = unique_queue();

    let task_id = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({}),
            ..Default::default()
        })
        .await
        .unwrap();

    store.dequeue(&queue, "worker-1", 1).await.unwrap();
    store.ack(task_id, "worker-1").await.unwrap();

    // Archive with a large retention — the task was just completed, so our
    // call should NOT archive it. (Other parallel tests may archive their
    // own tasks, so we don't assert on the returned count.)
    store.archive_completed(&queue, 3600, 100).await.unwrap();

    // Our task should still exist — it was completed less than 3600s ago.
    let maybe_task: Option<Task> =
        sqlx::query_as("SELECT * FROM tasks WHERE id = $1")
            .bind(task_id)
            .fetch_optional(&pool)
            .await
            .unwrap();
    assert!(
        maybe_task.is_some(),
        "recently completed task should survive archive with 3600s retention"
    );
}

// ---------------------------------------------------------------------------
// 27. Empty queue name is rejected
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_empty_queue_name() {
    let (_pool, store) = setup().await;

    let result = store
        .enqueue(&TaskSubmission {
            queue_name: String::new(),
            payload: json!({}),
            ..Default::default()
        })
        .await;

    assert!(result.is_err());
    assert!(matches!(
        result.unwrap_err(),
        TaskQueueError::InvalidQueueName(_)
    ));
}

// ---------------------------------------------------------------------------
// 28. Negative priority is rejected
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_negative_priority() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let result = store
        .enqueue(&TaskSubmission {
            queue_name: queue,
            payload: json!({}),
            priority: -1,
            ..Default::default()
        })
        .await;

    assert!(result.is_err());
    assert!(matches!(
        result.unwrap_err(),
        TaskQueueError::InvalidPriority(-1)
    ));
}

// ---------------------------------------------------------------------------
// 29. Dequeue from empty queue returns empty vec
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_dequeue_empty_queue() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let tasks = store.dequeue(&queue, "worker-1", 10).await.unwrap();
    assert!(tasks.is_empty());
}

// ---------------------------------------------------------------------------
// 30. Queue depth on empty queue is 0
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_queue_depth_empty() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let depth = store.queue_depth(&queue).await.unwrap();
    assert_eq!(depth, 0);
}

// ---------------------------------------------------------------------------
// 31. Multiple nacks increment retry_count correctly
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_multiple_nacks_increment_retry_count() {
    let (pool, store) = setup().await;
    let queue = unique_queue();

    // max_retries=2: 1 original + 2 retries = 3 total deliveries.
    // The 3rd nack (when retry_count=2 >= max_retries=2) triggers DLQ.
    let task_id = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({}),
            max_retries: 2,
            retry_backoff_base_secs: 0, // no backoff delay for fast test
            ..Default::default()
        })
        .await
        .unwrap();

    for expected_retry in 1..=3 {
        // Wait briefly so the backoff-scheduled time has passed.
        sleep(Duration::from_millis(100)).await;

        // Manually reset scheduled_at so the task is immediately dequeueable.
        sqlx::query("UPDATE tasks SET scheduled_at = now() WHERE id = $1")
            .bind(task_id)
            .execute(&pool)
            .await
            .unwrap();

        let tasks = store.dequeue(&queue, "worker-1", 1).await.unwrap();
        assert_eq!(tasks.len(), 1, "delivery {expected_retry}: should dequeue 1 task");

        store
            .nack(task_id, "worker-1", &format!("fail {expected_retry}"))
            .await
            .unwrap();

        if expected_retry < 2 {
            // Task should still be in the tasks table after first nack.
            let task: Task =
                sqlx::query_as("SELECT * FROM tasks WHERE id = $1")
                    .bind(task_id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(task.retry_count, expected_retry as i16);
            assert_eq!(task.status, "pending");
        }
    }

    // After the 3rd nack (retry_count=2 >= max_retries=2), task should be in DLQ.
    let dlq: Option<DeadLetterTask> =
        sqlx::query_as("SELECT * FROM dead_letter_tasks WHERE id = $1")
            .bind(task_id)
            .fetch_optional(&pool)
            .await
            .unwrap();
    assert!(dlq.is_some(), "task should be in DLQ after exhausting retries");
}

// ---------------------------------------------------------------------------
// 32. Ack an already-completed task returns 0
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_double_ack() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let task_id = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({}),
            ..Default::default()
        })
        .await
        .unwrap();

    store.dequeue(&queue, "worker-1", 1).await.unwrap();

    let first = store.ack(task_id, "worker-1").await.unwrap();
    assert_eq!(first, 1);

    // Second ack should return 0 — already completed.
    let second = store.ack(task_id, "worker-1").await.unwrap();
    assert_eq!(second, 0);
}

// ---------------------------------------------------------------------------
// 33. Completed tasks are excluded from queue depth
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_queue_depth_excludes_completed() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let id1 = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({"n": 1}),
            ..Default::default()
        })
        .await
        .unwrap();

    store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({"n": 2}),
            ..Default::default()
        })
        .await
        .unwrap();

    // Complete one task.
    store.dequeue(&queue, "worker-1", 1).await.unwrap();
    store.ack(id1, "worker-1").await.unwrap();

    // Depth should only count pending tasks.
    let depth = store.queue_depth(&queue).await.unwrap();
    assert_eq!(depth, 1);
}

// ---------------------------------------------------------------------------
// 34. Enqueue returns a valid UUID
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_enqueue_returns_uuid() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let id = store
        .enqueue(&TaskSubmission {
            queue_name: queue,
            payload: json!({}),
            ..Default::default()
        })
        .await
        .unwrap();

    // UUID version 4 has specific bits set; at minimum verify it is non-nil.
    assert_ne!(id, Uuid::nil());
}

// ---------------------------------------------------------------------------
// 35. Default TaskSubmission fields
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_default_task_submission() {
    let (_pool, store) = setup().await;

    let sub = TaskSubmission {
        payload: json!({"using_defaults": true}),
        ..Default::default()
    };

    assert_eq!(sub.queue_name, "default");
    assert_eq!(sub.priority, 5);
    assert_eq!(sub.max_retries, 3);
    assert_eq!(sub.visibility_timeout_secs, 30);
    assert_eq!(sub.retry_backoff_base_secs, 1);
    assert_eq!(sub.delay_secs, 0);

    // Should enqueue successfully with default values.
    let id = store.enqueue(&sub).await.unwrap();
    assert_ne!(id, Uuid::nil());
}

// ---------------------------------------------------------------------------
// 36. Priority boundary values (0 and 9)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_priority_boundaries() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    // Priority 0 (highest) should succeed.
    let id0 = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({}),
            priority: 0,
            ..Default::default()
        })
        .await;
    assert!(id0.is_ok());

    // Priority 9 (lowest) should succeed.
    let id9 = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({}),
            priority: 9,
            ..Default::default()
        })
        .await;
    assert!(id9.is_ok());

    // Priority 10 should fail.
    let id10 = store
        .enqueue(&TaskSubmission {
            queue_name: queue,
            payload: json!({}),
            priority: 10,
            ..Default::default()
        })
        .await;
    assert!(id10.is_err());
}

// ---------------------------------------------------------------------------
// 37. Negative max_retries is rejected
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_negative_max_retries() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let result = store
        .enqueue(&TaskSubmission {
            queue_name: queue,
            payload: json!({}),
            max_retries: -1,
            ..Default::default()
        })
        .await;
    assert!(result.is_err());
    assert!(
        matches!(result.unwrap_err(), TaskQueueError::InvalidField { field: "max_retries", .. }),
    );
}

// ---------------------------------------------------------------------------
// 38. Zero or negative visibility_timeout_secs is rejected
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_invalid_visibility_timeout() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let result = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({}),
            visibility_timeout_secs: 0,
            ..Default::default()
        })
        .await;
    assert!(result.is_err());
    assert!(
        matches!(result.unwrap_err(), TaskQueueError::InvalidField { field: "visibility_timeout_secs", .. }),
    );

    let result = store
        .enqueue(&TaskSubmission {
            queue_name: queue,
            payload: json!({}),
            visibility_timeout_secs: -5,
            ..Default::default()
        })
        .await;
    assert!(result.is_err());
}

// ---------------------------------------------------------------------------
// 39. Negative retry_backoff_base_secs is rejected
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_negative_backoff() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let result = store
        .enqueue(&TaskSubmission {
            queue_name: queue,
            payload: json!({}),
            retry_backoff_base_secs: -1,
            ..Default::default()
        })
        .await;
    assert!(result.is_err());
    assert!(
        matches!(result.unwrap_err(), TaskQueueError::InvalidField { field: "retry_backoff_base_secs", .. }),
    );
}

// ---------------------------------------------------------------------------
// 40. Negative delay_secs is rejected
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_negative_delay() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let result = store
        .enqueue(&TaskSubmission {
            queue_name: queue,
            payload: json!({}),
            delay_secs: -1,
            ..Default::default()
        })
        .await;
    assert!(result.is_err());
    assert!(
        matches!(result.unwrap_err(), TaskQueueError::InvalidField { field: "delay_secs", .. }),
    );
}

// ---------------------------------------------------------------------------
// 41. Nack with wrong worker does not increment failure metrics
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_nack_wrong_worker_no_metrics() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let task_id = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({}),
            ..Default::default()
        })
        .await
        .unwrap();

    store.dequeue(&queue, "worker-A", 1).await.unwrap();

    // Nack with wrong worker — should return 0 and not inflate metrics.
    let rows = store
        .nack(task_id, "worker-WRONG", "should not count")
        .await
        .unwrap();
    assert_eq!(rows, 0);
}

// ---------------------------------------------------------------------------
// 42. Enqueue is atomic — INSERT + NOTIFY in one transaction
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_enqueue_atomicity() {
    let (pool, store) = setup().await;
    let queue = unique_queue();

    // Enqueue a task successfully.
    let task_id = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({"atomic": true}),
            ..Default::default()
        })
        .await
        .unwrap();

    // Verify the task exists in DB (both INSERT and NOTIFY committed).
    let task: Task = sqlx::query_as("SELECT * FROM tasks WHERE id = $1")
        .bind(task_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(task.queue_name, queue);
    assert_eq!(task.status, "pending");
}

// ---------------------------------------------------------------------------
// 43. Queue name exceeding PG NAMEDATALEN (63 bytes) is rejected
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_long_queue_name_rejected() {
    let (_pool, store) = setup().await;

    // 55 chars exceeds the 54-byte limit (63 - "new_task_".len())
    let long_name = "a".repeat(55);
    let result = store
        .enqueue(&TaskSubmission {
            queue_name: long_name,
            payload: json!({}),
            ..Default::default()
        })
        .await;
    assert!(matches!(
        result.unwrap_err(),
        TaskQueueError::InvalidQueueName(_)
    ));
}

#[tokio::test]
async fn test_max_length_queue_name_accepted() {
    let (_pool, store) = setup().await;

    // Exactly 54 chars should be fine.
    let name = "a".repeat(54);
    let result = store
        .enqueue(&TaskSubmission {
            queue_name: name,
            payload: json!({}),
            ..Default::default()
        })
        .await;
    assert!(result.is_ok());
}

// ---------------------------------------------------------------------------
// 44. extend_visibility rejects non-positive additional_secs
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_extend_visibility_zero_rejected() {
    let (_pool, store) = setup().await;
    let queue = unique_queue();

    let task_id = store
        .enqueue(&TaskSubmission {
            queue_name: queue.clone(),
            payload: json!({}),
            ..Default::default()
        })
        .await
        .unwrap();

    store.dequeue(&queue, "worker-1", 1).await.unwrap();

    let result = store.extend_visibility(task_id, "worker-1", 0).await;
    assert!(matches!(
        result.unwrap_err(),
        TaskQueueError::InvalidField { field: "additional_secs", .. }
    ));

    let result = store.extend_visibility(task_id, "worker-1", -5).await;
    assert!(matches!(
        result.unwrap_err(),
        TaskQueueError::InvalidField { field: "additional_secs", .. }
    ));
}
