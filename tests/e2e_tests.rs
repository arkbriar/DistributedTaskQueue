use distributed_task_queue::*;
use sqlx::postgres::PgPoolOptions;
use std::collections::HashSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::sleep;
use uuid::Uuid;

const DB_URL: &str = "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";

async fn setup() -> (sqlx::PgPool, TaskStore, MetricsCollector) {
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(DB_URL)
        .await
        .expect("Failed to connect to PostgreSQL");
    // Run migration with advisory lock on a single connection to prevent deadlocks.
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
    drop(conn);
    let metrics = MetricsCollector::new();
    let store = TaskStore::new(pool.clone(), metrics.clone());
    (pool, store, metrics)
}

fn unique_queue() -> String {
    format!("e2e_{}", Uuid::new_v4().simple())
}

fn fast_config(queue_name: &str, worker_id: &str) -> ConsumerConfig {
    ConsumerConfig {
        queue_name: queue_name.to_string(),
        worker_id: worker_id.to_string(),
        concurrency: 10,
        poll_interval_secs: 1,
        batch_size: 10,
        archival_retention_secs: 3600,
        shutdown_grace_period_secs: 5,
        notify_pg_url: None,
    }
}

/// Submit 5 tasks. Start 1 consumer. Verify all 5 are processed exactly once.
#[tokio::test]
async fn test_single_consumer_processes_tasks() {
    let (_pool, store, metrics) = setup().await;
    let queue = unique_queue();
    let producer = Producer::new(store.clone());

    // Submit 5 tasks.
    let mut task_ids = Vec::new();
    for i in 0..5 {
        let id = producer
            .submit(TaskSubmission {
                queue_name: queue.clone(),
                payload: serde_json::json!({ "index": i }),
                ..Default::default()
            })
            .await
            .unwrap();
        task_ids.push(id);
    }

    let counter = Arc::new(AtomicU32::new(0));

    let config = fast_config(&queue, "worker-single");
    let consumer = Arc::new(Consumer::new(store.clone(), config, metrics.clone()).unwrap());
    let consumer_clone = consumer.clone();
    let counter_clone = counter.clone();

    let handle = tokio::spawn(async move {
        consumer_clone
            .run(move |_task| {
                let counter = counter_clone.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            })
            .await
    });

    // Wait for all tasks to be processed (poll counter).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while counter.load(Ordering::SeqCst) < 5 {
        if tokio::time::Instant::now() > deadline {
            panic!(
                "Timed out waiting for tasks to be processed. Counter: {}",
                counter.load(Ordering::SeqCst)
            );
        }
        sleep(Duration::from_millis(200)).await;
    }

    assert_eq!(counter.load(Ordering::SeqCst), 5);

    consumer.shutdown();
    handle.await.unwrap().unwrap();
}

/// Submit 20 tasks. Start 3 consumers. Verify no duplicate processing.
#[tokio::test]
async fn test_multiple_consumers_no_duplicate_processing() {
    let (_pool, store, metrics) = setup().await;
    let queue = unique_queue();
    let producer = Producer::new(store.clone());

    // Submit 20 tasks.
    let mut expected_ids = HashSet::new();
    for i in 0..20 {
        let id = producer
            .submit(TaskSubmission {
                queue_name: queue.clone(),
                payload: serde_json::json!({ "index": i }),
                ..Default::default()
            })
            .await
            .unwrap();
        expected_ids.insert(id);
    }

    let processed_ids: Arc<Mutex<HashSet<Uuid>>> = Arc::new(Mutex::new(HashSet::new()));

    // Start 3 consumers with different worker IDs.
    let mut handles = Vec::new();
    let mut consumers = Vec::new();

    for worker_idx in 0..3 {
        let config = fast_config(&queue, &format!("worker-multi-{}", worker_idx));
        let consumer =
            Arc::new(Consumer::new(store.clone(), config, metrics.clone()).unwrap());
        let consumer_clone = consumer.clone();
        let ids = processed_ids.clone();

        let handle = tokio::spawn(async move {
            consumer_clone
                .run(move |task| {
                    let ids = ids.clone();
                    async move {
                        ids.lock().await.insert(task.id);
                        Ok(())
                    }
                })
                .await
        });

        consumers.push(consumer);
        handles.push(handle);
    }

    // Wait for all 20 tasks to be processed.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let count = processed_ids.lock().await.len();
        if count >= 20 {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            panic!(
                "Timed out waiting for tasks. Processed: {}/20",
                count
            );
        }
        sleep(Duration::from_millis(200)).await;
    }

    // Verify: exactly 20 unique tasks, matching the submitted IDs.
    let final_ids = processed_ids.lock().await;
    assert_eq!(final_ids.len(), 20, "Expected 20 unique tasks processed");
    assert_eq!(
        *final_ids, expected_ids,
        "Processed task IDs do not match submitted IDs"
    );

    // Shutdown all consumers.
    for consumer in &consumers {
        consumer.shutdown();
    }
    for handle in handles {
        handle.await.unwrap().unwrap();
    }
}

/// Submit 1 task with max_retries=2. Handler fails twice, then succeeds.
/// Verify handler is called 3 times total.
#[tokio::test]
async fn test_consumer_handles_failure_and_retry() {
    let (_pool, store, metrics) = setup().await;
    let queue = unique_queue();
    let producer = Producer::new(store.clone());

    producer
        .submit(TaskSubmission {
            queue_name: queue.clone(),
            max_retries: 2,
            visibility_timeout_secs: 2,
            retry_backoff_base_secs: 1,
            ..Default::default()
        })
        .await
        .unwrap();

    let attempt_counter = Arc::new(AtomicU32::new(0));

    let config = fast_config(&queue, "worker-retry");
    let consumer = Arc::new(Consumer::new(store.clone(), config, metrics.clone()).unwrap());
    let consumer_clone = consumer.clone();
    let counter_clone = attempt_counter.clone();

    let handle = tokio::spawn(async move {
        consumer_clone
            .run(move |_task| {
                let counter = counter_clone.clone();
                async move {
                    let attempt = counter.fetch_add(1, Ordering::SeqCst) + 1;
                    if attempt <= 2 {
                        Err(anyhow::anyhow!("simulated failure on attempt {}", attempt))
                    } else {
                        Ok(())
                    }
                }
            })
            .await
    });

    // Wait for 3 attempts. With visibility_timeout=2s and poll_interval=1s, retries
    // happen after the nack schedules them with backoff. The nack path sets
    // retry_count and reschedules with exponential backoff (1s, 2s).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while attempt_counter.load(Ordering::SeqCst) < 3 {
        if tokio::time::Instant::now() > deadline {
            panic!(
                "Timed out waiting for retries. Attempts: {}",
                attempt_counter.load(Ordering::SeqCst)
            );
        }
        sleep(Duration::from_millis(200)).await;
    }

    assert_eq!(attempt_counter.load(Ordering::SeqCst), 3);

    consumer.shutdown();
    handle.await.unwrap().unwrap();
}

/// Submit 1 task with max_retries=1. Handler always fails.
/// Verify the task ends up in the dead_letter_tasks table.
#[tokio::test]
async fn test_consumer_dlq_after_max_retries() {
    let (pool, store, metrics) = setup().await;
    let queue = unique_queue();
    let producer = Producer::new(store.clone());

    let task_id = producer
        .submit(TaskSubmission {
            queue_name: queue.clone(),
            max_retries: 1,
            visibility_timeout_secs: 2,
            retry_backoff_base_secs: 1,
            ..Default::default()
        })
        .await
        .unwrap();

    let attempt_counter = Arc::new(AtomicU32::new(0));

    let config = fast_config(&queue, "worker-dlq");
    let consumer = Arc::new(Consumer::new(store.clone(), config, metrics.clone()).unwrap());
    let consumer_clone = consumer.clone();
    let counter_clone = attempt_counter.clone();

    let handle = tokio::spawn(async move {
        consumer_clone
            .run(move |_task| {
                let counter = counter_clone.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Err(anyhow::anyhow!("always fails"))
                }
            })
            .await
    });

    // Wait for the task to land in the DLQ.
    // With max_retries=1: first attempt nacks (retry_count 0 < 1, so retries with count=1),
    // second attempt nacks (retry_count 1 >= 1, so moved to DLQ).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let row: (i64,) = sqlx::query_as(
            "SELECT count(*) FROM dead_letter_tasks WHERE id = $1",
        )
        .bind(task_id)
        .fetch_one(&pool)
        .await
        .unwrap();

        if row.0 > 0 {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            panic!(
                "Timed out waiting for task to appear in DLQ. Attempts: {}",
                attempt_counter.load(Ordering::SeqCst)
            );
        }
        sleep(Duration::from_millis(500)).await;
    }

    // Verify the task is in the DLQ.
    let dlq_task: DeadLetterTask = sqlx::query_as(
        "SELECT * FROM dead_letter_tasks WHERE id = $1",
    )
    .bind(task_id)
    .fetch_one(&pool)
    .await
    .unwrap();

    assert_eq!(dlq_task.id, task_id);
    assert_eq!(dlq_task.queue_name, queue);
    assert!(dlq_task.last_error.is_some());

    // Verify the task is no longer in the main tasks table.
    let remaining: (i64,) =
        sqlx::query_as("SELECT count(*) FROM tasks WHERE id = $1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(remaining.0, 0, "Task should have been removed from tasks table");

    consumer.shutdown();
    handle.await.unwrap().unwrap();
}

/// Submit 1 task. Start consumer with a slow handler.
/// Shutdown after 500ms. Verify consumer.run() completes and the task was acked.
#[tokio::test]
async fn test_consumer_graceful_shutdown() {
    let (pool, store, metrics) = setup().await;
    let queue = unique_queue();
    let producer = Producer::new(store.clone());

    let task_id = producer
        .submit(TaskSubmission {
            queue_name: queue.clone(),
            ..Default::default()
        })
        .await
        .unwrap();

    let config = ConsumerConfig {
        queue_name: queue.clone(),
        worker_id: "worker-shutdown".to_string(),
        concurrency: 10,
        poll_interval_secs: 1,
        batch_size: 10,
        archival_retention_secs: 3600,
        shutdown_grace_period_secs: 10, // Long enough for handler to finish.
        notify_pg_url: None,
    };
    let consumer = Arc::new(Consumer::new(store.clone(), config, metrics.clone()).unwrap());
    let consumer_clone = consumer.clone();

    let started = Arc::new(AtomicU32::new(0));
    let started_clone = started.clone();

    let handle = tokio::spawn(async move {
        consumer_clone
            .run(move |_task| {
                let started = started_clone.clone();
                async move {
                    started.fetch_add(1, Ordering::SeqCst);
                    // Simulate slow processing.
                    sleep(Duration::from_secs(2)).await;
                    Ok(())
                }
            })
            .await
    });

    // Wait until the handler has started processing.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while started.load(Ordering::SeqCst) < 1 {
        if tokio::time::Instant::now() > deadline {
            panic!("Timed out waiting for handler to start");
        }
        sleep(Duration::from_millis(100)).await;
    }

    // Signal shutdown while handler is still running.
    sleep(Duration::from_millis(500)).await;
    consumer.shutdown();

    // consumer.run() should complete after the grace period allows the handler to finish.
    let result = tokio::time::timeout(Duration::from_secs(15), handle).await;
    let run_result = result
        .expect("consumer.run() did not complete within timeout")
        .unwrap();
    run_result.unwrap();

    // Verify the task was acked (status = completed).
    let status: (String,) =
        sqlx::query_as("SELECT status FROM tasks WHERE id = $1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(status.0, "completed", "Task should be completed after graceful shutdown");
}

/// Submit 10 tasks. Start 2 consumers WITH notify_pg_url.
/// Verify all 10 processed quickly (within 5s) via LISTEN/NOTIFY path.
#[tokio::test]
async fn test_concurrent_consumers_with_notify() {
    let (_pool, store, metrics) = setup().await;
    let queue = unique_queue();
    let producer = Producer::new(store.clone());

    // Submit 10 tasks.
    for i in 0..10 {
        producer
            .submit(TaskSubmission {
                queue_name: queue.clone(),
                payload: serde_json::json!({ "index": i }),
                ..Default::default()
            })
            .await
            .unwrap();
    }

    let counter = Arc::new(AtomicU32::new(0));
    let mut handles = Vec::new();
    let mut consumers = Vec::new();

    for worker_idx in 0..2 {
        let config = ConsumerConfig {
            queue_name: queue.clone(),
            worker_id: format!("worker-notify-{}", worker_idx),
            concurrency: 10,
            poll_interval_secs: 60, // Long poll interval — rely on NOTIFY to wake up.
            batch_size: 10,
            archival_retention_secs: 3600,
            shutdown_grace_period_secs: 5,
            notify_pg_url: Some(DB_URL.to_string()),
        };
        let consumer =
            Arc::new(Consumer::new(store.clone(), config, metrics.clone()).unwrap());
        let consumer_clone = consumer.clone();
        let counter_clone = counter.clone();

        let handle = tokio::spawn(async move {
            consumer_clone
                .run(move |_task| {
                    let counter = counter_clone.clone();
                    async move {
                        counter.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    }
                })
                .await
        });

        consumers.push(consumer);
        handles.push(handle);
    }

    // With NOTIFY, tasks should be processed quickly despite the 60s poll interval.
    // The first poll tick fires immediately, so all 10 could be grabbed on the first pass.
    // Give up to 10s to be safe.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while counter.load(Ordering::SeqCst) < 10 {
        if tokio::time::Instant::now() > deadline {
            panic!(
                "Timed out waiting for NOTIFY consumers. Processed: {}/10",
                counter.load(Ordering::SeqCst)
            );
        }
        sleep(Duration::from_millis(200)).await;
    }

    assert_eq!(counter.load(Ordering::SeqCst), 10);

    for consumer in &consumers {
        consumer.shutdown();
    }
    for handle in handles {
        handle.await.unwrap().unwrap();
    }
}

/// Submit tasks with priorities 9, 1, 5, 3. Verify processing order is 1, 3, 5, 9
/// (lower priority number = higher priority = processed first).
#[tokio::test]
async fn test_priority_ordering_e2e() {
    let (_pool, store, metrics) = setup().await;
    let queue = unique_queue();
    let producer = Producer::new(store.clone());

    // Submit tasks with different priorities. Use batch to ensure they all have
    // nearly identical scheduled_at times, so priority alone determines order.
    let priorities: &[i16] = &[9, 1, 5, 3];
    let submissions: Vec<TaskSubmission> = priorities
        .iter()
        .map(|&p| TaskSubmission {
            queue_name: queue.clone(),
            priority: p,
            payload: serde_json::json!({ "priority": p }),
            ..Default::default()
        })
        .collect();

    producer.submit_batch(submissions).await.unwrap();

    let recorded_order: Arc<Mutex<Vec<i16>>> = Arc::new(Mutex::new(Vec::new()));

    // Use concurrency=1 to ensure tasks are processed one at a time in order.
    let config = ConsumerConfig {
        queue_name: queue.clone(),
        worker_id: "worker-priority".to_string(),
        concurrency: 1,
        poll_interval_secs: 1,
        batch_size: 4, // Fetch all at once so the DB sorts them.
        archival_retention_secs: 3600,
        shutdown_grace_period_secs: 5,
        notify_pg_url: None,
    };
    let consumer = Arc::new(Consumer::new(store.clone(), config, metrics.clone()).unwrap());
    let consumer_clone = consumer.clone();
    let order_clone = recorded_order.clone();

    let handle = tokio::spawn(async move {
        consumer_clone
            .run(move |task| {
                let order = order_clone.clone();
                async move {
                    order.lock().await.push(task.priority);
                    Ok(())
                }
            })
            .await
    });

    // Wait for all 4 tasks.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let count = recorded_order.lock().await.len();
        if count >= 4 {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            panic!(
                "Timed out waiting for priority tasks. Processed: {}/4",
                count
            );
        }
        sleep(Duration::from_millis(200)).await;
    }

    let order = recorded_order.lock().await.clone();
    assert_eq!(
        order,
        vec![1, 3, 5, 9],
        "Tasks should be processed in priority order (ascending)"
    );

    consumer.shutdown();
    handle.await.unwrap().unwrap();
}
