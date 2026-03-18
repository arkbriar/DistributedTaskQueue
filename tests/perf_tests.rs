//! Performance tests for the distributed task queue.
//!
//! These are ignored by default (`#[ignore]`) so they don't run in CI.
//! Run with: `cargo test --test perf_tests -- --ignored --nocapture`

use distributed_task_queue::*;
use sqlx::postgres::PgPoolOptions;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

const DB_URL: &str = "postgres://taskqueue:taskqueue@localhost:5432/taskqueue";

async fn setup(max_conns: u32) -> (sqlx::PgPool, TaskStore, MetricsCollector) {
    let pool = PgPoolOptions::new()
        .max_connections(max_conns)
        .connect(DB_URL)
        .await
        .expect("Failed to connect to PostgreSQL");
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
    format!("perf_{}", Uuid::new_v4().simple())
}

// -------------------------------------------------------------------------
// 1. Enqueue throughput — single producer, sequential
// -------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn perf_enqueue_sequential() {
    let (_pool, store, _metrics) = setup(20).await;
    let queue = unique_queue();
    let count = 5_000u64;

    let start = Instant::now();
    for i in 0..count {
        store
            .enqueue(&TaskSubmission {
                queue_name: queue.clone(),
                payload: serde_json::json!({ "i": i }),
                ..Default::default()
            })
            .await
            .unwrap();
    }
    let elapsed = start.elapsed();
    let rate = count as f64 / elapsed.as_secs_f64();

    println!("\n=== Enqueue Sequential ===");
    println!("  Tasks:      {count}");
    println!("  Elapsed:    {:.2?}", elapsed);
    println!("  Throughput: {rate:.0} tasks/sec");
    assert!(
        rate > 200.0,
        "Sequential enqueue should exceed 200 tasks/sec, got {rate:.0}"
    );
}

// -------------------------------------------------------------------------
// 2. Enqueue throughput — batch
// -------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn perf_enqueue_batch() {
    let (_pool, store, _metrics) = setup(20).await;
    let queue = unique_queue();
    let total = 10_000u64;
    let batch_size = 100;

    let start = Instant::now();
    for batch_start in (0..total).step_by(batch_size) {
        let tasks: Vec<TaskSubmission> = (batch_start..batch_start + batch_size as u64)
            .map(|i| TaskSubmission {
                queue_name: queue.clone(),
                payload: serde_json::json!({ "i": i }),
                ..Default::default()
            })
            .collect();
        store.enqueue_batch(&tasks).await.unwrap();
    }
    let elapsed = start.elapsed();
    let rate = total as f64 / elapsed.as_secs_f64();

    println!("\n=== Enqueue Batch (batch_size={batch_size}) ===");
    println!("  Tasks:      {total}");
    println!("  Elapsed:    {:.2?}", elapsed);
    println!("  Throughput: {rate:.0} tasks/sec");
    assert!(
        rate > 1_000.0,
        "Batch enqueue should exceed 1K tasks/sec, got {rate:.0}"
    );
}

// -------------------------------------------------------------------------
// 3. Enqueue throughput — concurrent producers
// -------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn perf_enqueue_concurrent_producers() {
    let (_pool, store, _metrics) = setup(30).await;
    let queue = unique_queue();
    let num_producers = 10;
    let tasks_per_producer = 1_000u64;
    let total = num_producers * tasks_per_producer;

    let start = Instant::now();
    let mut handles = Vec::new();
    for _ in 0..num_producers {
        let store = store.clone();
        let queue = queue.clone();
        handles.push(tokio::spawn(async move {
            for i in 0..tasks_per_producer {
                store
                    .enqueue(&TaskSubmission {
                        queue_name: queue.clone(),
                        payload: serde_json::json!({ "i": i }),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let elapsed = start.elapsed();
    let rate = total as f64 / elapsed.as_secs_f64();

    println!("\n=== Enqueue Concurrent ({num_producers} producers) ===");
    println!("  Tasks:      {total}");
    println!("  Elapsed:    {:.2?}", elapsed);
    println!("  Throughput: {rate:.0} tasks/sec");
    assert!(
        rate > 1_000.0,
        "Concurrent enqueue should exceed 1K tasks/sec, got {rate:.0}"
    );
}

// -------------------------------------------------------------------------
// 4. Dequeue throughput — single consumer, raw TaskStore
// -------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn perf_dequeue_throughput() {
    let (_pool, store, _metrics) = setup(20).await;
    let queue = unique_queue();
    let total = 5_000u64;

    // Pre-load tasks.
    for batch_start in (0..total).step_by(100) {
        let tasks: Vec<TaskSubmission> = (batch_start..batch_start + 100)
            .map(|i| TaskSubmission {
                queue_name: queue.clone(),
                payload: serde_json::json!({ "i": i }),
                ..Default::default()
            })
            .collect();
        store.enqueue_batch(&tasks).await.unwrap();
    }

    // Verify pre-load count.
    let depth = store.queue_depth(&queue).await.unwrap();
    assert_eq!(depth, total as i64, "pre-load should have produced exactly {total} tasks");

    let start = Instant::now();
    let mut dequeued = 0u64;
    loop {
        let tasks = store.dequeue(&queue, "perf-worker", 50).await.unwrap();
        if tasks.is_empty() {
            break;
        }
        dequeued += tasks.len() as u64;
        // Ack immediately — simulates zero-cost handler.
        for task in &tasks {
            store.ack(task.id, "perf-worker").await.unwrap();
        }
    }
    let elapsed = start.elapsed();
    let rate = dequeued as f64 / elapsed.as_secs_f64();

    println!("\n=== Dequeue + Ack (batch_size=50) ===");
    println!("  Tasks:      {dequeued}");
    println!("  Elapsed:    {:.2?}", elapsed);
    println!("  Throughput: {rate:.0} tasks/sec");
    assert_eq!(dequeued, total);
    assert!(
        rate > 1_000.0,
        "Dequeue+ack should exceed 1K tasks/sec, got {rate:.0}"
    );
}

// -------------------------------------------------------------------------
// 5. End-to-end: producers + Consumer loop
// -------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn perf_end_to_end() {
    let (_pool, store, metrics) = setup(30).await;
    let queue = unique_queue();
    let total = 5_000u64;
    let num_consumers = 3;

    let completed = Arc::new(AtomicU64::new(0));

    // Start consumers.
    let mut consumer_handles = Vec::new();
    let mut consumers = Vec::new();
    for i in 0..num_consumers {
        let config = ConsumerConfig {
            queue_name: queue.clone(),
            worker_id: format!("perf-worker-{i}"),
            concurrency: 50,
            poll_interval_secs: 1,
            batch_size: 50,
            archival_retention_secs: 3600,
            shutdown_grace_period_secs: 10,
            notify_pg_url: Some(DB_URL.to_string()),
        };
        let consumer =
            Arc::new(Consumer::new(store.clone(), config, metrics.clone()).unwrap());
        let consumer_clone = consumer.clone();
        let completed_clone = completed.clone();
        let handle = tokio::spawn(async move {
            consumer_clone
                .run(move |_task| {
                    let c = completed_clone.clone();
                    async move {
                        c.fetch_add(1, Ordering::Relaxed);
                        Ok(())
                    }
                })
                .await
        });
        consumers.push(consumer);
        consumer_handles.push(handle);
    }

    // Give consumers a moment to start listening.
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Produce tasks with concurrent producers.
    let start = Instant::now();
    let num_producers = 5;
    let per_producer = total / num_producers;
    let mut producer_handles = Vec::new();
    for _ in 0..num_producers {
        let store = store.clone();
        let queue = queue.clone();
        producer_handles.push(tokio::spawn(async move {
            for batch_start in (0..per_producer).step_by(50) {
                let end = (batch_start + 50).min(per_producer);
                let tasks: Vec<TaskSubmission> = (batch_start..end)
                    .map(|i| TaskSubmission {
                        queue_name: queue.clone(),
                        payload: serde_json::json!({ "i": i }),
                        visibility_timeout_secs: 30,
                        ..Default::default()
                    })
                    .collect();
                store.enqueue_batch(&tasks).await.unwrap();
            }
        }));
    }
    for h in producer_handles {
        h.await.unwrap();
    }
    let enqueue_elapsed = start.elapsed();

    // Wait for all tasks to be processed.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let done = completed.load(Ordering::Relaxed);
        if done >= total {
            break;
        }
        if Instant::now() > deadline {
            panic!(
                "Timed out: {done}/{total} tasks completed after 60s"
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let total_elapsed = start.elapsed();

    // Shutdown consumers.
    for c in &consumers {
        c.shutdown();
    }
    for h in consumer_handles {
        h.await.unwrap().unwrap();
    }

    let enqueue_rate = total as f64 / enqueue_elapsed.as_secs_f64();
    let e2e_rate = total as f64 / total_elapsed.as_secs_f64();
    let completed_count = completed.load(Ordering::Relaxed);

    println!("\n=== End-to-End ({num_producers} producers, {num_consumers} consumers) ===");
    println!("  Tasks:          {total}");
    println!("  Completed:      {completed_count}");
    println!("  Enqueue time:   {:.2?}", enqueue_elapsed);
    println!("  Enqueue rate:   {enqueue_rate:.0} tasks/sec");
    println!("  Total time:     {:.2?}", total_elapsed);
    println!("  E2E rate:       {e2e_rate:.0} tasks/sec");
    assert!(
        e2e_rate > 1_000.0,
        "End-to-end throughput should exceed 1K tasks/sec, got {e2e_rate:.0}"
    );
}

// -------------------------------------------------------------------------
// 6. Concurrent dequeue contention — many consumers, few tasks
// -------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn perf_dequeue_contention() {
    let (_pool, store, _metrics) = setup(30).await;
    let queue = unique_queue();
    let total = 1_000u64;
    let num_workers = 10;

    // Pre-load.
    for batch_start in (0..total).step_by(100) {
        let tasks: Vec<TaskSubmission> = (batch_start..batch_start + 100)
            .map(|i| TaskSubmission {
                queue_name: queue.clone(),
                payload: serde_json::json!({ "i": i }),
                ..Default::default()
            })
            .collect();
        store.enqueue_batch(&tasks).await.unwrap();
    }

    let dequeued = Arc::new(AtomicU64::new(0));
    let start = Instant::now();

    let mut handles = Vec::new();
    for w in 0..num_workers {
        let store = store.clone();
        let queue = queue.clone();
        let dequeued = dequeued.clone();
        handles.push(tokio::spawn(async move {
            let worker_id = format!("contention-worker-{w}");
            let mut empty_streak = 0u32;
            loop {
                let tasks = store.dequeue(&queue, &worker_id, 10).await.unwrap();
                if tasks.is_empty() {
                    empty_streak += 1;
                    // With high contention, a single empty result may just mean all
                    // rows were locked by other workers. Retry a few times.
                    if empty_streak >= 3 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    continue;
                }
                empty_streak = 0;
                for task in &tasks {
                    store.ack(task.id, &worker_id).await.unwrap();
                }
                dequeued.fetch_add(tasks.len() as u64, Ordering::Relaxed);
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let elapsed = start.elapsed();
    let total_dequeued = dequeued.load(Ordering::Relaxed);
    let rate = total_dequeued as f64 / elapsed.as_secs_f64();

    println!("\n=== Dequeue Contention ({num_workers} workers) ===");
    println!("  Tasks:      {total_dequeued}");
    println!("  Elapsed:    {:.2?}", elapsed);
    println!("  Throughput: {rate:.0} tasks/sec");
    assert_eq!(total_dequeued, total, "all tasks must be processed exactly once");
    assert!(
        rate > 500.0,
        "Contended dequeue should exceed 500 tasks/sec, got {rate:.0}"
    );
}
