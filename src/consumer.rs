use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use tokio::sync::{mpsc, watch, Semaphore};
use tokio::task::JoinSet;

use crate::error::TaskQueueError;
use crate::metrics::MetricsCollector;
use crate::models::{validate_queue_name, Task};
use crate::notification::NotificationListener;
use crate::store::TaskStore;

/// Configuration for a Consumer instance.
pub struct ConsumerConfig {
    pub queue_name: String,
    pub worker_id: String,
    pub concurrency: usize,
    pub poll_interval_secs: u64,
    pub batch_size: i32,
    pub archival_retention_secs: i64,
    pub shutdown_grace_period_secs: u64,
    pub notify_pg_url: Option<String>,
}

impl Default for ConsumerConfig {
    fn default() -> Self {
        Self {
            queue_name: "default".to_string(),
            worker_id: format!("worker-{}", uuid::Uuid::new_v4()),
            concurrency: 10,
            poll_interval_secs: 5,
            batch_size: 10,
            archival_retention_secs: 3600,
            shutdown_grace_period_secs: 30,
            notify_pg_url: None,
        }
    }
}

/// A task queue consumer that runs the claim-process-acknowledge loop.
pub struct Consumer {
    store: TaskStore,
    config: ConsumerConfig,
    metrics: MetricsCollector,
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
}

impl Consumer {
    pub fn new(
        store: TaskStore,
        config: ConsumerConfig,
        metrics: MetricsCollector,
    ) -> Result<Self, TaskQueueError> {
        if !validate_queue_name(&config.queue_name) {
            return Err(TaskQueueError::InvalidQueueName(config.queue_name.clone()));
        }
        if config.poll_interval_secs == 0 {
            return Err(TaskQueueError::InvalidField {
                field: "poll_interval_secs",
                reason: "must be >= 1".to_string(),
            });
        }
        if config.batch_size < 1 {
            return Err(TaskQueueError::InvalidField {
                field: "batch_size",
                reason: "must be >= 1".to_string(),
            });
        }
        if config.concurrency == 0 {
            return Err(TaskQueueError::InvalidField {
                field: "concurrency",
                reason: "must be >= 1".to_string(),
            });
        }
        if config.archival_retention_secs < 0 {
            return Err(TaskQueueError::InvalidField {
                field: "archival_retention_secs",
                reason: "must be >= 0".to_string(),
            });
        }
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        Ok(Self {
            store,
            config,
            metrics,
            shutdown_tx,
            shutdown_rx,
        })
    }

    /// Signal the consumer to shut down gracefully.
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
    }

    /// Run the consumer loop. Blocks until shutdown is signalled and grace period expires.
    pub async fn run<F, Fut>(&self, handler: F) -> Result<(), TaskQueueError>
    where
        F: Fn(Task) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), anyhow::Error>> + Send,
    {
        let handler = Arc::new(handler);
        let semaphore = Arc::new(Semaphore::new(self.config.concurrency));
        let mut task_handles: JoinSet<()> = JoinSet::new();

        // Set up NOTIFY listener if configured, otherwise use a future that
        // never resolves so the select! branch is inert (no busy-loop).
        let (notify_tx, notify_rx) = mpsc::channel::<()>(1);
        let mut _listener_handle = None;

        if let Some(ref pg_url) = self.config.notify_pg_url {
            let listener = NotificationListener::new(
                pg_url.clone(),
                &self.config.queue_name,
                notify_tx,
            )?;
            let shutdown_rx = self.shutdown_rx.clone();
            let queue_name = self.config.queue_name.clone();
            _listener_handle = Some(tokio::spawn(async move {
                listener.run(shutdown_rx).await;
                tracing::info!(queue_name = %queue_name, "notification listener stopped");
            }));
        } else {
            // Drop the sender so we don't hold it alive uselessly, but we
            // must NOT recv on a closed channel (returns None immediately = busy-loop).
            // Instead we replace notify_rx below with a pending future.
            drop(notify_tx);
        }

        // Wrap notify_rx so that when NOTIFY is disabled we get a future that
        // never resolves instead of an immediately-returning None.
        let mut notify_rx = notify_rx;
        let has_notify = self.config.notify_pg_url.is_some();

        let poll_interval = Duration::from_secs(self.config.poll_interval_secs);
        let mut poll_timer = tokio::time::interval(poll_interval);
        poll_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        // Archival runs every 60 seconds.
        let mut archival_timer = tokio::time::interval(Duration::from_secs(60));
        archival_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Skip the first immediate tick for archival.
        archival_timer.tick().await;

        let mut shutdown_rx = self.shutdown_rx.clone();

        // Track whether we should immediately re-dequeue (got a full batch last time).
        let mut drain = false;

        // Timer for the next delayed/retried task's scheduled_at.
        // Pinned so it can be polled in select!.
        let scheduled_wake = tokio::time::sleep(Duration::from_secs(86400));
        let mut has_scheduled_wake = false;
        tokio::pin!(scheduled_wake);

        loop {
            // Reap completed task handles so the JoinSet doesn't grow unboundedly.
            while let Some(result) = task_handles.try_join_next() {
                if let Err(e) = result {
                    tracing::error!(error = %e, "task handler panicked unexpectedly");
                }
            }

            // Service the archival timer opportunistically — including during
            // drain mode — so sustained load doesn't starve archival.
            if archival_timer.poll_tick(&mut std::task::Context::from_waker(futures::task::noop_waker_ref())).is_ready() {
                self.run_archival().await;
            }

            if !drain {
                // Wait for a wake-up source.
                tokio::select! {
                    _ = poll_timer.tick() => {}
                    _ = notify_rx.recv(), if has_notify => {}
                    _ = &mut scheduled_wake, if has_scheduled_wake => {
                        has_scheduled_wake = false;
                    }
                    _ = archival_timer.tick() => {
                        self.run_archival().await;
                        continue;
                    }
                    Ok(()) = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }
            }
            drain = false;

            if *self.shutdown_rx.borrow() {
                break;
            }

            // 1. Reclaim timed-out tasks.
            if let Err(e) = self
                .store
                .reclaim_timed_out(&self.config.queue_name, 100)
                .await
            {
                tracing::error!(error = %e, "reclaim_timed_out failed");
            }

            // 2. Sweep retry-exhausted tasks to DLQ.
            if let Err(e) = self
                .store
                .sweep_to_dlq(&self.config.queue_name, 100)
                .await
            {
                tracing::error!(error = %e, "sweep_to_dlq failed");
            }

            // 3. Update queue depth metric (the gauge is set inside queue_depth).
            if let Err(e) = self.store.queue_depth(&self.config.queue_name).await {
                tracing::error!(error = %e, "queue_depth failed");
            }

            // 4. Dequeue tasks up to available concurrency slots.
            // If all permits are busy, wait for one to free up rather than
            // consuming and discarding a NOTIFY wakeup.
            let available: i32 = semaphore
                .available_permits()
                .try_into()
                .unwrap_or(i32::MAX);
            let mut to_fetch = available.min(self.config.batch_size);
            if to_fetch <= 0 {
                // Wait for at least one permit to free, while still
                // respecting shutdown.
                tokio::select! {
                    permit = semaphore.clone().acquire_owned() => {
                        // Got a permit — release it back immediately; we just
                        // needed to wait until capacity was available, then
                        // the dequeue below will re-check.
                        drop(permit.unwrap());
                        let available: i32 = semaphore
                            .available_permits()
                            .try_into()
                            .unwrap_or(i32::MAX);
                        to_fetch = available.min(self.config.batch_size);
                    }
                    Ok(()) = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }
                if to_fetch <= 0 {
                    continue;
                }
            }

            let tasks = match self
                .store
                .dequeue(&self.config.queue_name, &self.config.worker_id, to_fetch)
                .await
            {
                Ok(tasks) => tasks,
                Err(e) => {
                    tracing::error!(error = %e, "dequeue failed");
                    continue;
                }
            };

            // If we got a full batch, there may be more work — loop back
            // immediately instead of sleeping until the next poll/NOTIFY.
            if tasks.len() as i32 >= to_fetch {
                drain = true;
            }

            // Check for delayed/retried tasks with a future scheduled_at and
            // set a timer to wake when the earliest one becomes runnable.
            // This is the consumer-side mechanism that replaces producer-side
            // tokio::spawn timers — it's durable (lives with the consumer),
            // handles arbitrary delays, and covers all sources of future tasks.
            if !drain {
                match self.store.next_pending_at(&self.config.queue_name).await {
                    Ok(Some(next_at)) => {
                        let delay = (next_at - chrono::Utc::now())
                            .to_std()
                            .unwrap_or(Duration::ZERO);
                        scheduled_wake.as_mut().reset(tokio::time::Instant::now() + delay);
                        has_scheduled_wake = true;
                    }
                    Ok(None) => {
                        has_scheduled_wake = false;
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "next_pending_at failed");
                    }
                }
            }

            // 5. Spawn a tokio task for each claimed task.
            for task in tasks {
                let permit = semaphore.clone().acquire_owned().await.unwrap();
                let handler = handler.clone();
                let store = self.store.clone();
                let metrics = self.metrics.clone();
                let worker_id = self.config.worker_id.clone();
                let queue_name = self.config.queue_name.clone();

                task_handles.spawn(async move {
                    let task_id = task.id;
                    let start = std::time::Instant::now();

                    // Run handler, catching panics.
                    let result = std::panic::AssertUnwindSafe(handler(task))
                        .catch_unwind()
                        .await;

                    let elapsed = start.elapsed().as_secs_f64();
                    metrics.observe_processing_duration(&queue_name, elapsed);

                    match result {
                        Ok(Ok(())) => {
                            // Success: ack.
                            match store.ack(task_id, &worker_id).await {
                                Ok(0) => {
                                    tracing::warn!(
                                        task_id = %task_id,
                                        "ack returned 0 rows — task was reclaimed"
                                    );
                                }
                                Ok(_) => {}
                                Err(e) => {
                                    tracing::error!(
                                        task_id = %task_id,
                                        error = %e,
                                        "ack failed, visibility timeout will handle recovery"
                                    );
                                }
                            }
                        }
                        Ok(Err(e)) => {
                            // Handler error: nack.
                            let error_msg = format!("{:#}", e);
                            if let Err(nack_err) =
                                store.nack(task_id, &worker_id, &error_msg).await
                            {
                                tracing::error!(
                                    task_id = %task_id,
                                    error = %nack_err,
                                    "nack failed, visibility timeout will handle recovery"
                                );
                            }
                        }
                        Err(panic_err) => {
                            // Handler panicked: nack with panic message.
                            let error_msg = if let Some(s) = panic_err.downcast_ref::<&str>() {
                                format!("handler panicked: {}", s)
                            } else if let Some(s) = panic_err.downcast_ref::<String>() {
                                format!("handler panicked: {}", s)
                            } else {
                                "handler panicked".to_string()
                            };
                            if let Err(nack_err) =
                                store.nack(task_id, &worker_id, &error_msg).await
                            {
                                tracing::error!(
                                    task_id = %task_id,
                                    error = %nack_err,
                                    "nack after panic failed"
                                );
                            }
                        }
                    }

                    // permit is dropped here, releasing the concurrency slot.
                    drop(permit);
                });
            }
        }

        // Graceful shutdown: wait for in-flight tasks with grace period.
        tracing::info!(
            worker_id = %self.config.worker_id,
            "shutting down, waiting for in-flight tasks"
        );

        let grace = Duration::from_secs(self.config.shutdown_grace_period_secs);
        let shutdown_deadline = tokio::time::sleep(grace);
        tokio::pin!(shutdown_deadline);

        loop {
            tokio::select! {
                result = task_handles.join_next() => {
                    match result {
                        Some(_) => continue,
                        None => break, // all tasks completed
                    }
                }
                _ = &mut shutdown_deadline => {
                    tracing::warn!(
                        worker_id = %self.config.worker_id,
                        remaining = task_handles.len(),
                        "grace period expired, aborting remaining tasks"
                    );
                    task_handles.shutdown().await;
                    break;
                }
            }
        }

        // Observe listener task result if it panicked.
        if let Some(handle) = _listener_handle {
            if let Err(e) = handle.await {
                tracing::error!(error = %e, "notification listener task panicked");
            }
        }

        Ok(())
    }

    async fn run_archival(&self) {
        loop {
            match self
                .store
                .archive_completed(
                    &self.config.queue_name,
                    self.config.archival_retention_secs,
                    1000,
                )
                .await
            {
                Ok(0) => break,
                Ok(n) => {
                    tracing::debug!(count = n, "archived completed tasks");
                }
                Err(e) => {
                    tracing::error!(error = %e, "archive_completed failed");
                    break;
                }
            }
        }
    }
}
