use prometheus::{HistogramOpts, HistogramVec, IntCounterVec, IntGaugeVec, Opts, Registry};
use std::sync::Arc;

struct MetricsInner {
    registry: Registry,
    tasks_enqueued: IntCounterVec,
    tasks_dequeued: IntCounterVec,
    tasks_completed: IntCounterVec,
    tasks_failed: IntCounterVec,
    tasks_retried: IntCounterVec,
    tasks_dead_lettered: IntCounterVec,
    queue_depth: IntGaugeVec,
    processing_duration: HistogramVec,
}

/// Clone is cheap — wraps Arc internally.
#[derive(Clone)]
pub struct MetricsCollector {
    inner: Arc<MetricsInner>,
}

impl MetricsCollector {
    pub fn new() -> Self {
        let registry = Registry::new();

        let tasks_enqueued = IntCounterVec::new(
            Opts::new("taskqueue_tasks_enqueued_total", "Total tasks enqueued"),
            &["queue_name"],
        )
        .unwrap();

        let tasks_dequeued = IntCounterVec::new(
            Opts::new("taskqueue_tasks_dequeued_total", "Total tasks dequeued"),
            &["queue_name"],
        )
        .unwrap();

        let tasks_completed = IntCounterVec::new(
            Opts::new("taskqueue_tasks_completed_total", "Total tasks completed"),
            &["queue_name"],
        )
        .unwrap();

        let tasks_failed = IntCounterVec::new(
            Opts::new("taskqueue_tasks_failed_total", "Total tasks failed"),
            &["queue_name"],
        )
        .unwrap();

        let tasks_retried = IntCounterVec::new(
            Opts::new("taskqueue_tasks_retried_total", "Total tasks retried via timeout reclaim"),
            &["queue_name"],
        )
        .unwrap();

        let tasks_dead_lettered = IntCounterVec::new(
            Opts::new(
                "taskqueue_tasks_dead_lettered_total",
                "Total tasks moved to dead letter queue",
            ),
            &["queue_name"],
        )
        .unwrap();

        let queue_depth = IntGaugeVec::new(
            Opts::new("taskqueue_queue_depth", "Current number of pending tasks"),
            &["queue_name"],
        )
        .unwrap();

        let processing_duration = HistogramVec::new(
            HistogramOpts::new(
                "taskqueue_processing_duration_seconds",
                "Task processing duration in seconds",
            )
            .buckets(vec![0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0]),
            &["queue_name"],
        )
        .unwrap();

        registry.register(Box::new(tasks_enqueued.clone())).unwrap();
        registry.register(Box::new(tasks_dequeued.clone())).unwrap();
        registry.register(Box::new(tasks_completed.clone())).unwrap();
        registry.register(Box::new(tasks_failed.clone())).unwrap();
        registry.register(Box::new(tasks_retried.clone())).unwrap();
        registry
            .register(Box::new(tasks_dead_lettered.clone()))
            .unwrap();
        registry.register(Box::new(queue_depth.clone())).unwrap();
        registry
            .register(Box::new(processing_duration.clone()))
            .unwrap();

        Self {
            inner: Arc::new(MetricsInner {
                registry,
                tasks_enqueued,
                tasks_dequeued,
                tasks_completed,
                tasks_failed,
                tasks_retried,
                tasks_dead_lettered,
                queue_depth,
                processing_duration,
            }),
        }
    }

    pub fn registry(&self) -> &Registry {
        &self.inner.registry
    }

    pub fn inc_enqueued(&self, queue_name: &str, count: u64) {
        self.inner
            .tasks_enqueued
            .with_label_values(&[queue_name])
            .inc_by(count);
    }

    pub fn inc_dequeued(&self, queue_name: &str, count: u64) {
        self.inner
            .tasks_dequeued
            .with_label_values(&[queue_name])
            .inc_by(count);
    }

    pub fn inc_completed(&self, queue_name: &str) {
        self.inner
            .tasks_completed
            .with_label_values(&[queue_name])
            .inc();
    }

    pub fn inc_failed(&self, queue_name: &str, count: u64) {
        self.inner
            .tasks_failed
            .with_label_values(&[queue_name])
            .inc_by(count);
    }

    pub fn inc_retried(&self, queue_name: &str, count: u64) {
        self.inner
            .tasks_retried
            .with_label_values(&[queue_name])
            .inc_by(count);
    }

    pub fn inc_dead_lettered(&self, queue_name: &str, count: u64) {
        self.inner
            .tasks_dead_lettered
            .with_label_values(&[queue_name])
            .inc_by(count);
    }

    pub fn set_queue_depth(&self, queue_name: &str, depth: i64) {
        self.inner
            .queue_depth
            .with_label_values(&[queue_name])
            .set(depth);
    }

    pub fn observe_processing_duration(&self, queue_name: &str, duration_secs: f64) {
        self.inner
            .processing_duration
            .with_label_values(&[queue_name])
            .observe(duration_secs);
    }
}

impl Default for MetricsCollector {
    fn default() -> Self {
        Self::new()
    }
}
