use uuid::Uuid;

use crate::error::TaskQueueError;
use crate::models::TaskSubmission;
use crate::store::TaskStore;

/// A thin wrapper around TaskStore for submitting tasks.
#[derive(Clone)]
pub struct Producer {
    store: TaskStore,
}

impl Producer {
    pub fn new(store: TaskStore) -> Self {
        Self { store }
    }

    /// Submit a single task. Returns the task ID.
    pub async fn submit(&self, task: TaskSubmission) -> Result<Uuid, TaskQueueError> {
        self.store.enqueue(&task).await
    }

    /// Submit a batch of tasks in a single transaction. Returns all task IDs.
    /// If any task fails validation, the entire batch is rejected.
    pub async fn submit_batch(
        &self,
        tasks: Vec<TaskSubmission>,
    ) -> Result<Vec<Uuid>, TaskQueueError> {
        self.store.enqueue_batch(&tasks).await
    }
}
