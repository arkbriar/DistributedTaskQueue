use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A task as stored in the database.
#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct Task {
    pub id: Uuid,
    pub queue_name: String,
    pub status: String,
    pub priority: i16,
    pub payload: serde_json::Value,
    pub scheduled_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub max_retries: i16,
    pub retry_count: i16,
    pub visibility_timeout_secs: i32,
    pub retry_backoff_base_secs: i32,
    pub locked_by: Option<String>,
    pub visible_after: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
}

/// A dead-lettered task.
#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct DeadLetterTask {
    pub id: Uuid,
    pub queue_name: String,
    pub payload: serde_json::Value,
    pub priority: i16,
    pub max_retries: i16,
    pub retry_count: i16,
    pub last_error: Option<String>,
    pub original_created_at: DateTime<Utc>,
    pub moved_at: DateTime<Utc>,
}

/// Parameters for submitting a new task.
#[derive(Debug, Clone)]
pub struct TaskSubmission {
    pub queue_name: String,
    pub payload: serde_json::Value,
    pub priority: i16,
    pub max_retries: i16,
    pub visibility_timeout_secs: i32,
    pub retry_backoff_base_secs: i32,
    pub delay_secs: i32,
}

impl Default for TaskSubmission {
    fn default() -> Self {
        Self {
            queue_name: "default".to_string(),
            payload: serde_json::Value::Null,
            priority: 5,
            max_retries: 3,
            visibility_timeout_secs: 30,
            retry_backoff_base_secs: 1,
            delay_secs: 0,
        }
    }
}

/// Validates that a queue name matches [a-z0-9_]+ and fits within
/// PostgreSQL's 63-byte NAMEDATALEN limit for NOTIFY channel identifiers.
/// The channel is `new_task_{name}`, so the name itself can be at most
/// 63 - len("new_task_") = 54 bytes.
///
/// Uppercase letters are rejected because PostgreSQL folds unquoted NOTIFY
/// channel names to lowercase, while PgListener quotes and preserves case.
/// Allowing uppercase would silently break LISTEN/NOTIFY matching.
pub fn validate_queue_name(name: &str) -> bool {
    const MAX_QUEUE_NAME_LEN: usize = 54; // 63 - "new_task_".len()
    !name.is_empty()
        && name.len() <= MAX_QUEUE_NAME_LEN
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}
