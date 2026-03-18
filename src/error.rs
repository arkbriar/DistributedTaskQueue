use thiserror::Error;

#[derive(Error, Debug)]
pub enum TaskQueueError {
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),

    #[error("notification connection error: {0}")]
    Notification(String),

    #[error("invalid queue name '{0}': must match [a-z0-9_]+")]
    InvalidQueueName(String),

    #[error("invalid priority {0}: must be 0-9")]
    InvalidPriority(i16),

    #[error("invalid {field}: {reason}")]
    InvalidField {
        field: &'static str,
        reason: String,
    },

    #[error("shutdown")]
    Shutdown,
}
