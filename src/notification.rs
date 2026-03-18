use std::time::Duration;

use sqlx::postgres::PgListener;
use tokio::sync::mpsc;

use crate::error::TaskQueueError;
use crate::models::validate_queue_name;

/// Internal notification listener for LISTEN/NOTIFY wake-ups.
pub(crate) struct NotificationListener {
    pg_url: String,
    channel: String,
    sender: mpsc::Sender<()>,
}

/// Whether listen_loop ever established a connection before returning.
enum ListenOutcome {
    /// Clean shutdown requested.
    Shutdown,
    /// Failed to connect at all.
    ConnectFailed(TaskQueueError),
    /// Connected successfully, then the connection dropped.
    Disconnected(TaskQueueError),
}

impl NotificationListener {
    /// Create a new listener. The caller provides the sender side of a bounded(1) mpsc channel.
    pub(crate) fn new(
        pg_url: String,
        queue_name: &str,
        sender: mpsc::Sender<()>,
    ) -> Result<Self, TaskQueueError> {
        if !validate_queue_name(queue_name) {
            return Err(TaskQueueError::InvalidQueueName(queue_name.to_string()));
        }
        Ok(Self {
            pg_url,
            channel: format!("new_task_{}", queue_name),
            sender,
        })
    }

    /// Run the listener loop. Blocks until shutdown signal is received.
    pub(crate) async fn run(&self, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        let mut backoff = 1u64;
        loop {
            if *shutdown.borrow() {
                return;
            }
            match self.listen_loop(&mut shutdown).await {
                ListenOutcome::Shutdown => return,
                ListenOutcome::Disconnected(e) => {
                    // Was connected — reset backoff since the connection was healthy.
                    backoff = 1;
                    tracing::warn!(
                        channel = %self.channel,
                        backoff_secs = backoff,
                        "notification listener disconnected: {}, reconnecting", e
                    );
                }
                ListenOutcome::ConnectFailed(e) => {
                    tracing::warn!(
                        channel = %self.channel,
                        backoff_secs = backoff,
                        "notification listener connect failed: {}, retrying", e
                    );
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(backoff)) => {}
                Ok(()) = shutdown.changed() => return,
            }
            backoff = (backoff * 2).min(30);
        }
    }

    async fn listen_loop(
        &self,
        shutdown: &mut tokio::sync::watch::Receiver<bool>,
    ) -> ListenOutcome {
        let mut listener = match PgListener::connect(&self.pg_url).await {
            Ok(l) => l,
            Err(e) => return ListenOutcome::ConnectFailed(TaskQueueError::Notification(e.to_string())),
        };
        if let Err(e) = listener.listen(&self.channel).await {
            return ListenOutcome::ConnectFailed(TaskQueueError::Notification(e.to_string()));
        }

        tracing::info!(channel = %self.channel, "notification listener connected");

        loop {
            tokio::select! {
                notification = listener.recv() => {
                    match notification {
                        Ok(_) => {
                            // Collapse notifications: try_send drops if channel full (capacity 1).
                            let _ = self.sender.try_send(());
                        }
                        Err(e) => {
                            return ListenOutcome::Disconnected(
                                TaskQueueError::Notification(e.to_string()),
                            );
                        }
                    }
                }
                Ok(()) = shutdown.changed() => {
                    if *shutdown.borrow() {
                        return ListenOutcome::Shutdown;
                    }
                }
            }
        }
    }
}
