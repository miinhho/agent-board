use std::time::Duration;

use tokio::time::Instant;

use crate::{Error, Result};

use super::{Workspace, Workspaces};

#[derive(Debug, thiserror::Error)]
pub enum TemporaryError<E> {
    #[error("Workspace creation for operation {operation_id:?} failed: {source}")]
    Create {
        operation_id: String,
        #[source]
        source: Error,
    },
    #[error("Workspace operation failed: {0}")]
    Operation(#[source] E),
    #[error("Workspace cleanup failed: {0}")]
    Cleanup(#[source] Error),
    #[error("Workspace operation failed: {operation}; cleanup also failed: {cleanup}")]
    OperationAndCleanup {
        #[source]
        operation: E,
        cleanup: Error,
    },
}

impl Workspaces {
    /// Creates a Workspace, awaits the operation, then tries to delete the returned ID with
    /// a fresh deadline of at most ten seconds. Drive this future to completion, including
    /// cleanup: dropping it or panicking does not perform async deletion. If creation fails
    /// before returning an ID, reconcile or replay using the error's original operation ID.
    pub async fn temporary<T, E>(
        &self,
        operation_id: &str,
        image: Option<&str>,
        ttl: Option<Duration>,
        operation: impl AsyncFnOnce(&Workspace) -> Result<T, E>,
    ) -> Result<T, TemporaryError<E>> {
        let workspace = self
            .create(operation_id, image, ttl)
            .await
            .map_err(|source| TemporaryError::Create {
                operation_id: operation_id.into(),
                source,
            })?;
        let result = operation(&workspace).await;
        let cleanup = self
            .delete_before(
                &workspace.id,
                Some(Instant::now() + Duration::from_secs(10)),
            )
            .await;
        match (result, cleanup) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(operation), Ok(())) => Err(TemporaryError::Operation(operation)),
            (Ok(_), Err(cleanup)) => Err(TemporaryError::Cleanup(cleanup)),
            (Err(operation), Err(cleanup)) => {
                Err(TemporaryError::OperationAndCleanup { operation, cleanup })
            }
        }
    }
}
