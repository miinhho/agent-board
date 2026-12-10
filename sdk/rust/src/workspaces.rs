use std::{collections::HashMap, time::Duration};

use thiserror::Error;
use tokio::time::Instant;

use crate::{
    Error, Result, Timestamp, error::required, transport::Transport, types::encode_duration,
    workspace::v1 as wire,
};
use wire::workspace_service_client::WorkspaceServiceClient;

#[derive(Clone)]
pub struct Workspaces(pub(crate) Transport);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Workspace {
    pub id: String,
    pub image: String,
    pub state: String,
    pub expires_at: Option<Timestamp>,
}

impl From<wire::Workspace> for Workspace {
    fn from(value: wire::Workspace) -> Self {
        Self {
            id: value.id,
            image: value.image,
            state: value.state,
            expires_at: value.expires_at.map(Into::into),
        }
    }
}

/// A recorded binding, not live provider state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceSummary {
    pub id: String,
    pub image: String,
    pub recorded_expires_at: Option<Timestamp>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct WorkspaceListOptions<'a> {
    pub after_workspace_id: Option<&'a str>,
    pub page_size: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspacePage {
    pub workspaces: Vec<WorkspaceSummary>,
    pub next_after_workspace_id: Option<String>,
}

#[derive(Debug, Error)]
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
    pub async fn create(
        &self,
        operation_id: &str,
        image: Option<&str>,
        ttl: Option<Duration>,
    ) -> Result<Workspace> {
        let reply = self
            .0
            .call(
                None,
                wire::CreateWorkspaceRequest {
                    namespace: self.0.namespace().to_owned(),
                    operation_id: operation_id.into(),
                    image: image.unwrap_or_default().into(),
                    ttl: ttl.map(encode_duration).transpose()?,
                },
                |channel, request| async move {
                    WorkspaceServiceClient::new(channel)
                        .create_workspace(request)
                        .await
                },
            )
            .await?;
        Ok(required(reply.workspace, "missing created Workspace")?.into())
    }

    pub async fn get(&self, id: &str) -> Result<Workspace> {
        let reply = self
            .0
            .call(
                None,
                wire::GetWorkspaceRequest {
                    namespace: self.0.namespace().to_owned(),
                    workspace_id: id.into(),
                },
                |channel, request| async move {
                    WorkspaceServiceClient::new(channel)
                        .get_workspace(request)
                        .await
                },
            )
            .await?;
        Ok(required(reply.workspace, "missing Workspace")?.into())
    }

    /// Lists recorded Workspace bindings in the configured namespace.
    pub async fn list(&self, options: WorkspaceListOptions<'_>) -> Result<WorkspacePage> {
        let reply = self
            .0
            .call(
                None,
                wire::ListWorkspacesRequest {
                    namespace: self.0.namespace().to_owned(),
                    after_workspace_id: options.after_workspace_id.unwrap_or_default().into(),
                    page_size: options.page_size,
                },
                |channel, request| async move {
                    WorkspaceServiceClient::new(channel)
                        .list_workspaces(request)
                        .await
                },
            )
            .await?;
        Ok(WorkspacePage {
            workspaces: reply
                .workspaces
                .into_iter()
                .map(|space| WorkspaceSummary {
                    id: space.id,
                    image: space.image,
                    recorded_expires_at: space.recorded_expires_at.map(Into::into),
                })
                .collect(),
            next_after_workspace_id: (!reply.next_after_workspace_id.is_empty())
                .then_some(reply.next_after_workspace_id),
        })
    }

    pub async fn run(
        &self,
        id: &str,
        argv: Vec<String>,
        env: HashMap<String, String>,
    ) -> Result<i32> {
        Ok(self
            .0
            .call(
                None,
                wire::RunCommandRequest {
                    namespace: self.0.namespace().to_owned(),
                    workspace_id: id.into(),
                    argv,
                    env,
                    attempt_id: String::new(),
                },
                |channel, request| async move {
                    WorkspaceServiceClient::new(channel)
                        .run_command(request)
                        .await
                },
            )
            .await?
            .exit_code)
    }

    /// Deletes a Workspace by ID. A receipt does not confirm any running process has exited.
    pub async fn delete(&self, id: &str) -> Result<()> {
        self.delete_before(id, None).await
    }

    async fn delete_before(&self, id: &str, deadline: Option<Instant>) -> Result<()> {
        self.0
            .call(
                deadline,
                wire::DeleteWorkspaceRequest {
                    namespace: self.0.namespace().to_owned(),
                    workspace_id: id.into(),
                },
                |channel, request| async move {
                    WorkspaceServiceClient::new(channel)
                        .delete_workspace(request)
                        .await
                },
            )
            .await?;
        Ok(())
    }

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
