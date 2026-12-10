use std::{collections::HashMap, time::Duration};

use thiserror::Error;
use tokio::time::Instant;

use crate::{
    Error, Result, Timestamp,
    error::required,
    transport::Transport,
    types::{decode_duration, encode_duration},
    workspace::v1 as wire,
};
use wire::workspace_create_policy_service_client::WorkspaceCreatePolicyServiceClient;
use wire::workspace_service_client::WorkspaceServiceClient;

#[derive(Clone)]
pub struct Workspaces(pub(crate) Transport);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceCreatePolicySpec {
    pub default_image: String,
    pub allowed_images: Vec<String>,
    pub default_ttl: Duration,
    pub max_ttl: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceCreatePolicy {
    pub revision: i64,
    pub spec: WorkspaceCreatePolicySpec,
}

impl TryFrom<wire::CreatePolicy> for WorkspaceCreatePolicy {
    type Error = Error;

    fn try_from(policy: wire::CreatePolicy) -> Result<Self> {
        if policy.revision <= 0 {
            return Err(Error::Protocol(
                "missing Workspace creation policy revision",
            ));
        }
        let spec = required(policy.spec, "missing Workspace creation policy spec")?;
        Ok(Self {
            revision: policy.revision,
            spec: WorkspaceCreatePolicySpec {
                default_image: spec.default_image,
                allowed_images: spec.allowed_images,
                default_ttl: decode_duration(required(
                    spec.default_ttl,
                    "missing default Workspace TTL",
                )?)?,
                max_ttl: decode_duration(required(spec.max_ttl, "missing maximum Workspace TTL")?)?,
            },
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceCreatePolicyReceipt {
    pub namespace: String,
    pub request_id: String,
    pub expected_revision: i64,
    pub policy: WorkspaceCreatePolicy,
}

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
pub struct WorkspaceInspectOptions {
    pub observe_provider: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceBinding {
    pub id: String,
    pub image: String,
    pub recorded_expires_at: Option<Timestamp>,
    /// A recorded deletion does not establish provider absence or process exit.
    pub deletion_recorded: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceInspection {
    pub workspace: WorkspaceBinding,
    /// The binding read is independent of any later provider observation.
    pub binding_read_at: Option<Timestamp>,
    pub provider_observation: WorkspaceProviderObservation,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum WorkspaceProviderObservationStatus {
    NotQueried,
    Present,
    Absent,
    Unavailable,
    #[default]
    Unknown,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkspaceProviderObservation {
    pub status: WorkspaceProviderObservationStatus,
    pub checked_at: Option<Timestamp>,
    pub provider_state: String,
    pub provider_expires_at: Option<Timestamp>,
}

impl From<wire::WorkspaceProviderObservation> for WorkspaceProviderObservation {
    fn from(value: wire::WorkspaceProviderObservation) -> Self {
        use wire::WorkspaceProviderObservationStatus as Status;

        let status = match Status::try_from(value.status) {
            Ok(Status::NotQueried) => WorkspaceProviderObservationStatus::NotQueried,
            Ok(Status::Present) => WorkspaceProviderObservationStatus::Present,
            Ok(Status::Absent) => WorkspaceProviderObservationStatus::Absent,
            Ok(Status::Unavailable) => WorkspaceProviderObservationStatus::Unavailable,
            Ok(Status::Unspecified) | Err(_) => WorkspaceProviderObservationStatus::Unknown,
        };
        Self {
            status,
            checked_at: value.checked_at.map(Into::into),
            provider_state: value.provider_state,
            provider_expires_at: value.provider_expires_at.map(Into::into),
        }
    }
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
    /// Returns `None` when the configured namespace has not set a policy.
    pub async fn get_create_policy(&self) -> Result<Option<WorkspaceCreatePolicy>> {
        let reply = self
            .0
            .call(
                None,
                wire::GetCreatePolicyRequest {
                    namespace: self.0.namespace().to_owned(),
                },
                |channel, request| async move {
                    WorkspaceCreatePolicyServiceClient::new(channel)
                        .get_create_policy(request)
                        .await
                },
            )
            .await?;
        reply.policy.map(TryInto::try_into).transpose()
    }

    /// Use expected revision zero initially. Retry an uncertain edit with
    /// the same request ID, expected revision, and spec.
    pub async fn set_create_policy(
        &self,
        request_id: &str,
        expected_revision: i64,
        spec: WorkspaceCreatePolicySpec,
    ) -> Result<WorkspaceCreatePolicyReceipt> {
        let reply = self
            .0
            .call(
                None,
                wire::SetCreatePolicyRequest {
                    namespace: self.0.namespace().to_owned(),
                    request_id: request_id.into(),
                    expected_revision: Some(expected_revision),
                    spec: Some(wire::CreatePolicySpec {
                        default_image: spec.default_image,
                        allowed_images: spec.allowed_images,
                        default_ttl: Some(encode_duration(spec.default_ttl)?),
                        max_ttl: Some(encode_duration(spec.max_ttl)?),
                    }),
                },
                |channel, request| async move {
                    WorkspaceCreatePolicyServiceClient::new(channel)
                        .set_create_policy(request)
                        .await
                },
            )
            .await?;
        Ok(WorkspaceCreatePolicyReceipt {
            namespace: reply.namespace,
            request_id: reply.request_id,
            expected_revision: reply.expected_revision,
            policy: required(reply.policy, "missing Workspace creation policy receipt")?
                .try_into()?,
        })
    }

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

    /// Reads an exact binding, including expired and deleted bindings.
    /// By default it does not query the provider.
    pub async fn inspect(
        &self,
        id: &str,
        options: WorkspaceInspectOptions,
    ) -> Result<WorkspaceInspection> {
        let reply = self
            .0
            .call(
                None,
                wire::InspectWorkspaceRequest {
                    namespace: self.0.namespace().to_owned(),
                    workspace_id: id.into(),
                    observe_provider: options.observe_provider,
                },
                |channel, request| async move {
                    WorkspaceServiceClient::new(channel)
                        .inspect_workspace(request)
                        .await
                },
            )
            .await?;
        let space = required(reply.workspace, "missing inspected Workspace")?;
        Ok(WorkspaceInspection {
            workspace: WorkspaceBinding {
                id: space.id,
                image: space.image,
                recorded_expires_at: space.recorded_expires_at.map(Into::into),
                deletion_recorded: space.deletion_recorded,
            },
            binding_read_at: reply.binding_read_at.map(Into::into),
            provider_observation: reply
                .provider_observation
                .map(Into::into)
                .unwrap_or_default(),
        })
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

#[cfg(test)]
mod tests {
    use super::{WorkspaceProviderObservation, WorkspaceProviderObservationStatus, wire};

    #[test]
    fn unmapped_observation_statuses_are_unknown() {
        for status in [
            wire::WorkspaceProviderObservationStatus::Unspecified as i32,
            77,
        ] {
            let observation =
                WorkspaceProviderObservation::from(wire::WorkspaceProviderObservation {
                    status,
                    ..Default::default()
                });
            assert_eq!(
                observation.status,
                WorkspaceProviderObservationStatus::Unknown
            );
        }
    }
}
