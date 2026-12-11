use std::time::Duration;

use crate::{
    Error, Result,
    error::required,
    types::{decode_duration, encode_duration},
    workspace::v1 as wire,
};
use wire::workspace_create_policy_service_client::WorkspaceCreatePolicyServiceClient;

use super::Workspaces;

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
}
