use crate::{
    execution::v1 as execution, gateway::v1 as gateway, inbox::v1 as inbox,
    workspace::v1 as workspace,
};
use futures_util::TryStreamExt;
use std::{error::Error, io};
use tonic::{
    Request, Status,
    metadata::AsciiMetadataValue,
    transport::{Channel, ClientTlsConfig, Endpoint},
};

pub use execution::RunPart;

/// Authenticated client. Clones share a channel; dropping the last owner releases it.
#[derive(Clone)]
pub struct Client {
    channel: Channel,
    bearer: AsciiMetadataValue,
}

type ConnectError = Box<dyn Error + Send + Sync>;
impl Client {
    /// Connect to an HTTPS URI with trusted public roots. Supply a TLS config for private roots or mTLS.
    pub async fn connect(
        uri: &str,
        token: &str,
        tls: Option<ClientTlsConfig>,
    ) -> Result<Self, ConnectError> {
        let endpoint = Endpoint::from_shared(uri.to_owned())?;
        if endpoint.uri().scheme_str() != Some("https") {
            return Err(io::Error::other("connect requires an https URI").into());
        }
        Self::open(
            endpoint
                .tls_config(tls.unwrap_or_else(|| ClientTlsConfig::new().with_enabled_roots()))?,
            token,
        )
        .await
    }
    /// Plaintext is only suitable for a trusted local endpoint.
    pub async fn connect_insecure(uri: &str, token: &str) -> Result<Self, ConnectError> {
        let endpoint = Endpoint::from_shared(uri.to_owned())?;
        if endpoint.uri().scheme_str() != Some("http") {
            return Err(io::Error::other("connect_insecure requires an http URI").into());
        }
        Self::open(endpoint, token).await
    }
    async fn open(endpoint: Endpoint, token: &str) -> Result<Self, ConnectError> {
        if token.is_empty() {
            return Err(io::Error::other("empty Agent Board token").into());
        }
        let mut bearer: AsciiMetadataValue = format!("Bearer {token}").parse()?;
        bearer.set_sensitive(true);
        Ok(Self {
            channel: endpoint.connect().await?,
            bearer,
        })
    }
    fn request<T>(&self, body: T) -> Request<T> {
        let mut r = Request::new(body);
        r.metadata_mut()
            .insert("authorization", self.bearer.clone());
        r
    }
    pub async fn invoke_capability(
        &self,
        id: &str,
        revision: &str,
        input_json: Vec<u8>,
    ) -> Result<gateway::InvokeCapabilityResponse, Status> {
        Ok(
            gateway::gateway_service_client::GatewayServiceClient::new(self.channel.clone())
                .invoke_capability(self.request(gateway::InvokeCapabilityRequest {
                    capability_id: id.into(),
                    revision: revision.into(),
                    input_json,
                }))
                .await?
                .into_inner(),
        )
    }
    pub async fn publish(
        &self,
        topic: &str,
        message_id: &str,
        payload: Vec<u8>,
    ) -> Result<(), Status> {
        inbox::inbox_service_client::InboxServiceClient::new(self.channel.clone())
            .publish(self.request(inbox::PublishRequest {
                topic: topic.into(),
                message_id: message_id.into(),
                payload,
            }))
            .await?;
        Ok(())
    }
    pub async fn subscribe(&self, topic: &str, subscription_id: &str) -> Result<(), Status> {
        inbox::inbox_service_client::InboxServiceClient::new(self.channel.clone())
            .subscribe(self.request(inbox::SubscribeRequest {
                topic: topic.into(),
                subscription_id: subscription_id.into(),
            }))
            .await?;
        Ok(())
    }
    pub async fn claim(&self, subscription_id: &str) -> Result<Option<inbox::Delivery>, Status> {
        Ok(
            inbox::inbox_service_client::InboxServiceClient::new(self.channel.clone())
                .claim(self.request(inbox::ClaimRequest {
                    subscription_id: subscription_id.into(),
                }))
                .await?
                .into_inner()
                .delivery,
        )
    }
    pub async fn ack(&self, lease: inbox::Lease) -> Result<(), Status> {
        inbox::inbox_service_client::InboxServiceClient::new(self.channel.clone())
            .ack(self.request(inbox::AckRequest { lease: Some(lease) }))
            .await?;
        Ok(())
    }
    pub async fn get_workspace(&self, id: &str) -> Result<workspace::Workspace, Status> {
        workspace::workspace_service_client::WorkspaceServiceClient::new(self.channel.clone())
            .get_workspace(self.request(workspace::GetWorkspaceRequest {
                workspace_id: id.into(),
            }))
            .await?
            .into_inner()
            .workspace
            .ok_or_else(|| Status::internal("GetWorkspace returned no workspace"))
    }
    pub async fn list_run_ids(
        &self,
        task_id: &str,
        after: &str,
        page_size: i32,
    ) -> Result<execution::ListRunIdsResponse, Status> {
        Ok(
            execution::execution_service_client::ExecutionServiceClient::new(self.channel.clone())
                .list_run_ids(self.request(execution::ListRunIdsRequest {
                    task_id: task_id.into(),
                    after_run_id: after.into(),
                    page_size,
                }))
                .await?
                .into_inner(),
        )
    }
    /// Reads one chunk at a time. Dropping the stream cancels a partial read.
    pub async fn read_run(
        &self,
        id: &str,
        part: RunPart,
    ) -> Result<impl futures_util::Stream<Item = Result<Vec<u8>, Status>> + use<>, Status> {
        let stream =
            execution::execution_service_client::ExecutionServiceClient::new(self.channel.clone())
                .read_run(self.request(execution::ReadRunRequest {
                    run_id: id.into(),
                    part: part.into(),
                }))
                .await?
                .into_inner();
        Ok(stream.map_ok(|msg| msg.data))
    }
}
