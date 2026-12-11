use crate::{Result, execution::v1 as wire, transport::Transport};
use wire::execution_service_client::ExecutionServiceClient;

use super::Execution;

impl Execution {
    /// Binds program operations to this Run and active Attempt. Configure this Execution facet
    /// with the verified owner/user credential supplied by the launcher, not a workload token.
    pub fn worker(&self, run_id: impl Into<String>, attempt_id: impl Into<String>) -> Worker {
        Worker {
            transport: self.0.clone(),
            run_id: run_id.into(),
            attempt_id: attempt_id.into(),
        }
    }
}

#[derive(Clone)]
pub struct Worker {
    transport: Transport,
    run_id: String,
    attempt_id: String,
}

impl Worker {
    pub async fn checkpoint(&self, checkpoint: Vec<u8>) -> Result<()> {
        self.transport
            .call(
                None,
                wire::SaveCheckpointRequest {
                    namespace: self.transport.namespace().to_owned(),
                    run_id: self.run_id.clone(),
                    attempt_id: self.attempt_id.clone(),
                    checkpoint,
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel)
                        .save_checkpoint(request)
                        .await
                },
            )
            .await?;
        Ok(())
    }

    pub async fn prepare_wait(&self, key: &str) -> Result<()> {
        self.transport
            .call(
                None,
                wire::PrepareWaitRequest {
                    namespace: self.transport.namespace().to_owned(),
                    run_id: self.run_id.clone(),
                    attempt_id: self.attempt_id.clone(),
                    key: key.into(),
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel)
                        .prepare_wait(request)
                        .await
                },
            )
            .await?;
        Ok(())
    }

    pub async fn park(&self, key: &str) -> Result<()> {
        self.transport
            .call(
                None,
                wire::ParkAttemptRequest {
                    namespace: self.transport.namespace().to_owned(),
                    run_id: self.run_id.clone(),
                    attempt_id: self.attempt_id.clone(),
                    key: key.into(),
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel)
                        .park_attempt(request)
                        .await
                },
            )
            .await?;
        Ok(())
    }
}
