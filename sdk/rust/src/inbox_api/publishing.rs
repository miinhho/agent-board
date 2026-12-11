use crate::{Result, error::required, inbox::v1 as wire};
use wire::inbox_service_client::InboxServiceClient;

use super::Inbox;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicationReceipt {
    pub message_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionReceipt {
    pub subscription_id: String,
}

impl Inbox {
    pub async fn publish(&self, topic: &str, message_id: &str, payload: Vec<u8>) -> Result<()> {
        self.publish_rpc(topic, message_id, payload).await?;
        Ok(())
    }

    /// Returns durable acceptance, not a delivery or processing result.
    pub async fn publish_with_receipt(
        &self,
        topic: &str,
        message_id: &str,
        payload: Vec<u8>,
    ) -> Result<PublicationReceipt> {
        let reply = self.publish_rpc(topic, message_id, payload).await?;
        let receipt = required(reply.receipt, "missing Inbox publication receipt")?;
        Ok(PublicationReceipt {
            message_id: receipt.message_id,
        })
    }

    async fn publish_rpc(
        &self,
        topic: &str,
        message_id: &str,
        payload: Vec<u8>,
    ) -> Result<wire::PublishResponse> {
        self.0
            .call(
                None,
                wire::PublishRequest {
                    namespace: self.0.namespace().to_owned(),
                    topic: topic.into(),
                    message_id: message_id.into(),
                    payload,
                },
                |channel, request| async move {
                    InboxServiceClient::new(channel).publish(request).await
                },
            )
            .await
    }

    pub async fn subscribe(&self, topic: &str, subscription_id: &str) -> Result<()> {
        self.0
            .call(
                None,
                wire::SubscribeRequest {
                    namespace: self.0.namespace().to_owned(),
                    topic: topic.into(),
                    subscription_id: subscription_id.into(),
                },
                |channel, request| async move {
                    InboxServiceClient::new(channel).subscribe(request).await
                },
            )
            .await?;
        Ok(())
    }

    pub async fn register_subscription(
        &self,
        topic: &str,
        subscription_id: &str,
        workload_id: &str,
    ) -> Result<()> {
        self.register_subscription_rpc(topic, subscription_id, workload_id)
            .await?;
        Ok(())
    }

    pub async fn register_subscription_with_receipt(
        &self,
        topic: &str,
        subscription_id: &str,
        workload_id: &str,
    ) -> Result<SubscriptionReceipt> {
        let reply = self
            .register_subscription_rpc(topic, subscription_id, workload_id)
            .await?;
        let receipt = required(reply.receipt, "missing Inbox subscription receipt")?;
        Ok(SubscriptionReceipt {
            subscription_id: receipt.subscription_id,
        })
    }

    async fn register_subscription_rpc(
        &self,
        topic: &str,
        subscription_id: &str,
        workload_id: &str,
    ) -> Result<wire::RegisterSubscriptionResponse> {
        self.0
            .call(
                None,
                wire::RegisterSubscriptionRequest {
                    namespace: self.0.namespace().to_owned(),
                    topic: topic.into(),
                    subscription_id: subscription_id.into(),
                    workload_id: workload_id.into(),
                },
                |channel, request| async move {
                    InboxServiceClient::new(channel)
                        .register_subscription(request)
                        .await
                },
            )
            .await
    }
}
