use std::fmt;

use crate::{Error, Result, Timestamp, error::required, inbox::v1 as wire, transport::Transport};
use wire::inbox_service_client::InboxServiceClient;

#[derive(Clone)]
pub struct Inbox(pub(crate) Transport);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publisher {
    pub subject_id: String,
    pub kind: String,
}

/// A claimed message. The original lease is private and is sent unchanged on settlement.
/// Dropping a delivery neither acknowledges nor rejects it.
pub struct Delivery {
    pub message_id: String,
    pub publisher: Publisher,
    pub payload: Vec<u8>,
    inbox: Inbox,
    lease: wire::Lease,
}

impl fmt::Debug for Delivery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Delivery")
            .field("message_id", &self.message_id)
            .field("publisher", &self.publisher)
            .field("payload", &self.payload)
            .field("delivery_id", &self.delivery_id())
            .field("expires_at", &self.expires_at())
            .finish_non_exhaustive()
    }
}

impl Delivery {
    pub fn namespace(&self) -> &str {
        &self.lease.namespace
    }

    pub fn delivery_id(&self) -> &str {
        &self.lease.delivery_id
    }

    pub fn subscription_id(&self) -> &str {
        &self.lease.subscription_id
    }

    pub fn expires_at(&self) -> Option<Timestamp> {
        self.lease.expires_at.map(Into::into)
    }

    pub async fn ack(&self) -> Result<()> {
        self.inbox.0.call(None, wire::AckRequest { namespace: self.lease.namespace.clone(), lease: Some(self.lease.clone()) }, |channel, request| async move {
            InboxServiceClient::new(channel).ack(request).await
        }).await?;
        Ok(())
    }

    pub async fn reject(&self, reason: &str) -> Result<()> {
        self.inbox.0.call(None, wire::RejectRequest { namespace: self.lease.namespace.clone(), lease: Some(self.lease.clone()), reason: reason.into() }, |channel, request| async move {
            InboxServiceClient::new(channel).reject(request).await
        }).await?;
        Ok(())
    }
}

impl Inbox {
    pub async fn publish(&self, topic: &str, message_id: &str, payload: Vec<u8>) -> Result<()> {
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
            .await?;
        Ok(())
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

    pub async fn claim(&self, subscription_id: &str) -> Result<Option<Delivery>> {
        self.0.call(None, wire::ClaimRequest { namespace: self.0.namespace().to_owned(), subscription_id: subscription_id.into() }, |channel, request| async move {
            InboxServiceClient::new(channel).claim(request).await
        }).await?.delivery.map(|delivery| {
            let lease = required(delivery.lease, "missing Inbox delivery lease")?;
            if lease.namespace != self.0.namespace() {
                return Err(Error::Protocol("Inbox returned a lease in a different namespace"));
            }
            Ok(Delivery {
                message_id: delivery.message_id,
                publisher: Publisher {
                    subject_id: delivery.publisher_subject_id,
                    kind: delivery.publisher_kind,
                },
                payload: delivery.payload,
                lease,
                inbox: self.clone(),
            })
        }).transpose()
    }
}
