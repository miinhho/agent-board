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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionSummary {
    pub subscription_id: String,
    pub topic: String,
    pub workload_id: String,
    pub topic_omitted: bool,
    pub workload_id_omitted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionWorkloadPage {
    pub workload_ids: Vec<String>,
    pub next_page_token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionPage {
    pub subscriptions: Vec<SubscriptionSummary>,
    pub next_after_subscription_id: Option<String>,
}

/// Nonempty filters are matched exactly before pagination.
#[derive(Debug, Clone, Copy, Default)]
pub struct SearchSubscriptionsOptions<'a> {
    pub subscription_id: Option<&'a str>,
    pub topic: Option<&'a str>,
    pub after_subscription_id: Option<&'a str>,
    pub page_size: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliverySummary {
    pub delivery_id: String,
    pub message_id: String,
    pub publisher_subject_id: String,
    pub publisher_kind: String,
    pub state: String,
    pub message_id_omitted: bool,
    pub publisher_subject_id_omitted: bool,
}

impl From<wire::DeliverySummary> for DeliverySummary {
    fn from(value: wire::DeliverySummary) -> Self {
        Self {
            delivery_id: value.delivery_id,
            message_id: value.message_id,
            publisher_subject_id: value.publisher_subject_id,
            publisher_kind: value.publisher_kind,
            state: value.state,
            message_id_omitted: value.message_id_omitted,
            publisher_subject_id_omitted: value.publisher_subject_id_omitted,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryPage {
    pub deliveries: Vec<DeliverySummary>,
    pub next_after_delivery_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicationReceipt {
    pub message_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionReceipt {
    pub subscription_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicationDeliverySummary {
    pub delivery_id: String,
    pub subscription_id: String,
    pub state: String,
    pub subscription_id_omitted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicationDeliveryPage {
    pub deliveries: Vec<PublicationDeliverySummary>,
    pub next_after_delivery_id: Option<String>,
}

/// The stored outcome, not the delivery's lease status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryState {
    Pending,
    Acked,
    Rejected,
}

impl DeliveryState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Acked => "acked",
            Self::Rejected => "rejected",
        }
    }
}

/// Nonempty filters are matched exactly within the selected subscription before pagination.
#[derive(Debug, Clone, Copy, Default)]
pub struct SearchDeliveriesOptions<'a> {
    pub message_id: Option<&'a str>,
    pub state: Option<DeliveryState>,
    pub after_delivery_id: Option<&'a str>,
    pub page_size: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryDetail {
    pub delivery: DeliverySummary,
    pub payload_preview: Vec<u8>,
    pub payload_truncated: bool,
    pub rejection_reason: String,
    pub rejection_reason_omitted: bool,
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

    /// Requires an Access-backed namespace operator.
    pub async fn list_subscription_workloads(
        &self,
        page_token: Option<&str>,
        page_size: i32,
    ) -> Result<SubscriptionWorkloadPage> {
        let reply = self
            .0
            .call(
                None,
                wire::ListSubscriptionWorkloadsRequest {
                    namespace: self.0.namespace().to_owned(),
                    page_token: page_token.unwrap_or_default().into(),
                    page_size,
                },
                |channel, request| async move {
                    InboxServiceClient::new(channel)
                        .list_subscription_workloads(request)
                        .await
                },
            )
            .await?;
        let next_page_token = (!reply.next_page_token.is_empty()).then_some(reply.next_page_token);
        Ok(SubscriptionWorkloadPage {
            workload_ids: reply.workload_ids,
            next_page_token,
        })
    }

    pub async fn list_subscriptions(
        &self,
        after_subscription_id: Option<&str>,
        page_size: i32,
    ) -> Result<SubscriptionPage> {
        let reply = self
            .0
            .call(
                None,
                wire::ListSubscriptionsRequest {
                    namespace: self.0.namespace().to_owned(),
                    after_subscription_id: after_subscription_id.unwrap_or_default().into(),
                    page_size,
                },
                |channel, request| async move {
                    InboxServiceClient::new(channel)
                        .list_subscriptions(request)
                        .await
                },
            )
            .await?;
        Ok(Self::subscription_page(
            reply.subscriptions,
            reply.next_after_subscription_id,
        ))
    }

    pub async fn search_subscriptions(
        &self,
        options: SearchSubscriptionsOptions<'_>,
    ) -> Result<SubscriptionPage> {
        let reply = self
            .0
            .call(
                None,
                wire::SearchSubscriptionsRequest {
                    namespace: self.0.namespace().to_owned(),
                    after_subscription_id: options.after_subscription_id.unwrap_or_default().into(),
                    page_size: options.page_size,
                    subscription_id: options.subscription_id.unwrap_or_default().into(),
                    topic: options.topic.unwrap_or_default().into(),
                },
                |channel, request| async move {
                    InboxServiceClient::new(channel)
                        .search_subscriptions(request)
                        .await
                },
            )
            .await?;
        Ok(Self::subscription_page(
            reply.subscriptions,
            reply.next_after_subscription_id,
        ))
    }

    fn subscription_page(items: Vec<wire::SubscriptionSummary>, next: String) -> SubscriptionPage {
        SubscriptionPage {
            subscriptions: items
                .into_iter()
                .map(|sub| SubscriptionSummary {
                    subscription_id: sub.subscription_id,
                    topic: sub.topic,
                    workload_id: sub.workload_id,
                    topic_omitted: sub.topic_omitted,
                    workload_id_omitted: sub.workload_id_omitted,
                })
                .collect(),
            next_after_subscription_id: (!next.is_empty()).then_some(next),
        }
    }

    pub async fn list_deliveries(
        &self,
        subscription_id: &str,
        after_delivery_id: Option<&str>,
        page_size: i32,
    ) -> Result<DeliveryPage> {
        let reply = self
            .0
            .call(
                None,
                wire::ListDeliveriesRequest {
                    namespace: self.0.namespace().to_owned(),
                    subscription_id: subscription_id.into(),
                    after_delivery_id: after_delivery_id.unwrap_or_default().into(),
                    page_size,
                },
                |channel, request| async move {
                    InboxServiceClient::new(channel)
                        .list_deliveries(request)
                        .await
                },
            )
            .await?;
        Ok(Self::delivery_page(
            reply.deliveries,
            reply.next_after_delivery_id,
        ))
    }

    pub async fn search_deliveries(
        &self,
        subscription_id: &str,
        options: SearchDeliveriesOptions<'_>,
    ) -> Result<DeliveryPage> {
        let reply = self
            .0
            .call(
                None,
                wire::SearchDeliveriesRequest {
                    namespace: self.0.namespace().to_owned(),
                    subscription_id: subscription_id.into(),
                    after_delivery_id: options.after_delivery_id.unwrap_or_default().into(),
                    page_size: options.page_size,
                    message_id: options.message_id.unwrap_or_default().into(),
                    state: options
                        .state
                        .map(DeliveryState::as_str)
                        .unwrap_or_default()
                        .into(),
                },
                |channel, request| async move {
                    InboxServiceClient::new(channel)
                        .search_deliveries(request)
                        .await
                },
            )
            .await?;
        Ok(Self::delivery_page(
            reply.deliveries,
            reply.next_after_delivery_id,
        ))
    }

    /// Lists actual recipient deliveries with namespace operator access.
    pub async fn list_publication_deliveries(
        &self,
        message_id: &str,
        after_delivery_id: Option<&str>,
        page_size: i32,
    ) -> Result<PublicationDeliveryPage> {
        let reply = self
            .0
            .call(
                None,
                wire::ListPublicationDeliveriesRequest {
                    namespace: self.0.namespace().to_owned(),
                    message_id: message_id.into(),
                    after_delivery_id: after_delivery_id.unwrap_or_default().into(),
                    page_size,
                },
                |channel, request| async move {
                    InboxServiceClient::new(channel)
                        .list_publication_deliveries(request)
                        .await
                },
            )
            .await?;
        let next = reply.next_after_delivery_id;
        Ok(PublicationDeliveryPage {
            deliveries: reply
                .deliveries
                .into_iter()
                .map(|item| PublicationDeliverySummary {
                    delivery_id: item.delivery_id,
                    subscription_id: item.subscription_id,
                    state: item.state,
                    subscription_id_omitted: item.subscription_id_omitted,
                })
                .collect(),
            next_after_delivery_id: (!next.is_empty()).then_some(next),
        })
    }

    fn delivery_page(items: Vec<wire::DeliverySummary>, next: String) -> DeliveryPage {
        DeliveryPage {
            deliveries: items.into_iter().map(Into::into).collect(),
            next_after_delivery_id: (!next.is_empty()).then_some(next),
        }
    }

    pub async fn get_delivery(
        &self,
        subscription_id: &str,
        delivery_id: &str,
    ) -> Result<DeliveryDetail> {
        let reply = self
            .0
            .call(
                None,
                wire::GetDeliveryRequest {
                    namespace: self.0.namespace().to_owned(),
                    subscription_id: subscription_id.into(),
                    delivery_id: delivery_id.into(),
                },
                |channel, request| async move {
                    InboxServiceClient::new(channel).get_delivery(request).await
                },
            )
            .await?;
        Ok(DeliveryDetail {
            delivery: required(reply.delivery, "missing Inbox delivery summary")?.into(),
            payload_preview: reply.payload_preview,
            payload_truncated: reply.payload_truncated,
            rejection_reason: reply.rejection_reason,
            rejection_reason_omitted: reply.rejection_reason_omitted,
        })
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
