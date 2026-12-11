use crate::{Result, error::required, inbox::v1 as wire};
use wire::inbox_service_client::InboxServiceClient;

use super::Inbox;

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

impl Inbox {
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
}
