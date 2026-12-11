mod delivery;
mod inspection;
mod publishing;

use crate::transport::Transport;

pub use delivery::{Delivery, Publisher};
pub use inspection::{
    DeliveryDetail, DeliveryPage, DeliveryState, DeliverySummary, PublicationDeliveryPage,
    PublicationDeliverySummary, SearchDeliveriesOptions, SearchSubscriptionsOptions,
    SubscriptionPage, SubscriptionSummary, SubscriptionWorkloadPage,
};
pub use publishing::{PublicationReceipt, SubscriptionReceipt};

#[derive(Clone)]
pub struct Inbox(pub(crate) Transport);
