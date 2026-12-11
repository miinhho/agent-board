from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from ._transport import _Role
from .inbox.v1 import inbox_pb2 as wire
from .inbox.v1.inbox_pb2_grpc import InboxServiceStub

DeliveryState = Literal["pending", "acked", "rejected"]


@dataclass(frozen=True)
class SubscriptionSummary:
    subscription_id: str
    topic: str
    workload_id: str
    topic_omitted: bool
    workload_id_omitted: bool


@dataclass(frozen=True)
class SubscriptionPage:
    subscriptions: tuple[SubscriptionSummary, ...]
    next_after_subscription_id: str


@dataclass(frozen=True)
class DeliverySummary:
    delivery_id: str
    message_id: str
    publisher_subject_id: str
    publisher_kind: str
    state: str
    message_id_omitted: bool
    publisher_subject_id_omitted: bool

    @staticmethod
    def _from_wire(value: wire.DeliverySummary) -> DeliverySummary:
        return DeliverySummary(
            value.delivery_id,
            value.message_id,
            value.publisher_subject_id,
            value.publisher_kind,
            value.state,
            value.message_id_omitted,
            value.publisher_subject_id_omitted,
        )


@dataclass(frozen=True)
class DeliveryPage:
    deliveries: tuple[DeliverySummary, ...]
    next_after_delivery_id: str


@dataclass(frozen=True)
class PublicationDeliverySummary:
    delivery_id: str
    subscription_id: str
    state: str
    subscription_id_omitted: bool


@dataclass(frozen=True)
class PublicationDeliveryPage:
    deliveries: tuple[PublicationDeliverySummary, ...]
    next_after_delivery_id: str


@dataclass(frozen=True)
class DeliveryDetail:
    delivery: DeliverySummary
    payload_preview: bytes
    payload_truncated: bool
    rejection_reason: str
    rejection_reason_omitted: bool


class _InboxInspection:
    _role: _Role[InboxServiceStub]

    def list_subscriptions(
        self, *, after_subscription_id: str = "", page_size: int = 0
    ) -> SubscriptionPage:
        role = self._role
        reply = role.rpc.ListSubscriptions(
            wire.ListSubscriptionsRequest(
                namespace=role.namespace,
                after_subscription_id=after_subscription_id,
                page_size=page_size,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return self._subscription_page(reply)

    def search_subscriptions(
        self,
        *,
        subscription_id: str = "",
        topic: str = "",
        after_subscription_id: str = "",
        page_size: int = 0,
    ) -> SubscriptionPage:
        """Match nonempty filters exactly before paging within this namespace."""
        role = self._role
        reply = role.rpc.SearchSubscriptions(
            wire.SearchSubscriptionsRequest(
                namespace=role.namespace,
                subscription_id=subscription_id,
                topic=topic,
                after_subscription_id=after_subscription_id,
                page_size=page_size,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return self._subscription_page(reply)

    @staticmethod
    def _subscription_page(
        reply: wire.ListSubscriptionsResponse | wire.SearchSubscriptionsResponse,
    ) -> SubscriptionPage:
        return SubscriptionPage(
            tuple(
                SubscriptionSummary(
                    sub.subscription_id,
                    sub.topic,
                    sub.workload_id,
                    sub.topic_omitted,
                    sub.workload_id_omitted,
                )
                for sub in reply.subscriptions
            ),
            reply.next_after_subscription_id,
        )

    def list_deliveries(
        self, subscription_id: str, *, after_delivery_id: str = "", page_size: int = 0
    ) -> DeliveryPage:
        role = self._role
        reply = role.rpc.ListDeliveries(
            wire.ListDeliveriesRequest(
                namespace=role.namespace,
                subscription_id=subscription_id,
                after_delivery_id=after_delivery_id,
                page_size=page_size,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return self._delivery_page(reply)

    def search_deliveries(
        self,
        subscription_id: str,
        *,
        message_id: str = "",
        state: DeliveryState | None = None,
        after_delivery_id: str = "",
        page_size: int = 0,
    ) -> DeliveryPage:
        """Match exact message IDs and stored outcomes before paging."""
        role = self._role
        reply = role.rpc.SearchDeliveries(
            wire.SearchDeliveriesRequest(
                namespace=role.namespace,
                subscription_id=subscription_id,
                message_id=message_id,
                state=state or "",
                after_delivery_id=after_delivery_id,
                page_size=page_size,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return self._delivery_page(reply)

    def list_publication_deliveries(
        self, message_id: str, *, after_delivery_id: str = "", page_size: int = 0
    ) -> PublicationDeliveryPage:
        """List actual recipient deliveries with namespace operator access."""
        role = self._role
        reply = role.rpc.ListPublicationDeliveries(
            wire.ListPublicationDeliveriesRequest(
                namespace=role.namespace,
                message_id=message_id,
                after_delivery_id=after_delivery_id,
                page_size=page_size,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return PublicationDeliveryPage(
            tuple(
                PublicationDeliverySummary(
                    row.delivery_id,
                    row.subscription_id,
                    row.state,
                    row.subscription_id_omitted,
                )
                for row in reply.deliveries
            ),
            reply.next_after_delivery_id,
        )

    @staticmethod
    def _delivery_page(
        reply: wire.ListDeliveriesResponse | wire.SearchDeliveriesResponse,
    ) -> DeliveryPage:
        return DeliveryPage(
            tuple(DeliverySummary._from_wire(item) for item in reply.deliveries),
            reply.next_after_delivery_id,
        )

    def get_delivery(self, subscription_id: str, delivery_id: str) -> DeliveryDetail:
        role = self._role
        reply = role.rpc.GetDelivery(
            wire.GetDeliveryRequest(
                namespace=role.namespace,
                subscription_id=subscription_id,
                delivery_id=delivery_id,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        if not reply.HasField("delivery"):
            raise RuntimeError("Inbox response omitted the delivery summary")
        return DeliveryDetail(
            DeliverySummary._from_wire(reply.delivery),
            reply.payload_preview,
            reply.payload_truncated,
            reply.rejection_reason,
            reply.rejection_reason_omitted,
        )
