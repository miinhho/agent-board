from __future__ import annotations

from dataclasses import dataclass

from ._inbox_inspection import _InboxInspection
from ._inbox_leases import _InboxLeases
from ._transport import _Role
from .inbox.v1 import inbox_pb2 as wire
from .inbox.v1.inbox_pb2_grpc import InboxServiceStub


@dataclass(frozen=True)
class SubscriptionWorkloadPage:
    workload_ids: tuple[str, ...]
    next_page_token: str


@dataclass(frozen=True)
class PublicationReceipt:
    message_id: str


@dataclass(frozen=True)
class SubscriptionReceipt:
    subscription_id: str


class Inbox(_InboxInspection, _InboxLeases):
    def __init__(self, role: _Role[InboxServiceStub]) -> None:
        self._role = role

    def publish(self, topic: str, message_id: str, payload: bytes) -> None:
        self._publish(topic, message_id, payload)

    def publish_with_receipt(
        self, topic: str, message_id: str, payload: bytes
    ) -> PublicationReceipt:
        """Return durable acceptance, not a delivery or processing result."""
        reply = self._publish(topic, message_id, payload)
        if not reply.HasField("receipt"):
            raise RuntimeError("Inbox response omitted the publication receipt")
        return PublicationReceipt(reply.receipt.message_id)

    def _publish(
        self, topic: str, message_id: str, payload: bytes
    ) -> wire.PublishResponse:
        role = self._role
        return role.rpc.Publish(
            wire.PublishRequest(
                namespace=self._role.namespace,
                topic=topic,
                message_id=message_id,
                payload=payload,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )

    def subscribe(self, topic: str, subscription_id: str) -> None:
        role = self._role
        role.rpc.Subscribe(
            wire.SubscribeRequest(
                namespace=self._role.namespace,
                topic=topic,
                subscription_id=subscription_id,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )

    def register_subscription(
        self, topic: str, subscription_id: str, workload_id: str
    ) -> None:
        self._register_subscription(topic, subscription_id, workload_id)

    def register_subscription_with_receipt(
        self, topic: str, subscription_id: str, workload_id: str
    ) -> SubscriptionReceipt:
        reply = self._register_subscription(topic, subscription_id, workload_id)
        if not reply.HasField("receipt"):
            raise RuntimeError("Inbox response omitted the subscription receipt")
        return SubscriptionReceipt(reply.receipt.subscription_id)

    def _register_subscription(
        self, topic: str, subscription_id: str, workload_id: str
    ) -> wire.RegisterSubscriptionResponse:
        role = self._role
        return role.rpc.RegisterSubscription(
            wire.RegisterSubscriptionRequest(
                namespace=role.namespace,
                topic=topic,
                subscription_id=subscription_id,
                workload_id=workload_id,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )

    def list_subscription_workloads(
        self, *, page_token: str = "", page_size: int = 0
    ) -> SubscriptionWorkloadPage:
        """List current enabled workloads as an Access-backed namespace operator."""
        role = self._role
        reply = role.rpc.ListSubscriptionWorkloads(
            wire.ListSubscriptionWorkloadsRequest(
                namespace=role.namespace, page_token=page_token, page_size=page_size
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return SubscriptionWorkloadPage(
            tuple(reply.workload_ids), reply.next_page_token
        )
