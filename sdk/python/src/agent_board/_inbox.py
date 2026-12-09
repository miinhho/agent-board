from __future__ import annotations

from dataclasses import dataclass, field

from ._transport import Instant, _instant, _Role
from .inbox.v1 import inbox_pb2 as wire
from .inbox.v1.inbox_pb2_grpc import InboxServiceStub


@dataclass(frozen=True)
class Lease:
    namespace: str
    subscription_id: str
    delivery_id: str
    expires_at: Instant | None


@dataclass(frozen=True)
class Delivery:
    lease: Lease
    message_id: str
    publisher_subject_id: str
    publisher_kind: str
    payload: bytes
    _role: _Role[InboxServiceStub] = field(repr=False, compare=False)
    _lease: wire.Lease = field(repr=False, compare=False)

    def ack(self) -> None:
        """Acknowledge this exact delivery lease."""
        role = self._role
        role.rpc.Ack(
            wire.AckRequest(namespace=self._lease.namespace, lease=self._lease),
            metadata=role.metadata,
            timeout=role.timeout,
        )

    def reject(self, reason: str) -> None:
        """Reject this exact delivery lease."""
        role = self._role
        role.rpc.Reject(
            wire.RejectRequest(
                namespace=self._lease.namespace, lease=self._lease, reason=reason
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )


class Inbox:
    def __init__(self, role: _Role[InboxServiceStub]) -> None:
        self._role = role

    def publish(self, topic: str, message_id: str, payload: bytes) -> None:
        role = self._role
        role.rpc.Publish(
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

    def claim(self, subscription_id: str) -> Delivery | None:
        role = self._role
        reply = role.rpc.Claim(
            wire.ClaimRequest(
                namespace=self._role.namespace, subscription_id=subscription_id
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        if not reply.HasField("delivery"):
            return None
        value = reply.delivery
        if not value.HasField("lease"):
            raise RuntimeError("Claim returned a delivery without a lease")
        lease = value.lease
        if lease.namespace != role.namespace:
            raise RuntimeError("Inbox returned a lease in a different namespace")
        return Delivery(
            Lease(
                lease.namespace,
                lease.subscription_id,
                lease.delivery_id,
                _instant(lease.expires_at) if lease.HasField("expires_at") else None,
            ),
            value.message_id,
            value.publisher_subject_id,
            value.publisher_kind,
            value.payload,
            role,
            lease,
        )
