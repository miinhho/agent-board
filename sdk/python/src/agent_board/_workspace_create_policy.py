from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

from ._transport import _duration, _Role
from .workspace.v1 import create_policy_pb2 as policy_wire
from .workspace.v1.create_policy_pb2_grpc import WorkspaceCreatePolicyServiceStub


@dataclass(frozen=True)
class WorkspaceCreatePolicySpec:
    default_image: str
    allowed_images: tuple[str, ...]
    default_ttl: timedelta
    max_ttl: timedelta


@dataclass(frozen=True)
class WorkspaceCreatePolicy:
    revision: int
    spec: WorkspaceCreatePolicySpec

    @staticmethod
    def _from_wire(value: policy_wire.CreatePolicy) -> WorkspaceCreatePolicy:
        spec = value.spec
        if (
            value.revision <= 0
            or not spec.HasField("default_ttl")
            or not spec.HasField("max_ttl")
        ):
            raise RuntimeError("missing Workspace creation policy data")
        return WorkspaceCreatePolicy(
            value.revision,
            WorkspaceCreatePolicySpec(
                spec.default_image,
                tuple(spec.allowed_images),
                spec.default_ttl.ToTimedelta(),
                spec.max_ttl.ToTimedelta(),
            ),
        )


@dataclass(frozen=True)
class WorkspaceCreatePolicyReceipt:
    namespace: str
    request_id: str
    expected_revision: int
    policy: WorkspaceCreatePolicy


class _CreatePolicies:
    def __init__(self, role: _Role[WorkspaceCreatePolicyServiceStub]) -> None:
        self._role = role

    def get(self) -> WorkspaceCreatePolicy | None:
        role = self._role
        reply = role.rpc.GetCreatePolicy(
            policy_wire.GetCreatePolicyRequest(namespace=role.namespace),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return (
            WorkspaceCreatePolicy._from_wire(reply.policy)
            if reply.HasField("policy")
            else None
        )

    def set(
        self, request_id: str, expected_revision: int, spec: WorkspaceCreatePolicySpec
    ) -> WorkspaceCreatePolicyReceipt:
        role = self._role
        reply = role.rpc.SetCreatePolicy(
            policy_wire.SetCreatePolicyRequest(
                namespace=role.namespace,
                request_id=request_id,
                expected_revision=expected_revision,
                spec=policy_wire.CreatePolicySpec(
                    default_image=spec.default_image,
                    allowed_images=spec.allowed_images,
                    default_ttl=_duration(spec.default_ttl),
                    max_ttl=_duration(spec.max_ttl),
                ),
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return WorkspaceCreatePolicyReceipt(
            reply.namespace,
            reply.request_id,
            reply.expected_revision,
            WorkspaceCreatePolicy._from_wire(reply.policy),
        )
