from __future__ import annotations

from .._transport import _Role
from ..execution.v1 import workload_assignment_pb2 as assignment_wire
from ..execution.v1.workload_assignment_pb2_grpc import (
    ExecutionWorkloadAssignmentServiceStub,
)


class _Assignments:
    def __init__(self, role: _Role[ExecutionWorkloadAssignmentServiceStub]) -> None:
        self._role = role

    def get(self, owner_id: str) -> assignment_wire.WorkloadAssignment:
        role = self._role
        reply = role.rpc.GetWorkloadAssignment(
            assignment_wire.GetWorkloadAssignmentRequest(
                namespace=role.namespace, owner_id=owner_id
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        if not reply.HasField("assignment"):
            raise ValueError("missing workload assignment")
        return reply.assignment

    def set(
        self,
        owner_id: str,
        workload_id: str,
        *,
        request_id: str,
        expected_revision: int,
    ) -> assignment_wire.WorkloadAssignmentReceipt:
        role = self._role
        reply = role.rpc.SetWorkloadAssignment(
            assignment_wire.SetWorkloadAssignmentRequest(
                namespace=role.namespace,
                owner_id=owner_id,
                workload_id=workload_id,
                request_id=request_id,
                expected_revision=expected_revision,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return _assignment_receipt(reply.receipt)

    def clear(
        self, owner_id: str, *, request_id: str, expected_revision: int
    ) -> assignment_wire.WorkloadAssignmentReceipt:
        role = self._role
        reply = role.rpc.ClearWorkloadAssignment(
            assignment_wire.ClearWorkloadAssignmentRequest(
                namespace=role.namespace,
                owner_id=owner_id,
                request_id=request_id,
                expected_revision=expected_revision,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return _assignment_receipt(reply.receipt)


def _assignment_receipt(
    receipt: assignment_wire.WorkloadAssignmentReceipt,
) -> assignment_wire.WorkloadAssignmentReceipt:
    if not receipt.HasField("assignment"):
        raise ValueError("missing workload assignment receipt")
    return receipt
