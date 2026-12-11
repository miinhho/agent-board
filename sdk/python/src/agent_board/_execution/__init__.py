from __future__ import annotations

from .._transport import _Role
from ..execution.v1 import workload_assignment_pb2 as assignment_wire
from ..execution.v1.execution_pb2_grpc import ExecutionServiceStub
from ..execution.v1.workload_assignment_pb2_grpc import (
    ExecutionWorkloadAssignmentServiceStub,
)
from .assignment import _Assignments
from .runs import Runs
from .tasks import Tasks
from .worker import Worker


class Execution:
    def __init__(
        self,
        role: _Role[ExecutionServiceStub],
        assignments: _Role[ExecutionWorkloadAssignmentServiceStub],
    ) -> None:
        self._role = role
        self._assignments = _Assignments(assignments)
        self.tasks = Tasks(role)
        self.runs = Runs(role)

    def get_workload_assignment(
        self, owner_id: str
    ) -> assignment_wire.WorkloadAssignment:
        return self._assignments.get(owner_id)

    def set_workload_assignment(
        self,
        owner_id: str,
        workload_id: str,
        *,
        request_id: str,
        expected_revision: int,
    ) -> assignment_wire.WorkloadAssignmentReceipt:
        return self._assignments.set(
            owner_id,
            workload_id,
            request_id=request_id,
            expected_revision=expected_revision,
        )

    def clear_workload_assignment(
        self, owner_id: str, *, request_id: str, expected_revision: int
    ) -> assignment_wire.WorkloadAssignmentReceipt:
        return self._assignments.clear(
            owner_id, request_id=request_id, expected_revision=expected_revision
        )

    def worker(self, run_id: str, attempt_id: str, *, token: str) -> Worker:
        """Bind program calls to the active attempt and its supplied owner credential."""
        return Worker(self._role.with_token(token), run_id, attempt_id)
