from __future__ import annotations

from .._transport import _Role
from ..execution.v1 import execution_pb2 as wire
from ..execution.v1.execution_pb2_grpc import ExecutionServiceStub


class Worker:
    def __init__(
        self, role: _Role[ExecutionServiceStub], run_id: str, attempt_id: str
    ) -> None:
        self._role = role
        self._run_id = run_id
        self._attempt_id = attempt_id

    def checkpoint(self, data: bytes) -> None:
        role = self._role
        role.rpc.SaveCheckpoint(
            wire.SaveCheckpointRequest(
                namespace=self._role.namespace,
                run_id=self._run_id,
                attempt_id=self._attempt_id,
                checkpoint=data,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )

    def prepare_wait(self, key: str) -> None:
        role = self._role
        role.rpc.PrepareWait(
            wire.PrepareWaitRequest(
                namespace=self._role.namespace,
                run_id=self._run_id,
                attempt_id=self._attempt_id,
                key=key,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )

    def park(self, key: str) -> None:
        role = self._role
        role.rpc.ParkAttempt(
            wire.ParkAttemptRequest(
                namespace=self._role.namespace,
                run_id=self._run_id,
                attempt_id=self._attempt_id,
                key=key,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
