from __future__ import annotations

import math
import time
from collections.abc import Iterator
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from enum import IntEnum
from io import BytesIO

import grpc

from .._transport import Instant, _instant, _Role
from ..execution.v1 import execution_pb2 as wire
from ..execution.v1.execution_pb2_grpc import ExecutionServiceStub
from .tasks import TaskListItem


@dataclass(frozen=True)
class Run:
    id: str
    task_id: str
    state: str
    input: bytes
    checkpoint: bytes
    signal_payload: bytes
    wait_key: str
    active_attempt_id: str
    deadline: Instant | None
    finished_at: Instant | None
    exit_code: int | None
    command_stop: str

    @property
    def terminal(self) -> bool:
        return self.state in {"succeeded", "failed", "canceled", "deadline_exceeded"}

    @staticmethod
    def _from_wire(value: wire.Run) -> Run:
        if not value.id:
            raise RuntimeError("Execution returned no Run ID")
        return Run(
            value.id,
            value.task_id,
            value.state,
            value.input,
            value.checkpoint,
            value.signal_payload,
            value.wait_key,
            value.active_attempt_id,
            _instant(value.deadline) if value.HasField("deadline") else None,
            _instant(value.finished_at) if value.HasField("finished_at") else None,
            value.exit_code if value.HasField("exit_code") else None,
            value.command_stop,
        )


@dataclass(frozen=True)
class RunSummary:
    id: str
    task_id: str
    state: str
    created_at: Instant | None
    deadline: Instant | None
    finished_at: Instant | None
    exit_code: int | None
    command_stop: str
    has_checkpoint: bool
    wait_key: str
    wait_key_omitted: bool

    @staticmethod
    def _from_wire(value: wire.RunSummary) -> RunSummary:
        if not value.id:
            raise RuntimeError("Execution returned no Run ID")
        return RunSummary(
            value.id,
            value.task_id,
            value.state,
            _instant(value.created_at) if value.HasField("created_at") else None,
            _instant(value.deadline) if value.HasField("deadline") else None,
            _instant(value.finished_at) if value.HasField("finished_at") else None,
            value.exit_code if value.HasField("exit_code") else None,
            value.command_stop,
            value.has_checkpoint,
            value.wait_key,
            value.wait_key_omitted,
        )


@dataclass(frozen=True)
class RunSummaryPage:
    runs: tuple[RunSummary, ...]
    next_page_token: str
    parents: tuple[TaskListItem, ...] = ()


class AttemptReason(IntEnum):
    UNSPECIFIED = wire.ATTEMPT_REASON_UNSPECIFIED
    NONZERO_EXIT = wire.ATTEMPT_REASON_NONZERO_EXIT
    RUNNER_ERROR = wire.ATTEMPT_REASON_RUNNER_ERROR
    INVALID_WAIT = wire.ATTEMPT_REASON_INVALID_WAIT
    LEASE_EXPIRED = wire.ATTEMPT_REASON_LEASE_EXPIRED
    RUN_DEADLINE = wire.ATTEMPT_REASON_RUN_DEADLINE
    CANCELED = wire.ATTEMPT_REASON_CANCELED
    ADMISSION_DENIED = wire.ATTEMPT_REASON_ADMISSION_DENIED
    ADMISSION_UNAVAILABLE = wire.ATTEMPT_REASON_ADMISSION_UNAVAILABLE


@dataclass(frozen=True)
class Attempt:
    id: str
    state: str
    started_at: Instant | None
    finished_at: Instant | None
    exit_code: int | None
    number: int = 0
    reason: AttemptReason = AttemptReason.UNSPECIFIED
    retried_as_attempt: int = 0
    resumed_as_attempt: int = 0
    retry_eligible_at: Instant | None = None

    @staticmethod
    def _from_wire(value: wire.Attempt) -> Attempt:
        try:
            reason = AttemptReason(value.reason)
        except ValueError:
            reason = AttemptReason.UNSPECIFIED
        return Attempt(
            value.id,
            value.state,
            _instant(value.started_at) if value.HasField("started_at") else None,
            _instant(value.finished_at) if value.HasField("finished_at") else None,
            value.exit_code if value.HasField("exit_code") else None,
            value.number,
            reason,
            value.retried_as_attempt,
            value.resumed_as_attempt,
            _instant(value.retry_eligible_at)
            if value.HasField("retry_eligible_at")
            else None,
        )


@dataclass(frozen=True)
class RunIdPage:
    run_ids: tuple[str, ...]
    next_after_run_id: str


class RunPart(IntEnum):
    INPUT = 2
    CHECKPOINT = 3
    SIGNAL_PAYLOAD = 4


class RunSizeLimitError(Exception):
    """Streaming a complete Run exceeded the caller's byte budget."""

    def __init__(self, run_id: str, limit: int) -> None:
        super().__init__(f"Run {run_id} exceeded the {limit}-byte wait snapshot limit")
        self.run_id = run_id
        self.limit = limit


class Runs:
    def __init__(self, role: _Role[ExecutionServiceStub]) -> None:
        self._role = role

    def start(self, task_id: str, operation_id: str, input: bytes = b"") -> Run:
        reply = self._start(task_id, operation_id, input, summary_only=False)
        return Run._from_wire(reply.run)

    def start_summary(
        self, task_id: str, operation_id: str, input: bytes = b""
    ) -> RunSummary:
        reply = self._start(task_id, operation_id, input, summary_only=True)
        return RunSummary._from_wire(reply.summary)

    def _start(
        self, task_id: str, operation_id: str, input: bytes, *, summary_only: bool
    ) -> wire.StartRunResponse:
        role = self._role
        return role.rpc.StartRun(
            wire.StartRunRequest(
                namespace=self._role.namespace,
                task_id=task_id,
                operation_id=operation_id,
                input=input,
                summary_only=summary_only,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )

    def get(self, run_id: str) -> Run:
        return self._get(run_id, self._role.timeout)

    def _get(self, run_id: str, timeout: float | None) -> Run:
        role = self._role
        reply = role.rpc.GetRun(
            wire.GetRunRequest(namespace=self._role.namespace, run_id=run_id),
            metadata=role.metadata,
            timeout=timeout,
        )
        return Run._from_wire(reply.run)

    def list(self, task_id: str) -> tuple[Run, ...]:
        role = self._role
        reply = role.rpc.ListRuns(
            wire.ListRunsRequest(namespace=self._role.namespace, task_id=task_id),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return tuple(Run._from_wire(item) for item in reply.runs)

    def summary(self, run_id: str) -> RunSummary:
        role = self._role
        reply = role.rpc.GetRunSummary(
            wire.GetRunSummaryRequest(namespace=role.namespace, run_id=run_id),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return RunSummary._from_wire(reply.summary)

    def list_summaries(
        self, task_id: str = "", *, page_token: str = "", page_size: int = 0
    ) -> RunSummaryPage:
        role = self._role
        reply = role.rpc.ListRunSummaries(
            wire.ListRunSummariesRequest(
                namespace=role.namespace,
                task_id=task_id,
                page_token=page_token,
                page_size=page_size,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return RunSummaryPage(
            tuple(RunSummary._from_wire(item) for item in reply.runs),
            reply.next_page_token,
            tuple(TaskListItem._from_wire(item) for item in reply.parents),
        )

    def list_ids(
        self, task_id: str, *, after: str = "", page_size: int = 0
    ) -> RunIdPage:
        role = self._role
        reply = role.rpc.ListRunIds(
            wire.ListRunIdsRequest(
                namespace=self._role.namespace,
                task_id=task_id,
                after_run_id=after,
                page_size=page_size,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return RunIdPage(tuple(reply.run_ids), reply.next_after_run_id)

    def ids(self, task_id: str, *, page_size: int = 0) -> Iterator[str]:
        """Yield IDs in insertion order, fetching each page only when needed."""
        after = ""
        while True:
            page = self.list_ids(task_id, after=after, page_size=page_size)
            yield from page.run_ids
            after = page.next_after_run_id
            if not after:
                return

    def attempts(self, run_id: str) -> tuple[Attempt, ...]:
        role = self._role
        reply = role.rpc.ListAttempts(
            wire.ListAttemptsRequest(namespace=self._role.namespace, run_id=run_id),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return tuple(Attempt._from_wire(item) for item in reply.attempts)

    def cancel(self, run_id: str) -> Run:
        """Request cancellation; query the Run to reconcile an ambiguous RPC error."""
        reply = self._cancel(run_id, summary_only=False)
        return Run._from_wire(reply.run)

    def cancel_summary(self, run_id: str) -> RunSummary:
        reply = self._cancel(run_id, summary_only=True)
        return RunSummary._from_wire(reply.summary)

    def _cancel(self, run_id: str, *, summary_only: bool) -> wire.CancelRunResponse:
        role = self._role
        return role.rpc.CancelRun(
            wire.CancelRunRequest(
                namespace=role.namespace, run_id=run_id, summary_only=summary_only
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )

    def read(
        self, run_id: str, part: RunPart
    ) -> AbstractContextManager[Iterator[bytes]]:
        """Read raw bytes in a scope; successful exhaustion is required for a complete part."""
        return self._read(run_id, wire.RunPart.ValueType(part), self._role.timeout)

    @contextmanager
    def _read(
        self, run_id: str, part: wire.RunPart.ValueType, timeout: float | None
    ) -> Iterator[Iterator[bytes]]:
        role = self._role
        stream = role.rpc.ReadRun(
            wire.ReadRunRequest(
                namespace=self._role.namespace, run_id=run_id, part=part
            ),
            metadata=role.metadata,
            timeout=timeout,
        )
        try:
            yield (reply.data for reply in stream)
        finally:
            stream.cancel()

    def _full(self, run_id: str, timeout: float, max_bytes: int) -> Run:
        with (
            BytesIO() as data,
            self._read(run_id, wire.RUN_PART_FULL, timeout) as chunks,
        ):
            for chunk in chunks:
                if len(chunk) > max_bytes - data.tell():
                    raise RunSizeLimitError(run_id, max_bytes)
                data.write(chunk)
            snapshot = wire.Run.FromString(data.getvalue())
        if snapshot.id and snapshot.id != run_id:
            raise RuntimeError(
                "Execution returned a full Run snapshot with the wrong ID"
            )
        return Run._from_wire(snapshot)

    def wait(
        self,
        run_id: str,
        *,
        timeout: float,
        poll_interval: float = 0.25,
        max_bytes: int = 32 * 1024 * 1024,
    ) -> Run:
        """Wait for terminal state, without canceling the remote Run on timeout."""
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("timeout must be finite and positive")
        if not math.isfinite(poll_interval) or poll_interval <= 0:
            raise ValueError("poll_interval must be finite and positive")
        if type(max_bytes) is not int or max_bytes <= 0:
            raise ValueError("max_bytes must be a positive integer")
        deadline = time.monotonic() + timeout

        def remaining() -> float:
            duration = deadline - time.monotonic()
            if duration <= 0:
                raise TimeoutError(f"timed out waiting for Run {run_id}")
            return duration

        def rpc_timeout() -> float:
            duration = remaining()
            role_timeout = self._role.timeout
            return duration if role_timeout is None else min(duration, role_timeout)

        while True:
            try:
                run = self._get(run_id, rpc_timeout())
            except grpc.RpcError as error:
                if (
                    not isinstance(error, grpc.Call)
                    or error.code() != grpc.StatusCode.RESOURCE_EXHAUSTED
                ):
                    raise
                run = self._full(run_id, rpc_timeout(), max_bytes)
            if run.terminal:
                return run
            time.sleep(min(poll_interval, remaining()))
