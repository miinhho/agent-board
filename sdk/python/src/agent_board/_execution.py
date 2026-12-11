from __future__ import annotations

import math
import time
from collections.abc import Iterator
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import IntEnum
from io import BytesIO

import grpc
from google.protobuf.timestamp_pb2 import Timestamp

from ._transport import Instant, _duration, _instant, _Role
from .execution.v1 import execution_pb2 as wire
from .execution.v1 import workload_assignment_pb2 as assignment_wire
from .execution.v1.execution_pb2_grpc import ExecutionServiceStub
from .execution.v1.workload_assignment_pb2_grpc import (
    ExecutionWorkloadAssignmentServiceStub,
)


class ScheduleKind(IntEnum):
    UNSPECIFIED = 0
    MANUAL = 1
    IMMEDIATE = 2
    ONCE = 3
    RECURRING = 4
    EVENT = 5


@dataclass(frozen=True)
class Schedule:
    kind: ScheduleKind = ScheduleKind.MANUAL
    at: datetime | None = None
    every: timedelta | None = None
    cron: str = ""

    def _wire(self) -> wire.Schedule:
        at = None
        if self.at is not None:
            if self.at.utcoffset() is None:
                raise ValueError("schedule time must be timezone-aware")
            at = Timestamp()
            at.FromDatetime(self.at)
        return wire.Schedule(
            kind=wire.ScheduleKind.ValueType(self.kind),
            at=at,
            every=_duration(self.every),
            cron=self.cron,
        )

    @staticmethod
    def _from_wire(value: wire.Schedule) -> Schedule:
        kind = ScheduleKind(value.kind)
        every = None
        # The server emits an explicit zero even for schedules without intervals.
        if value.HasField("every") and (
            kind == ScheduleKind.RECURRING or value.every.seconds or value.every.nanos
        ):
            every = value.every.ToTimedelta()
        return Schedule(
            kind,
            value.at.ToDatetime(timezone.utc) if value.HasField("at") else None,
            every,
            value.cron,
        )


@dataclass(frozen=True)
class Publisher:
    subject_id: str
    kind: str


@dataclass(frozen=True)
class TaskSpec:
    workspace_id: str
    argv: tuple[str, ...]
    schedule: Schedule = Schedule()
    signal_subscription_id: str = ""
    signal_publisher: Publisher | None = None
    run_timeout: timedelta | None = None
    attempt_timeout: timedelta | None = None
    retry_delay: timedelta | None = None
    max_failures: int = 0

    def _wire(self) -> wire.TaskSpec:
        publisher = self.signal_publisher
        return wire.TaskSpec(
            workspace_id=self.workspace_id,
            argv=self.argv,
            schedule=self.schedule._wire(),
            signal_subscription_id=self.signal_subscription_id,
            signal_publisher=None
            if publisher is None
            else wire.Publisher(
                subject_id=publisher.subject_id,
                kind=publisher.kind,
            ),
            run_timeout=_duration(self.run_timeout),
            attempt_timeout=_duration(self.attempt_timeout),
            retry_delay=_duration(self.retry_delay),
            max_failures=self.max_failures,
        )

    @staticmethod
    def _from_wire(value: wire.TaskSpec) -> TaskSpec:
        return TaskSpec(
            workspace_id=value.workspace_id,
            argv=tuple(value.argv),
            schedule=Schedule._from_wire(value.schedule),
            signal_subscription_id=value.signal_subscription_id,
            signal_publisher=Publisher(
                value.signal_publisher.subject_id, value.signal_publisher.kind
            )
            if value.HasField("signal_publisher")
            else None,
            run_timeout=value.run_timeout.ToTimedelta()
            if value.HasField("run_timeout")
            else None,
            attempt_timeout=value.attempt_timeout.ToTimedelta()
            if value.HasField("attempt_timeout")
            else None,
            retry_delay=value.retry_delay.ToTimedelta()
            if value.HasField("retry_delay")
            else None,
            max_failures=value.max_failures,
        )


@dataclass(frozen=True)
class Task:
    id: str
    spec: TaskSpec
    initial_run_id: str

    @staticmethod
    def _from_wire(value: wire.Task) -> Task:
        return Task(value.id, TaskSpec._from_wire(value.spec), value.initial_run_id)


@dataclass(frozen=True)
class TaskListItem:
    id: str
    workspace_id: str
    executable: str
    schedule_kind: ScheduleKind
    created_at: Instant | None
    workspace_id_omitted: bool

    @staticmethod
    def _from_wire(value: wire.TaskListItem) -> TaskListItem:
        return TaskListItem(
            value.id,
            value.workspace_id,
            value.executable,
            ScheduleKind(value.schedule_kind),
            _instant(value.created_at) if value.HasField("created_at") else None,
            value.workspace_id_omitted,
        )


@dataclass(frozen=True)
class TaskPage:
    tasks: tuple[TaskListItem, ...]
    next_page_token: str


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


class Tasks:
    def __init__(self, role: _Role[ExecutionServiceStub]) -> None:
        self._role = role

    def create(self, operation_id: str, spec: TaskSpec) -> Task:
        role = self._role
        reply = role.rpc.CreateTask(
            wire.CreateTaskRequest(
                namespace=self._role.namespace,
                operation_id=operation_id,
                spec=spec._wire(),
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        if not reply.HasField("task"):
            raise RuntimeError("CreateTask returned no Task")
        return Task._from_wire(reply.task)

    def get(self, task_id: str) -> Task:
        role = self._role
        reply = role.rpc.GetTask(
            wire.GetTaskRequest(namespace=self._role.namespace, task_id=task_id),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        if not reply.HasField("task"):
            raise RuntimeError("GetTask returned no Task")
        return Task._from_wire(reply.task)

    def list(
        self, *, workspace_id: str = "", page_token: str = "", page_size: int = 0
    ) -> TaskPage:
        """A page with a next token may be empty without exhausting the list."""
        role = self._role
        reply = role.rpc.ListTasks(
            wire.ListTasksRequest(
                namespace=role.namespace,
                workspace_id=workspace_id,
                page_token=page_token,
                page_size=page_size,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return TaskPage(
            tuple(TaskListItem._from_wire(item) for item in reply.tasks),
            reply.next_page_token,
        )

    def search(
        self,
        *,
        workspace_id: str = "",
        executable_query: str = "",
        page_token: str = "",
        page_size: int = 0,
    ) -> TaskPage:
        """Continue with the same filters whenever a token is returned, even for an empty batch."""
        role = self._role
        reply = role.rpc.SearchTasks(
            wire.SearchTasksRequest(
                namespace=role.namespace,
                workspace_id=workspace_id,
                executable_query=executable_query,
                page_token=page_token,
                page_size=page_size,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return TaskPage(
            tuple(TaskListItem._from_wire(item) for item in reply.tasks),
            reply.next_page_token,
        )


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
            role_timeout = self._role.timeout
            return duration if role_timeout is None else min(duration, role_timeout)

        while True:
            try:
                run = self._get(run_id, remaining())
            except grpc.RpcError as error:
                if (
                    not isinstance(error, grpc.Call)
                    or error.code() != grpc.StatusCode.RESOURCE_EXHAUSTED
                ):
                    raise
                run = self._full(run_id, remaining(), max_bytes)
            if run.terminal:
                return run
            time.sleep(min(poll_interval, remaining()))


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


class Execution:
    def __init__(
        self,
        role: _Role[ExecutionServiceStub],
        assignments: _Role[ExecutionWorkloadAssignmentServiceStub],
    ) -> None:
        self._role = role
        self._assignments = assignments
        self.tasks = Tasks(role)
        self.runs = Runs(role)

    def get_workload_assignment(
        self, owner_id: str
    ) -> assignment_wire.WorkloadAssignment:
        role = self._assignments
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

    def set_workload_assignment(
        self,
        owner_id: str,
        workload_id: str,
        *,
        request_id: str,
        expected_revision: int,
    ) -> assignment_wire.WorkloadAssignmentReceipt:
        role = self._assignments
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

    def clear_workload_assignment(
        self, owner_id: str, *, request_id: str, expected_revision: int
    ) -> assignment_wire.WorkloadAssignmentReceipt:
        role = self._assignments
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

    def worker(self, run_id: str, attempt_id: str, *, token: str) -> Worker:
        """Bind program calls to the active attempt and its supplied owner credential."""
        return Worker(self._role.with_token(token), run_id, attempt_id)


def _assignment_receipt(
    receipt: assignment_wire.WorkloadAssignmentReceipt,
) -> assignment_wire.WorkloadAssignmentReceipt:
    if not receipt.HasField("assignment"):
        raise ValueError("missing workload assignment receipt")
    return receipt
