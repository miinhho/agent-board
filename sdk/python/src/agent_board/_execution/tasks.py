from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import IntEnum

from google.protobuf.timestamp_pb2 import Timestamp

from .._transport import Instant, _duration, _instant, _Role
from ..execution.v1 import execution_pb2 as wire
from ..execution.v1.execution_pb2_grpc import ExecutionServiceStub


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
