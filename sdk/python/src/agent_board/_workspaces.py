from __future__ import annotations

import math
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import timedelta
from enum import IntEnum

import grpc

from ._transport import Instant, _duration, _instant, _Role
from .workspace.v1 import create_policy_pb2 as policy_wire
from .workspace.v1 import workspace_pb2 as wire
from .workspace.v1.create_policy_pb2_grpc import WorkspaceCreatePolicyServiceStub
from .workspace.v1.workspace_pb2_grpc import WorkspaceServiceStub


@dataclass(frozen=True)
class Workspace:
    id: str
    image: str
    state: str
    expires_at: Instant | None

    @staticmethod
    def _from_wire(value: wire.Workspace) -> Workspace:
        return Workspace(
            value.id,
            value.image,
            value.state,
            _instant(value.expires_at) if value.HasField("expires_at") else None,
        )


@dataclass(frozen=True)
class WorkspaceSummary:
    """A recorded binding, not live provider state."""

    id: str
    image: str
    recorded_expires_at: Instant | None

    @staticmethod
    def _from_wire(value: wire.WorkspaceSummary) -> WorkspaceSummary:
        return WorkspaceSummary(
            value.id,
            value.image,
            _instant(value.recorded_expires_at)
            if value.HasField("recorded_expires_at")
            else None,
        )


@dataclass(frozen=True)
class WorkspaceBinding(WorkspaceSummary):
    """The binding's recorded deletion does not establish provider absence or exit."""

    deletion_recorded: bool


class WorkspaceProviderObservationStatus(IntEnum):
    NOT_QUERIED = wire.WORKSPACE_PROVIDER_OBSERVATION_STATUS_NOT_QUERIED
    PRESENT = wire.WORKSPACE_PROVIDER_OBSERVATION_STATUS_PRESENT
    ABSENT = wire.WORKSPACE_PROVIDER_OBSERVATION_STATUS_ABSENT
    UNAVAILABLE = wire.WORKSPACE_PROVIDER_OBSERVATION_STATUS_UNAVAILABLE
    UNKNOWN = -1


@dataclass(frozen=True)
class WorkspaceProviderObservation:
    status: WorkspaceProviderObservationStatus
    checked_at: Instant | None
    provider_state: str
    provider_expires_at: Instant | None

    @classmethod
    def _from_wire(
        cls, value: wire.WorkspaceProviderObservation | None
    ) -> WorkspaceProviderObservation:
        if value is None:
            return cls(WorkspaceProviderObservationStatus.UNKNOWN, None, "", None)
        try:
            status = WorkspaceProviderObservationStatus(value.status)
        except ValueError:
            status = WorkspaceProviderObservationStatus.UNKNOWN
        return cls(
            status,
            _instant(value.checked_at) if value.HasField("checked_at") else None,
            value.provider_state,
            _instant(value.provider_expires_at)
            if value.HasField("provider_expires_at")
            else None,
        )


@dataclass(frozen=True)
class WorkspaceInspection:
    workspace: WorkspaceBinding
    binding_read_at: Instant | None
    provider_observation: WorkspaceProviderObservation


@dataclass(frozen=True)
class WorkspacePage:
    workspaces: tuple[WorkspaceSummary, ...]
    next_after_workspace_id: str


class WorkspaceCleanupError(Exception):
    """A temporary scope failed and its independent deletion also failed."""

    def __init__(
        self, workspace_id: str, primary: BaseException, cleanup: BaseException
    ) -> None:
        super().__init__(
            f"operation and deletion both failed for Workspace {workspace_id}"
        )
        self.workspace_id = workspace_id
        self.primary = primary
        self.cleanup = cleanup


class Command:
    """An in-flight Workspace command RPC; local cancel does not prove process exit."""

    def __init__(self, future: grpc.Future[wire.RunCommandResponse]) -> None:
        self._future = future

    def cancel(self) -> bool:
        return self._future.cancel()

    def result(self) -> int:
        return self._future.result().exit_code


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


class Workspaces:
    def __init__(
        self,
        role: _Role[WorkspaceServiceStub],
        policy_role: _Role[WorkspaceCreatePolicyServiceStub],
    ) -> None:
        self._role = role
        self._policy_role = policy_role

    def get_create_policy(self) -> WorkspaceCreatePolicy | None:
        """Read the policy in the configured namespace, if set."""
        role = self._policy_role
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

    def set_create_policy(
        self, request_id: str, expected_revision: int, spec: WorkspaceCreatePolicySpec
    ) -> WorkspaceCreatePolicyReceipt:
        """Use revision zero initially. Retry an uncertain edit with the same arguments."""
        role = self._policy_role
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

    def create(
        self, operation_id: str, *, image: str = "", ttl: timedelta | None = None
    ) -> Workspace:
        """Reuse operation_id to reconcile an ambiguous creation failure."""
        role = self._role
        reply = role.rpc.CreateWorkspace(
            wire.CreateWorkspaceRequest(
                namespace=self._role.namespace,
                operation_id=operation_id,
                image=image,
                ttl=_duration(ttl),
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        if not reply.HasField("workspace") or not reply.workspace.id:
            raise RuntimeError("CreateWorkspace returned no workspace ID")
        return Workspace._from_wire(reply.workspace)

    def get(self, workspace_id: str) -> Workspace:
        role = self._role
        reply = role.rpc.GetWorkspace(
            wire.GetWorkspaceRequest(
                namespace=self._role.namespace, workspace_id=workspace_id
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        if not reply.HasField("workspace"):
            raise RuntimeError("GetWorkspace returned no workspace")
        return Workspace._from_wire(reply.workspace)

    def inspect(
        self, workspace_id: str, *, observe_provider: bool = False
    ) -> WorkspaceInspection:
        """Read an exact binding, including expired and deleted bindings, without querying the provider by default."""
        role = self._role
        reply = role.rpc.InspectWorkspace(
            wire.InspectWorkspaceRequest(
                namespace=role.namespace,
                workspace_id=workspace_id,
                observe_provider=observe_provider,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        if not reply.HasField("workspace"):
            raise RuntimeError("InspectWorkspace returned no workspace")
        space = reply.workspace
        return WorkspaceInspection(
            WorkspaceBinding(
                space.id,
                space.image,
                _instant(space.recorded_expires_at)
                if space.HasField("recorded_expires_at")
                else None,
                space.deletion_recorded,
            ),
            _instant(reply.binding_read_at)
            if reply.HasField("binding_read_at")
            else None,
            WorkspaceProviderObservation._from_wire(
                reply.provider_observation
                if reply.HasField("provider_observation")
                else None
            ),
        )

    def list(
        self, *, after_workspace_id: str = "", page_size: int = 0
    ) -> WorkspacePage:
        """List recorded Workspace bindings in the configured namespace."""
        role = self._role
        reply = role.rpc.ListWorkspaces(
            wire.ListWorkspacesRequest(
                namespace=role.namespace,
                after_workspace_id=after_workspace_id,
                page_size=page_size,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        )
        return WorkspacePage(
            tuple(WorkspaceSummary._from_wire(space) for space in reply.workspaces),
            reply.next_after_workspace_id,
        )

    def delete(self, workspace_id: str) -> None:
        """Delete by ID; a receipt is not evidence of process exit."""
        self._delete(workspace_id, self._role.timeout)

    def _delete(self, workspace_id: str, timeout: float | None) -> None:
        role = self._role
        role.rpc.DeleteWorkspace(
            wire.DeleteWorkspaceRequest(
                namespace=self._role.namespace, workspace_id=workspace_id
            ),
            metadata=role.metadata,
            timeout=timeout,
        )

    def run(
        self,
        workspace_id: str,
        argv: Sequence[str],
        *,
        env: Mapping[str, str] | None = None,
    ) -> int:
        role = self._role
        return role.rpc.RunCommand(
            wire.RunCommandRequest(
                namespace=self._role.namespace,
                workspace_id=workspace_id,
                argv=argv,
                env=env,
            ),
            metadata=role.metadata,
            timeout=role.timeout,
        ).exit_code

    @contextmanager
    def command(
        self,
        workspace_id: str,
        argv: Sequence[str],
        *,
        env: Mapping[str, str] | None = None,
    ) -> Iterator[Command]:
        """Start a command RPC and cancel it on scope exit if still in flight."""
        role = self._role
        command = Command(
            role.rpc.RunCommand.future(
                wire.RunCommandRequest(
                    namespace=self._role.namespace,
                    workspace_id=workspace_id,
                    argv=argv,
                    env=env,
                ),
                metadata=role.metadata,
                timeout=role.timeout,
            )
        )
        try:
            yield command
        finally:
            command.cancel()

    @contextmanager
    def temporary(
        self,
        operation_id: str,
        *,
        image: str = "",
        ttl: timedelta | None = None,
        cleanup_timeout: float = 5,
    ) -> Iterator[Workspace]:
        """Delete after the scope, using a fresh bounded deadline once the ID is known."""
        if not math.isfinite(cleanup_timeout) or cleanup_timeout <= 0:
            raise ValueError("cleanup_timeout must be finite and positive")
        workspace = self.create(operation_id, image=image, ttl=ttl)
        try:
            yield workspace
        except BaseException as primary:
            try:
                self._delete(workspace.id, cleanup_timeout)
            except BaseException as cleanup:
                raise WorkspaceCleanupError(workspace.id, primary, cleanup) from cleanup
            raise
        else:
            self._delete(workspace.id, cleanup_timeout)
