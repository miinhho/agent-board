from __future__ import annotations

import math
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import timedelta

import grpc

from ._transport import Instant, _duration, _instant, _Role
from .workspace.v1 import workspace_pb2 as wire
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


class Workspaces:
    def __init__(self, role: _Role[WorkspaceServiceStub]) -> None:
        self._role = role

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
