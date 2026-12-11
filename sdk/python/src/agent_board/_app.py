from types import TracebackType

import grpc
from typing_extensions import Self

from ._execution import Execution
from ._gateway import Gateway
from ._inbox import Inbox
from ._transport import RoleOptions, _Channels, _Connection, _Role
from ._workspaces import Workspaces
from .execution.v1.execution_pb2_grpc import ExecutionServiceStub
from .execution.v1.workload_assignment_pb2_grpc import (
    ExecutionWorkloadAssignmentServiceStub,
)
from .gateway.v1.gateway_pb2_grpc import GatewayServiceStub
from .inbox.v1.inbox_pb2_grpc import InboxServiceStub
from .workspace.v1.create_policy_pb2_grpc import WorkspaceCreatePolicyServiceStub
from .workspace.v1.workspace_pb2_grpc import WorkspaceServiceStub

_INHERIT = RoleOptions()


class AgentBoard:
    """Configure authenticated service facets. Unused facets open no channels."""

    def __init__(
        self,
        target: str,
        token: str,
        *,
        namespace: str,
        insecure: bool = False,
        credentials: grpc.ChannelCredentials | None = None,
        root_certificates: bytes | None = None,
        timeout: float | None = None,
        gateway: RoleOptions = _INHERIT,
        inbox: RoleOptions = _INHERIT,
        workspaces: RoleOptions = _INHERIT,
        execution: RoleOptions = _INHERIT,
    ) -> None:
        if not namespace:
            raise ValueError("Agent Board namespace is required")
        base = _Connection(target, token, insecure, credentials, root_certificates)
        self._channels = channels = _Channels(namespace)

        def deadline(options: RoleOptions) -> float | None:
            return timeout if options.timeout is None else options.timeout

        self.gateway = Gateway(
            _Role(
                channels, base.override(gateway), deadline(gateway), GatewayServiceStub
            )
        )
        self.inbox = Inbox(
            _Role(channels, base.override(inbox), deadline(inbox), InboxServiceStub)
        )
        workspace_connection = base.override(workspaces)
        workspace_deadline = deadline(workspaces)
        self.workspaces = Workspaces(
            _Role(
                channels, workspace_connection, workspace_deadline, WorkspaceServiceStub
            ),
            _Role(
                channels,
                workspace_connection,
                workspace_deadline,
                WorkspaceCreatePolicyServiceStub,
            ),
        )
        self.execution = Execution(
            _Role(
                channels,
                base.override(execution),
                deadline(execution),
                ExecutionServiceStub,
            ),
            _Role(
                channels,
                base.override(execution),
                deadline(execution),
                ExecutionWorkloadAssignmentServiceStub,
            ),
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        typ: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Release local transports without settling deliveries or deleting/canceling resources."""
        self._channels.close()
