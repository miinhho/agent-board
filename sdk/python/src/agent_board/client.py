"""Synchronous, authenticated Agent Board workflows."""

from collections.abc import Iterator
from contextlib import contextmanager
from types import TracebackType

import grpc
from typing_extensions import Self

from .execution.v1 import execution_pb2 as execution
from .execution.v1.execution_pb2_grpc import ExecutionServiceStub
from .gateway.v1 import gateway_pb2 as gateway
from .gateway.v1.gateway_pb2_grpc import GatewayServiceStub
from .inbox.v1 import inbox_pb2 as inbox
from .inbox.v1.inbox_pb2_grpc import InboxServiceStub
from .workspace.v1 import workspace_pb2 as workspace
from .workspace.v1.workspace_pb2_grpc import WorkspaceServiceStub


class Client:
    def __init__(
        self,
        target: str,
        token: str,
        *,
        insecure: bool = False,
        credentials: grpc.ChannelCredentials | None = None,
        timeout: float | None = None,
    ):
        """Use system TLS roots by default; insecure is for trusted local endpoints."""
        if not token:
            raise ValueError("empty Agent Board token")
        if insecure and credentials is not None:
            raise ValueError("cannot use TLS credentials with insecure transport")
        self._channel = (
            grpc.insecure_channel(target)
            if insecure
            else grpc.secure_channel(
                target,
                credentials
                if credentials is not None
                else grpc.ssl_channel_credentials(),
            )
        )
        self._metadata = (("authorization", f"Bearer {token}"),)
        self._timeout = timeout
        self._gateway = GatewayServiceStub(self._channel)
        self._inbox = InboxServiceStub(self._channel)
        self._execution = ExecutionServiceStub(self._channel)
        self._workspace = WorkspaceServiceStub(self._channel)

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
        self._channel.close()

    def invoke_capability(
        self, capability_id: str, revision: str, input_json: bytes
    ) -> gateway.InvokeCapabilityResponse:
        return self._gateway.InvokeCapability(
            gateway.InvokeCapabilityRequest(
                capability_id=capability_id, revision=revision, input_json=input_json
            ),
            metadata=self._metadata,
            timeout=self._timeout,
        )

    def publish(self, topic: str, message_id: str, payload: bytes) -> None:
        self._inbox.Publish(
            inbox.PublishRequest(topic=topic, message_id=message_id, payload=payload),
            metadata=self._metadata,
            timeout=self._timeout,
        )

    def subscribe(self, topic: str, subscription_id: str) -> None:
        self._inbox.Subscribe(
            inbox.SubscribeRequest(topic=topic, subscription_id=subscription_id),
            metadata=self._metadata,
            timeout=self._timeout,
        )

    def claim(self, subscription_id: str) -> inbox.Delivery | None:
        reply = self._inbox.Claim(
            inbox.ClaimRequest(subscription_id=subscription_id),
            metadata=self._metadata,
            timeout=self._timeout,
        )
        return reply.delivery if reply.HasField("delivery") else None

    def ack(self, lease: inbox.Lease) -> None:
        self._inbox.Ack(
            inbox.AckRequest(lease=lease),
            metadata=self._metadata,
            timeout=self._timeout,
        )

    def get_workspace(self, workspace_id: str) -> workspace.Workspace:
        reply = self._workspace.GetWorkspace(
            workspace.GetWorkspaceRequest(workspace_id=workspace_id),
            metadata=self._metadata,
            timeout=self._timeout,
        )
        if not reply.HasField("workspace"):
            raise RuntimeError("GetWorkspace returned no workspace")
        return reply.workspace

    def list_run_ids(
        self, task_id: str, *, after: str = "", page_size: int = 0
    ) -> execution.ListRunIdsResponse:
        return self._execution.ListRunIds(
            execution.ListRunIdsRequest(
                task_id=task_id, after_run_id=after, page_size=page_size
            ),
            metadata=self._metadata,
            timeout=self._timeout,
        )

    @contextmanager
    def read_run(
        self, run_id: str, part: execution.RunPart.ValueType
    ) -> Iterator[Iterator[bytes]]:
        """Release the stream on context exit, even after a partial read."""
        stream = self._execution.ReadRun(
            execution.ReadRunRequest(run_id=run_id, part=part),
            metadata=self._metadata,
            timeout=self._timeout,
        )
        try:
            yield (reply.data for reply in stream)
        finally:
            stream.cancel()
