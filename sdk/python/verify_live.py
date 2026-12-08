from __future__ import annotations

if not __debug__:
    raise SystemExit("SDK verification requires assertions; disable Python optimization")

import os
from urllib.request import urlopen
from uuid import uuid4

import grpc

from agent_board.execution.v1 import execution_pb2, execution_pb2_grpc
from agent_board.gateway.v1 import gateway_pb2, gateway_pb2_grpc
from agent_board.inbox.v1 import inbox_pb2, inbox_pb2_grpc
from agent_board.workspace.v1 import workspace_pb2, workspace_pb2_grpc


def expect_status(expected, rpc, request, **options):
    try:
        rpc(request, **options)
    except grpc.RpcError as error:
        if error.code() != expected:
            raise
    else:
        raise AssertionError(f"RPC succeeded; expected {expected.name}")


def main() -> None:
    endpoint = os.environ["AGENT_BOARD_SDK_ENDPOINT"]
    user_token = os.environ["AGENT_BOARD_SDK_TOKEN"]
    worker_token = os.environ["AGENT_BOARD_SDK_WORKLOAD_TOKEN"]
    assert user_token != worker_token, "Inbox producer and consumer need distinct credentials"
    user = {"metadata": (("authorization", f"Bearer {user_token}"),), "timeout": 5}
    worker = {"metadata": (("authorization", f"Bearer {worker_token}"),), "timeout": 5}
    prefix = f"python-{uuid4().hex}"

    with grpc.insecure_channel(endpoint) as channel:
        gateway = gateway_pb2_grpc.GatewayServiceStub(channel)
        upstream = gateway_pb2.Upstream(
            id=f"{prefix}-upstream",
            endpoint="https://example.invalid/mcp",
            protocol=gateway_pb2.PROTOCOL_MCP,
        )
        request = gateway_pb2.PutUpstreamRequest(upstream=upstream)
        expect_status(grpc.StatusCode.PERMISSION_DENIED, gateway.PutUpstream, request, **worker)
        gateway.PutUpstream(request, **user)
        listing = gateway.ListUpstreams(gateway_pb2.ListUpstreamsRequest(), **user)
        assert upstream in listing.upstreams, listing

        inbox = inbox_pb2_grpc.InboxServiceStub(channel)
        topic, subscription, message_id = (f"{prefix}-{suffix}" for suffix in ("topic", "sub", "msg"))
        inbox.Subscribe(inbox_pb2.SubscribeRequest(topic=topic, subscription_id=subscription), **worker)
        payload = b"\x00\xff\x80sdk\x00"
        inbox.Publish(inbox_pb2.PublishRequest(topic=topic, message_id=message_id, payload=payload), **user)
        claim = inbox_pb2.ClaimRequest(subscription_id=subscription)
        expect_status(grpc.StatusCode.PERMISSION_DENIED, inbox.Claim, claim, **user)
        claimed = inbox.Claim(claim, **worker)
        assert claimed.HasField("delivery"), claimed
        delivery = claimed.delivery
        assert (delivery.message_id, delivery.payload) == (message_id, payload), delivery
        assert (delivery.publisher_tenant_id, delivery.publisher_subject_id, delivery.publisher_kind) == (
            "sdk-smoke", "sdk-consumer", "user",
        ), delivery
        assert delivery.lease.subscription_id == subscription, delivery.lease
        ack = inbox_pb2.AckRequest(lease=delivery.lease)
        inbox.Ack(ack, **worker)
        expect_status(grpc.StatusCode.FAILED_PRECONDITION, inbox.Ack, ack, **worker)
        assert not inbox.Claim(claim, **worker).HasField("delivery"), "ACK did not empty subscription"

        workspace = workspace_pb2_grpc.WorkspaceServiceStub(channel)
        created = workspace.CreateWorkspace(
            workspace_pb2.CreateWorkspaceRequest(operation_id=f"{prefix}-workspace"), **user,
        ).workspace
        assert created.id, created
        get_workspace = workspace_pb2.GetWorkspaceRequest(workspace_id=created.id)
        try:
            assert (created.image, created.state) == ("sdk:fixture", "Running"), created
            assert created.HasField("expires_at"), created
            assert (created.expires_at.seconds, created.expires_at.nanos) == (
                int(os.environ["AGENT_BOARD_SDK_EXPIRY_SECONDS"]),
                int(os.environ["AGENT_BOARD_SDK_EXPIRY_NANOS"]),
            ), created
            found = workspace.GetWorkspace(get_workspace, **user).workspace
            assert found == created, found

            execution = execution_pb2_grpc.ExecutionServiceStub(channel)
            spec = execution_pb2.TaskSpec(
                workspace_id=created.id,
                argv=["program", "literal argument"],
                schedule=execution_pb2.Schedule(kind=execution_pb2.SCHEDULE_KIND_MANUAL),
            )
            task = execution.CreateTask(
                execution_pb2.CreateTaskRequest(operation_id=f"{prefix}-task", spec=spec), **user,
            ).task
            assert task.id and not task.initial_run_id, task
            stored = execution.GetTask(execution_pb2.GetTaskRequest(task_id=task.id), **user).task
            assert stored == task, stored
            assert stored.spec.workspace_id == spec.workspace_id, stored
            assert list(stored.spec.argv) == list(spec.argv) and stored.spec.schedule.kind == spec.schedule.kind, stored

            pending = workspace.RunCommand.future(
                workspace_pb2.RunCommandRequest(workspace_id=created.id, argv=["sdk-cancel"]), **user,
            )
            try:
                with urlopen(os.environ["AGENT_BOARD_SDK_COMMAND_STARTED_URL"], timeout=5) as barrier:
                    assert barrier.status == 204
            finally:
                canceled = pending.cancel()
            assert canceled, "active Workspace command could not be canceled"
            try:
                pending.result()
            except grpc.FutureCancelledError:
                pass
            else:
                raise AssertionError("canceled Workspace command returned a result")
        finally:
            workspace.DeleteWorkspace(workspace_pb2.DeleteWorkspaceRequest(workspace_id=created.id), **user)
        expect_status(grpc.StatusCode.NOT_FOUND, workspace.GetWorkspace, get_workspace, **user)

    print("Installed Python SDK: live Gateway, Inbox, Workspace, and Execution verified")


if __name__ == "__main__":
    main()
