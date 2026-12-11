from __future__ import annotations

if not __debug__:
    raise SystemExit(
        "SDK verification requires assertions; disable Python optimization"
    )

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from importlib.resources import files
from importlib.util import find_spec

import grpc
from typing_extensions import assert_type

from agent_board import (
    AgentBoard,
    Attempt,
    AttemptReason,
    CommandTarget,
    Instant,
    ManagedMcpTarget,
    McpUpstreamTarget,
    RoleOptions,
    Run,
    ToolResult,
    WorkloadAssignment,
    WorkloadAssignmentReceipt,
    WorkspaceInspection,
    WorkspaceProviderObservationStatus,
)
from agent_board.execution.v1 import (
    execution_pb2,
    execution_pb2_grpc,
    workload_assignment_pb2,
)
from agent_board.gateway.v1 import gateway_pb2, gateway_pb2_grpc
from agent_board.inbox.v1 import inbox_pb2, inbox_pb2_grpc
from agent_board.workspace.v1 import workspace_pb2, workspace_pb2_grpc

TOOL_RESULT = (
    b'{"content":[{"type":"text","text":"ok"}],"structuredContent":{"ok":true}}'
)
# Field 100, wire type 2 (string), carrying the independently selected namespace.
NAMESPACE_WIRE = b"\xa2\x06\x04test"


def wire_reply(expected: bytes, response: bytes) -> grpc.RpcMethodHandler[bytes, bytes]:
    def reply(request: bytes, _context: grpc.ServicerContext) -> bytes:
        assert request == expected, request.hex()
        return response

    return grpc.unary_unary_rpc_method_handler(reply)


def reject_duplicate(request: bytes, context: grpc.ServicerContext) -> bytes:
    expected = b"\x0a\x07signals\x12\x09duplicate\x1a\x03\x00\x80\xff" + NAMESPACE_WIRE
    assert request == expected, request.hex()
    context.abort(grpc.StatusCode.ALREADY_EXISTS, "duplicate message")


def verify_calls(channel: grpc.Channel) -> None:
    execution = execution_pb2_grpc.ExecutionServiceStub(channel)
    run = assert_type(
        execution.StartRun(
            execution_pb2.StartRunRequest(
                namespace="test",
                task_id="task",
                operation_id="op",
                input=b"\x00\xff\x80",
            ),
            timeout=5,
        ).run,
        execution_pb2.Run,
    )
    assert (run.id, run.task_id, run.input) == ("run", "task", b"\x00\xff\x80")
    assert run.HasField("exit_code") and run.exit_code == 0

    inbox = inbox_pb2_grpc.InboxServiceStub(channel)
    try:
        inbox.Publish(
            inbox_pb2.PublishRequest(
                namespace="test",
                topic="signals",
                message_id="duplicate",
                payload=b"\x00\x80\xff",
            ),
            timeout=5,
        )
    except grpc.RpcError as error:
        assert isinstance(error, grpc.Call)
        assert error.code() == grpc.StatusCode.ALREADY_EXISTS
        assert error.details() == "duplicate message"
    else:
        raise AssertionError("duplicate publish should fail")

    workspace = workspace_pb2_grpc.WorkspaceServiceStub(channel)
    exit_code = assert_type(
        workspace.RunCommand(
            workspace_pb2.RunCommandRequest(
                namespace="test",
                workspace_id="space",
                argv=["echo", "x"],
                env={"TOKEN": "fixed"},
            ),
            timeout=5,
        ).exit_code,
        int,
    )
    assert exit_code == 23


async def verify_gateway(target: str) -> None:
    async with grpc.aio.insecure_channel(target) as channel:
        gateway = gateway_pb2_grpc.GatewayServiceStub(channel)
        response = await gateway.CallTool(
            gateway_pb2.CallToolRequest(
                namespace="test",
                virtual_server_id="public",
                alias="tool",
                arguments_json=b'{"x":1}',
            ),
            timeout=5,
        )
        assert (
            assert_type(response, gateway_pb2.CallToolResponse).result_json
            == TOOL_RESULT
        )


def verify_native(agent: AgentBoard) -> None:
    run = assert_type(agent.execution.runs.start("task", "op", b"\x00\xff\x80"), Run)
    assert (run.id, run.task_id, run.input, run.exit_code) == (
        "run",
        "task",
        b"\x00\xff\x80",
        0,
    )
    attempts = assert_type(agent.execution.runs.attempts("run"), tuple[Attempt, ...])
    assert [(attempt.id, attempt.reason) for attempt in attempts] == [
        ("c", AttemptReason.CANCELED),
        ("d", AttemptReason.ADMISSION_DENIED),
        ("u", AttemptReason.ADMISSION_UNAVAILABLE),
        ("f", AttemptReason.NONZERO_EXIT),
        ("?", AttemptReason.UNSPECIFIED),
    ]
    tool = assert_type(agent.gateway.tools.call("public", "tool", {"x": 1}), ToolResult)
    assert tool.content == ({"type": "text", "text": "ok"},)
    assert not tool.is_error and tool.structured_content == {"ok": True}
    targets = assert_type(
        agent.gateway.admin.list_managed_mcp_targets(), tuple[ManagedMcpTarget, ...]
    )
    assert targets == (
        ManagedMcpTarget("echo", "", McpUpstreamTarget("peer", "echo")),
        ManagedMcpTarget("format", "r1", CommandTarget("fmt", "build")),
    )
    assert (
        assert_type(
            agent.workspaces.run("space", ["echo", "x"], env={"TOKEN": "fixed"}), int
        )
        == 23
    )
    inspection = assert_type(
        agent.workspaces.inspect("space", observe_provider=True), WorkspaceInspection
    )
    seconds = 9007199254740993
    assert (
        inspection.workspace.id == "space" and inspection.workspace.image == "fixture"
    )
    assert inspection.workspace.deletion_recorded
    assert inspection.workspace.recorded_expires_at == Instant(seconds, 11)
    assert inspection.binding_read_at == Instant(seconds, 12)
    assert (
        inspection.provider_observation.status
        is WorkspaceProviderObservationStatus.UNKNOWN
    )
    assert inspection.provider_observation.checked_at == Instant(seconds, 13)
    try:
        agent.inbox.publish("signals", "duplicate", b"\x00\x80\xff")
    except grpc.RpcError as error:
        assert isinstance(error, grpc.Call)
        assert error.code() == grpc.StatusCode.ALREADY_EXISTS
        assert error.details() == "duplicate message"
    else:
        raise AssertionError("duplicate publish should fail")


def stop_peer(server: grpc.Server) -> None:
    server.stop(0).wait(timeout=5)


def verify_split(
    services: tuple[tuple[str, str, grpc.RpcMethodHandler[bytes, bytes]], ...],
) -> None:
    with ThreadPoolExecutor(max_workers=1) as workers, ExitStack() as peers:
        methods: dict[str, dict[str, grpc.RpcMethodHandler[bytes, bytes]]] = {}
        for service, method, handler in services:
            methods.setdefault(service, {})[method] = handler
        targets = []
        for service, handlers in methods.items():
            server = grpc.server(workers)
            server.add_generic_rpc_handlers(
                (grpc.method_handlers_generic_handler(service, handlers),)
            )
            port = server.add_insecure_port("127.0.0.1:0")
            server.start()
            peers.callback(stop_peer, server)
            targets.append(f"127.0.0.1:{port}")
        execution, gateway, inbox, workspaces = targets
        with AgentBoard(
            gateway,
            "test",
            namespace="test",
            insecure=True,
            timeout=5,
            execution=RoleOptions(target=execution),
            inbox=RoleOptions(target=inbox),
            workspaces=RoleOptions(target=workspaces),
        ) as agent:
            verify_native(agent)


def main() -> None:
    assert files("agent_board").joinpath("py.typed").is_file()
    for component in ("execution", "gateway", "inbox", "workspace"):
        assert find_spec(component) is None, f"unexpected top-level package {component}"

    assert WorkloadAssignment is workload_assignment_pb2.WorkloadAssignment
    assert (
        WorkloadAssignmentReceipt is workload_assignment_pb2.WorkloadAssignmentReceipt
    )

    # Literal service paths and protobuf frames keep the peer independent of
    # the installed generated client and catch RPC name or field number errors.
    services: tuple[tuple[str, str, grpc.RpcMethodHandler[bytes, bytes]], ...] = (
        (
            "execution.v1.ExecutionService",
            "StartRun",
            wire_reply(
                b"\x0a\x04task\x12\x02op\x1a\x03\x00\xff\x80" + NAMESPACE_WIRE,
                b"\x0a\x12\x0a\x03run\x12\x04task\x22\x03\x00\xff\x80\x58\x00",
            ),
        ),
        (
            "execution.v1.ExecutionService",
            "ListAttempts",
            wire_reply(
                b"\x0a\x03run" + NAMESPACE_WIRE,
                b"\x0a\x05\x0a\x01c\x38\x06\x0a\x05\x0a\x01d\x38\x07"
                b"\x0a\x05\x0a\x01u\x38\x08\x0a\x05\x0a\x01f\x38\x01"
                b"\x0a\x05\x0a\x01?\x38\x63",
            ),
        ),
        (
            "gateway.v1.GatewayService",
            "CallTool",
            wire_reply(
                b'\x0a\x06public\x12\x04tool\x1a\x07{"x":1}' + NAMESPACE_WIRE,
                bytes((10, len(TOOL_RESULT))) + TOOL_RESULT,
            ),
        ),
        (
            "gateway.v1.GatewayService",
            "ListManagedMcpTargets",
            wire_reply(
                NAMESPACE_WIRE,
                b"\x0a\x14\x0a\x04echo\x1a\x0c\x0a\x04peer\x12\x04echo"
                b"\x0a\x1a\x0a\x06format\x12\x02r1\x22\x0c\x0a\x03fmt\x12\x05build",
            ),
        ),
        (
            "inbox.v1.InboxService",
            "Publish",
            grpc.unary_unary_rpc_method_handler(
                reject_duplicate,
            ),
        ),
        (
            "workspace.v1.WorkspaceService",
            "RunCommand",
            wire_reply(
                b"\x0a\x05space\x12\x04echo\x12\x01x\x1a\x0e\x0a\x05TOKEN\x12\x05fixed"
                + NAMESPACE_WIRE,
                b"\x08\x17",
            ),
        ),
        (
            "workspace.v1.WorkspaceService",
            "InspectWorkspace",
            wire_reply(
                b"\x0a\x05space\x10\x01" + NAMESPACE_WIRE,
                bytes.fromhex(
                    "0a1f0a0573706163651207666978747572651a0b088180808080808010100b2001"
                    "120b088180808080808010100c1a0f084d120b088180808080808010100d"
                ),
            ),
        ),
    )
    with ThreadPoolExecutor(max_workers=1) as workers:
        server = grpc.server(workers)
        server.add_generic_rpc_handlers(
            tuple(
                grpc.method_handlers_generic_handler(service, {method: handler})
                for service, method, handler in services
            )
        )
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        try:
            target = f"127.0.0.1:{port}"
            with grpc.insecure_channel(target) as channel:
                verify_calls(channel)
            asyncio.run(verify_gateway(target))
        finally:
            server.stop(0).wait(timeout=5)
    verify_split(services)
    print(
        "Installed wheel: typed services, split routing and namespaced gRPC bindings verified"
    )


if __name__ == "__main__":
    main()
