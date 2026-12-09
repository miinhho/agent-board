import math
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

import grpc

from agent_board import AgentBoard, RunPart
from agent_board.execution.v1 import execution_pb2, execution_pb2_grpc
from agent_board.gateway.v1 import gateway_pb2, gateway_pb2_grpc
from agent_board.workspace.v1 import workspace_pb2, workspace_pb2_grpc


class PausedRead(execution_pb2_grpc.ExecutionServiceServicer):
    def __init__(self):
        self.stopped = threading.Event()

    def ReadRun(self, request, context):
        if dict(context.invocation_metadata()).get("authorization") != "Bearer test":
            context.abort(grpc.StatusCode.UNAUTHENTICATED, "wrong caller")
        if request.run_id != "run" or request.part != execution_pb2.RUN_PART_INPUT:
            context.abort(grpc.StatusCode.NOT_FOUND, "no such run input")
        context.add_callback(self.stopped.set)
        yield execution_pb2.ReadRunResponse(data=b"first")
        self.stopped.wait(5)


class WorkspacePeer(workspace_pb2_grpc.WorkspaceServiceServicer):
    def GetWorkspace(self, request, context):
        if request.workspace_id == "malformed":
            return workspace_pb2.GetWorkspaceResponse()
        if request.workspace_id == "existing":
            return workspace_pb2.GetWorkspaceResponse(
                workspace=workspace_pb2.Workspace(id="existing", image="sample")
            )
        context.abort(grpc.StatusCode.NOT_FOUND, "workspace does not exist")


class GatewayPeer(gateway_pb2_grpc.GatewayServiceServicer):
    def CallTool(self, request, context):
        exponent = b"9" * 5000
        number = {
            "representable": (
                b"[0.0E+" + exponent + b",-0e-" + exponent + b",5e-324,-5e-324]"
            ),
            "underflow": b"1e-400",
            "negative-underflow": b"-0.1E-400",
            "overflow": b"1e400",
        }[request.alias]
        return gateway_pb2.CallToolResponse(
            result_json=b'{"content":[],"structuredContent":' + number + b"}"
        )


class AgentBoardTests(unittest.TestCase):
    def test_gateway_tool_result_preserves_representable_floats(self):
        with ThreadPoolExecutor() as pool:
            server = grpc.server(pool)
            gateway_pb2_grpc.add_GatewayServiceServicer_to_server(GatewayPeer(), server)
            port = server.add_insecure_port("127.0.0.1:0")
            server.start()
            try:
                with AgentBoard(
                    f"127.0.0.1:{port}",
                    "test",
                    namespace="test",
                    insecure=True,
                    timeout=5,
                ) as client:
                    tools = client.gateway.tools
                    values = tools.call("test", "representable", {}).structured_content
                    smallest_subnormal = float.fromhex("0x0.0000000000001p-1022")
                    self.assertEqual(
                        values, [0.0, -0.0, smallest_subnormal, -smallest_subnormal]
                    )
                    self.assertEqual(math.copysign(1.0, values[0]), 1.0)
                    self.assertEqual(math.copysign(1.0, values[1]), -1.0)
                    for alias, error in [
                        ("underflow", "underflows to zero"),
                        ("negative-underflow", "underflows to zero"),
                        ("overflow", "exceeds finite float range"),
                    ]:
                        with (
                            self.subTest(alias=alias),
                            self.assertRaisesRegex(ValueError, error),
                        ):
                            tools.call("test", alias, {})
            finally:
                server.stop(0).wait()

    def test_get_workspace_requires_resource_on_success(self):
        with ThreadPoolExecutor() as pool:
            server = grpc.server(pool)
            workspace_pb2_grpc.add_WorkspaceServiceServicer_to_server(
                WorkspacePeer(), server
            )
            port = server.add_insecure_port("127.0.0.1:0")
            server.start()
            try:
                with AgentBoard(
                    f"127.0.0.1:{port}",
                    "test",
                    namespace="test",
                    insecure=True,
                    timeout=5,
                ) as client:
                    found = client.workspaces.get("existing")
                    self.assertEqual((found.id, found.image), ("existing", "sample"))
                    with self.assertRaisesRegex(
                        RuntimeError, "GetWorkspace returned no workspace"
                    ):
                        client.workspaces.get("malformed")
                    with self.assertRaises(grpc.RpcError) as failure:
                        client.workspaces.get("absent")
                    self.assertEqual(
                        failure.exception.code(), grpc.StatusCode.NOT_FOUND
                    )
                    self.assertEqual(
                        failure.exception.details(), "workspace does not exist"
                    )
            finally:
                server.stop(0).wait()

    def test_partial_read_releases_stream_without_closing_client(self):
        with ThreadPoolExecutor() as pool:
            peer = PausedRead()
            server = grpc.server(pool)
            execution_pb2_grpc.add_ExecutionServiceServicer_to_server(peer, server)
            port = server.add_insecure_port("127.0.0.1:0")
            server.start()
            try:
                with AgentBoard(
                    f"127.0.0.1:{port}", "test", namespace="test", insecure=True
                ) as client:
                    with client.execution.runs.read("run", RunPart.INPUT) as chunks:
                        self.assertEqual(next(chunks), b"first")
                    self.assertTrue(
                        peer.stopped.wait(3), "peer still serving abandoned stream"
                    )
                    with (
                        self.assertRaises(grpc.RpcError) as failure,
                        client.execution.runs.read("missing", RunPart.INPUT) as chunks,
                    ):
                        next(chunks)
                    self.assertEqual(
                        failure.exception.code(), grpc.StatusCode.NOT_FOUND
                    )
            finally:
                server.stop(0).wait()
