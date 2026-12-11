from concurrent.futures import ThreadPoolExecutor

import grpc
import pytest

from agent_board import AgentBoard, RunSizeLimitError
from agent_board.execution.v1 import execution_pb2 as wire
from agent_board.execution.v1 import execution_pb2_grpc as grpc_wire


class OversizePeer(grpc_wire.ExecutionServiceServicer):
    def GetRun(self, request, context):
        context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, "unary limit")

    def ReadRun(self, request, context):
        assert request.part == wire.RUN_PART_FULL
        run_id = "another-run" if request.run_id == "mismatched" else request.run_id
        snapshot = wire.Run(
            id=run_id, state="succeeded", input=b"\xff" * 1024
        ).SerializeToString()
        yield wire.ReadRunResponse(data=snapshot[:100])
        yield wire.ReadRunResponse(data=snapshot[100:])
        if request.run_id == "broken":
            context.abort(grpc.StatusCode.UNAVAILABLE, "failed after the last bytes")


def test_wait_returns_only_complete_snapshots_within_budget():
    with ThreadPoolExecutor(max_workers=1) as workers:
        server = grpc.server(workers)
        grpc_wire.add_ExecutionServiceServicer_to_server(OversizePeer(), server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        try:
            with AgentBoard(
                f"127.0.0.1:{port}", "test", namespace="test", insecure=True, timeout=5
            ) as agent:
                runs = agent.execution.runs
                with pytest.raises(RunSizeLimitError):
                    runs.wait("clean", timeout=5, max_bytes=1024)
                assert (
                    runs.wait("clean", timeout=5, max_bytes=2048).input
                    == b"\xff" * 1024
                )
                with pytest.raises(
                    RuntimeError, match="full Run snapshot with the wrong ID"
                ):
                    runs.wait("mismatched", timeout=5, max_bytes=2048)
                with pytest.raises(grpc.RpcError) as failure:
                    runs.wait("broken", timeout=5, max_bytes=2048)
                assert isinstance(failure.value, grpc.Call)
                assert failure.value.code() == grpc.StatusCode.UNAVAILABLE
        finally:
            server.stop(0).wait(3)
