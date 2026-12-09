from concurrent.futures import ThreadPoolExecutor
from queue import SimpleQueue

import grpc
import pytest

from agent_board import AgentBoard
from agent_board.execution.v1 import execution_pb2 as wire
from agent_board.execution.v1 import execution_pb2_grpc as grpc_wire


class RunIdsPeer(grpc_wire.ExecutionServiceServicer):
    def __init__(self):
        self.calls = SimpleQueue()

    def ListRunIds(self, request, context):
        call = (request.task_id, request.after_run_id, request.page_size)
        self.calls.put(call)
        if call == ("task", "", 1):
            return wire.ListRunIdsResponse(run_ids=["first"], next_after_run_id="first")
        if call == ("task", "first", 1):
            return wire.ListRunIdsResponse(run_ids=["second"])
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(call))


def test_ids_requests_pages_only_when_consumed():
    with ThreadPoolExecutor(max_workers=1) as workers:
        server = grpc.server(workers)
        peer = RunIdsPeer()
        grpc_wire.add_ExecutionServiceServicer_to_server(peer, server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        try:
            with AgentBoard(
                f"127.0.0.1:{port}", "test", namespace="test", insecure=True, timeout=5
            ) as agent:
                runs = agent.execution.runs
                early = runs.ids("task", page_size=1)
                assert peer.calls.empty()
                for run_id in early:
                    assert run_id == "first"
                    break
                assert peer.calls.get_nowait() == ("task", "", 1)
                assert peer.calls.empty()
                del early
                assert peer.calls.empty()

                all_ids = runs.ids("task", page_size=1)
                assert next(all_ids) == "first"
                assert peer.calls.get_nowait() == ("task", "", 1)
                assert peer.calls.empty()
                assert next(all_ids) == "second"
                assert peer.calls.get_nowait() == ("task", "first", 1)
                with pytest.raises(StopIteration):
                    next(all_ids)
                assert peer.calls.empty()
        finally:
            server.stop(0).wait(3)
