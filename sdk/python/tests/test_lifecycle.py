from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import grpc
import pytest

from agent_board import AgentBoard, WorkspaceCleanupError
from agent_board.workspace.v1 import workspace_pb2, workspace_pb2_grpc


class WorkspacePeer(workspace_pb2_grpc.WorkspaceServiceServicer):
    def __init__(self):
        self.deleted = []
        self.workspace = workspace_pb2.Workspace(id="space", image="sample")

    def CreateWorkspace(self, request, context):
        if request.operation_id == "ambiguous":
            context.abort(grpc.StatusCode.UNAVAILABLE, "ambiguous create")
        return workspace_pb2.CreateWorkspaceResponse(workspace=self.workspace)

    def DeleteWorkspace(self, request, context):
        self.deleted.append((request.workspace_id, context.time_remaining()))
        context.abort(grpc.StatusCode.PERMISSION_DENIED, "cannot delete")

    def RunCommand(self, request, context):
        if request.workspace_id != "space":
            context.abort(grpc.StatusCode.NOT_FOUND, "unknown workspace")
        return workspace_pb2.RunCommandResponse(exit_code=42)


@contextmanager
def peer():
    with ThreadPoolExecutor(max_workers=1) as workers:
        server = grpc.server(workers)
        workspace = WorkspacePeer()
        workspace_pb2_grpc.add_WorkspaceServiceServicer_to_server(workspace, server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        try:
            yield workspace, f"127.0.0.1:{port}"
        finally:
            server.stop(0).wait(3)


def test_temporary_uses_fresh_cleanup_deadline_and_keeps_both_errors():
    with (
        peer() as (service, target),
        AgentBoard(target, "test", namespace="test", insecure=True, timeout=5) as agent,
    ):
        primary = ZeroDivisionError("user operation")
        with (
            pytest.raises(WorkspaceCleanupError) as failure,
            agent.workspaces.temporary(
                "new",
                cleanup_timeout=2,
            ) as space,
        ):
            assert agent.workspaces.run(space.id, ["direct"]) == 42
            raise primary
        assert failure.value.workspace_id == "space"
        assert failure.value.primary is primary
        assert isinstance(failure.value.cleanup, grpc.Call)
        assert failure.value.cleanup.code() == grpc.StatusCode.PERMISSION_DENIED
        [(space_id, remaining)] = service.deleted
        assert space_id == "space" and 0 < remaining < 3


def test_ambiguous_create_does_not_delete_and_close_does_not_manage_workspaces():
    with peer() as (service, target):
        with AgentBoard(
            target, "test", namespace="test", insecure=True, timeout=5
        ) as agent:
            with (
                pytest.raises(grpc.RpcError) as failure,
                agent.workspaces.temporary("ambiguous"),
            ):
                pytest.fail("ambiguous creation entered temporary scope")
            assert isinstance(failure.value, grpc.Call)
            assert failure.value.code() == grpc.StatusCode.UNAVAILABLE
            space = agent.workspaces.create("persistent")
        assert service.deleted == []
        with pytest.raises(RuntimeError, match="AgentBoard is closed"):
            agent.workspaces.delete(space.id)
        with pytest.raises(RuntimeError, match="AgentBoard is closed"):
            agent.inbox.claim("never-used")
        with AgentBoard(
            target, "another-token", namespace="test", insecure=True, timeout=5
        ) as another:
            assert another.workspaces.run(space.id, ["still-there"]) == 42
