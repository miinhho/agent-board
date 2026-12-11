from __future__ import annotations

if not __debug__:
    raise SystemExit(
        "SDK verification requires assertions; disable Python optimization"
    )

import json
import os
from datetime import timedelta
from functools import partial
from pathlib import Path
from time import monotonic, sleep
from urllib.parse import urlencode
from urllib.request import urlopen
from uuid import uuid4

import grpc

from agent_board import (
    A2ACardReceipt,
    AgentBoard,
    Capability,
    ConfiguredGrantPage,
    ConfiguredGrantPrincipal,
    DeliveryDetail,
    DeliverySummary,
    Grant,
    ManagedMcpUpstreamUse,
    ManagedMcpUpstreamUsesPage,
    Protocol,
    Publisher,
    RoleOptions,
    RunPart,
    RunSizeLimitError,
    SubscriptionSummary,
    TaskSpec,
    ToolBinding,
    Upstream,
    VirtualServer,
    WorkspaceCreatePolicySpec,
    WorkspaceProviderObservationStatus,
    WorkspaceSummary,
)
from agent_board.execution.v1.workload_assignment_pb2 import (
    WORKLOAD_ASSIGNMENT_ACTION_CLEAR,
    WORKLOAD_ASSIGNMENT_ACTION_SET,
    WorkloadAssignment,
)


def expect_status(expected, rpc, *args, **options):
    try:
        rpc(*args, **options)
    except grpc.RpcError as error:
        if error.code() != expected:
            raise
    else:
        raise AssertionError(f"RPC succeeded; expected {expected.name}")


def verify_workload_assignment() -> None:
    namespace = "sdk-assignment"
    token = os.environ["AGENT_BOARD_ASSIGNMENT_TOKEN"]
    assert token != "wrong-default"
    with AgentBoard(
        "127.0.0.1:1",
        "wrong-default",
        namespace=namespace,
        insecure=True,
        timeout=5,
        execution=RoleOptions(
            target=os.environ["AGENT_BOARD_ASSIGNMENT_ENDPOINT"], token=token
        ),
    ) as agent:
        execution = agent.execution
        initial = WorkloadAssignment(
            namespace=namespace, owner_id="owner", workload_id="", revision=0
        )
        assert execution.get_workload_assignment("owner") == initial
        assigned = execution.set_workload_assignment(
            "owner", "workload", request_id="set-initial", expected_revision=0
        )
        assert assigned.action == WORKLOAD_ASSIGNMENT_ACTION_SET
        assert assigned.request_id == "set-initial" and assigned.expected_revision == 0
        assert assigned.assignment == WorkloadAssignment(
            namespace=namespace, owner_id="owner", workload_id="workload", revision=1
        )
        cleared = execution.clear_workload_assignment(
            "owner", request_id="clear-workload", expected_revision=1
        )
        assert cleared.action == WORKLOAD_ASSIGNMENT_ACTION_CLEAR
        assert cleared.request_id == "clear-workload" and cleared.expected_revision == 1
        assert cleared.assignment == WorkloadAssignment(
            namespace=namespace, owner_id="owner", workload_id="", revision=2
        )
        expect_status(
            grpc.StatusCode.ABORTED,
            execution.clear_workload_assignment,
            "owner",
            request_id="stale-clear",
            expected_revision=1,
        )


def verify_workspace_create_policy() -> None:
    namespace = os.environ["AGENT_BOARD_POLICY_NAMESPACE"]
    address = os.environ["AGENT_BOARD_POLICY_ADDRESS"]
    ca = os.environ["AGENT_BOARD_POLICY_CA"].encode()

    def client(ns: str, token_key: str) -> AgentBoard:
        return AgentBoard(
            address,
            os.environ[token_key],
            namespace=ns,
            root_certificates=ca,
            timeout=5,
        )

    initial = WorkspaceCreatePolicySpec(
        "policy:old", ("policy:old",), timedelta(minutes=1), timedelta(minutes=1)
    )
    updated = WorkspaceCreatePolicySpec(
        "policy:new", ("policy:new",), timedelta(minutes=2), timedelta(minutes=2)
    )
    with (
        client(namespace, "AGENT_BOARD_POLICY_OPERATOR") as operator,
        client(namespace, "AGENT_BOARD_POLICY_GUEST") as guest,
        client("east", "AGENT_BOARD_POLICY_OPERATOR") as other,
    ):
        workspaces = operator.workspaces
        assert workspaces.get_create_policy() is None
        expect_status(
            grpc.StatusCode.PERMISSION_DENIED,
            guest.workspaces.set_create_policy,
            "denied",
            0,
            updated,
        )
        expect_status(
            grpc.StatusCode.PERMISSION_DENIED,
            other.workspaces.set_create_policy,
            "wrong-namespace",
            0,
            updated,
        )
        assert workspaces.get_create_policy() is None, "denied mutation changed policy"
        first = workspaces.set_create_policy("initialize", 0, initial)
        assert (first.namespace, first.request_id, first.expected_revision) == (
            namespace,
            "initialize",
            0,
        )
        assert first.policy.revision == 1 and first.policy.spec == initial
        second = workspaces.set_create_policy("update", first.policy.revision, updated)
        assert second.policy.revision == 2 and second.policy.spec == updated
        assert workspaces.set_create_policy("initialize", 0, initial) == first
        assert workspaces.get_create_policy() == second.policy
    print(
        "Installed Python SDK: Workspace policy authorization, no-write, and exact replay verified"
    )


def verify_gateway(agent: AgentBoard, consumer: AgentBoard, prefix: str) -> None:
    gateway = agent.gateway
    arguments = {"text": "python"}
    result = gateway.capabilities.invoke("echo", "r1", arguments)
    assert not result.failed and result.output == arguments
    alias = gateway.tools.call("sdk-tools", "echo", arguments)
    assert (
        not alias.is_error and alias.structured_content == arguments and alias.content
    )
    assert any(block.get("type") == "text" for block in alias.content), alias
    failed = gateway.capabilities.invoke("fail", "r1", arguments)
    assert failed.failed and failed.output is not None, failed
    failed_alias = gateway.tools.call("sdk-tools", "fail", arguments)
    assert failed_alias.is_error and failed_alias.content, failed_alias
    expect_status(
        grpc.StatusCode.NOT_FOUND, gateway.tools.call, "sdk-tools", "missing", {}
    )
    expect_status(
        grpc.StatusCode.NOT_FOUND, gateway.capabilities.invoke, "missing", "r1", {}
    )
    assert "sdk-tools" in gateway.admin.virtual_servers.list()
    assert {binding.alias for binding in gateway.tools.list("sdk-tools")} >= {
        "echo",
        "fail",
    }
    assert {item.id for item in gateway.admin.capabilities.list()} >= {"echo", "fail"}
    first_use = gateway.admin.upstreams.list_uses("sdk-upstream", page_size=1)
    assert first_use.uses == (
        ManagedMcpUpstreamUse("echo", "r1", "echo", "sdk-tools", "echo"),
    )
    assert first_use.next_page_token and not first_use.unused
    next_use = gateway.admin.upstreams.list_uses(
        "sdk-upstream", page_token=first_use.next_page_token, page_size=1
    )
    assert next_use == ManagedMcpUpstreamUsesPage(
        (ManagedMcpUpstreamUse("fail", "r1", "fail", "sdk-tools", "fail"),), "", False
    )
    grant_fixture = f"{prefix}-grant-saved"
    saved = ToolBinding(alias="saved", capability_id=grant_fixture, revision="")
    gateway.admin.capabilities.put(
        Capability(
            id=grant_fixture,
            revision="",
            permission=grant_fixture,
            protocol=Protocol.MCP,
            upstream_id="sdk-upstream",
            upstream_tool="echo",
        )
    )
    gateway.admin.virtual_servers.create(VirtualServer(grant_fixture, (saved,)))
    gateway.admin.grants.allow(Grant("workload", "py-grantee", grant_fixture))
    assert gateway.admin.grants.for_saved_binding(
        grant_fixture, saved, page_size=1
    ) == ConfiguredGrantPage(
        grant_fixture, (ConfiguredGrantPrincipal("workload", "py-grantee"),), ""
    )
    upstream = Upstream(
        f"{prefix}-upstream", "https://example.invalid/mcp", Protocol.MCP
    )
    expect_status(
        grpc.StatusCode.PERMISSION_DENIED,
        consumer.gateway.admin.upstreams.put,
        upstream,
    )
    expect_status(
        grpc.StatusCode.PERMISSION_DENIED, consumer.gateway.admin.upstreams.list
    )
    gateway.admin.upstreams.put(upstream)
    assert upstream in gateway.admin.upstreams.list()
    expect_status(
        grpc.StatusCode.PERMISSION_DENIED,
        consumer.gateway.admin.upstreams.register_a2a_card,
        "sdk-a2a-card",
    )
    card_upstream = Upstream(
        "sdk-a2a-card", os.environ["AGENT_BOARD_VERIFY_CARD_ENDPOINT"], Protocol.A2A
    )
    assert gateway.admin.upstreams.register_a2a_card("sdk-a2a-card") == A2ACardReceipt(
        card_upstream, streaming=True, push=False
    )
    assert card_upstream in gateway.admin.upstreams.list()

    servers = gateway.admin.virtual_servers
    name = f"{prefix}-publication"
    original = VirtualServer(name, (ToolBinding("echo", "echo", "r1"),))
    winner = VirtualServer(name, (ToolBinding("winner", "echo", "r1"),))
    servers.create(original)
    assert name in servers.list_managed()
    before = servers.get_managed(name)
    assert before.content_tag and before.virtual_server == original
    expect_status(
        grpc.StatusCode.PERMISSION_DENIED,
        consumer.gateway.admin.virtual_servers.get_managed,
        name,
    )
    expect_status(grpc.StatusCode.ALREADY_EXISTS, servers.create, winner)
    servers.replace(winner, before.content_tag)
    expect_status(
        grpc.StatusCode.ABORTED, servers.replace, original, before.content_tag
    )
    after = servers.get_managed(name)
    assert after.virtual_server == winner
    assert after.content_tag and after.content_tag != before.content_tag
    assert Grant("user", "sdk-consumer", "echo") in gateway.admin.grants.list()
    published = gateway.tools.call(name, "winner", arguments)
    assert not published.is_error and published.structured_content == arguments


def verify_inbox(
    agent: AgentBoard, consumer: AgentBoard, prefix: str
) -> tuple[str, str]:
    expect_status(
        grpc.StatusCode.UNIMPLEMENTED, agent.inbox.list_subscription_workloads
    )
    topic, subscription, message_id = (
        f"{prefix}-{suffix}" for suffix in ("topic", "sub", "msg")
    )
    limit = 16 * 1024
    payload = b"\x00\xff\x80\x41" * (limit // 4) + b"tail"
    registered = agent.inbox.register_subscription_with_receipt(
        topic, subscription, "sdk-worker"
    )
    assert registered.subscription_id == subscription
    consumer.inbox.subscribe(f"{topic}-legacy", f"{subscription}-legacy")
    subs = agent.inbox.list_subscriptions(page_size=1)
    assert subs.subscriptions == (
        SubscriptionSummary(subscription, topic, "sdk-worker", False, False),
    )
    assert subs.next_after_subscription_id == subscription
    tail = agent.inbox.list_subscriptions(
        after_subscription_id=subs.next_after_subscription_id, page_size=1
    )
    assert tuple(sub.subscription_id for sub in tail.subscriptions) == (
        f"{subscription}-legacy",
    )
    assert tail.next_after_subscription_id == ""
    assert (
        agent.inbox.search_subscriptions(
            subscription_id=f"{subscription}-legacy",
            topic=f"{topic}-legacy",
            page_size=1,
        )
        == tail
    )
    assert not agent.inbox.search_subscriptions(
        subscription_id=f"{subscription}-legacy", topic=topic
    ).subscriptions
    assert consumer.inbox.claim(subscription) is None, "new subscription was not empty"
    receipt = agent.inbox.publish_with_receipt(topic, message_id, payload)
    assert receipt.message_id == message_id
    page = agent.inbox.list_deliveries(subscription, page_size=1)
    (pending,) = page.deliveries
    assert page.next_after_delivery_id == ""
    assert pending.delivery_id
    assert pending == DeliverySummary(
        pending.delivery_id, message_id, "sdk-consumer", "user", "pending", False, False
    )
    fanout = agent.inbox.list_publication_deliveries(receipt.message_id, page_size=1)
    (recipient,) = fanout.deliveries
    assert (recipient.delivery_id, recipient.subscription_id, recipient.state) == (
        pending.delivery_id,
        subscription,
        "pending",
    )
    assert not recipient.subscription_id_omitted and not fanout.next_after_delivery_id
    assert agent.inbox.get_delivery(
        subscription, pending.delivery_id
    ) == DeliveryDetail(pending, payload[:limit], True, "", False)
    assert (
        agent.inbox.search_deliveries(
            subscription, message_id=message_id, state="pending", page_size=1
        )
        == page
    )
    expect_status(grpc.StatusCode.PERMISSION_DENIED, agent.inbox.claim, subscription)
    delivery = consumer.inbox.claim(subscription)
    assert delivery is not None
    assert (delivery.message_id, delivery.payload) == (message_id, payload), delivery
    assert (delivery.publisher_subject_id, delivery.publisher_kind) == (
        "sdk-consumer",
        "user",
    ), delivery
    assert delivery.lease.namespace == "sdk-smoke", delivery.lease
    assert delivery.lease.subscription_id == subscription, delivery.lease
    assert delivery.lease.delivery_id == pending.delivery_id, delivery.lease
    delivery.ack()
    expect_status(grpc.StatusCode.FAILED_PRECONDITION, delivery.ack)
    assert consumer.inbox.claim(subscription) is None, "ACK did not empty subscription"
    agent.inbox.publish(topic, f"{message_id}-reject", payload)
    delivery = consumer.inbox.claim(subscription)
    assert delivery is not None and delivery.message_id == f"{message_id}-reject"
    delivery.reject("fixture rejection")
    rejected = agent.inbox.get_delivery(subscription, delivery.lease.delivery_id)
    assert agent.inbox.search_deliveries(
        subscription, state="rejected", page_size=1
    ).deliveries == (rejected.delivery,)
    assert not agent.inbox.search_deliveries(
        subscription, message_id=message_id, state="rejected"
    ).deliveries
    assert rejected.delivery.state == "rejected"
    assert rejected.rejection_reason == "fixture rejection"
    assert not rejected.rejection_reason_omitted
    page = agent.inbox.list_deliveries(subscription, page_size=1)
    (first,) = page.deliveries
    assert page.next_after_delivery_id == first.delivery_id
    tail = agent.inbox.list_deliveries(
        subscription, after_delivery_id=page.next_after_delivery_id, page_size=1
    )
    (last,) = tail.deliveries
    assert tail.next_after_delivery_id == ""
    assert {first.state, last.state} == {"acked", "rejected"}
    expect_status(grpc.StatusCode.FAILED_PRECONDITION, delivery.reject, "stale")
    assert consumer.inbox.claim(subscription) is None, (
        "reject did not empty subscription"
    )
    return topic, subscription


def active_attempt(agent: AgentBoard, run_id: str) -> str:
    deadline = monotonic() + 10
    while monotonic() < deadline:
        run = agent.execution.runs.get(run_id)
        if run.active_attempt_id:
            return run.active_attempt_id
        assert not run.terminal, run.state
        sleep(0.05)
    raise AssertionError(f"Run {run_id} never started an attempt")


def verify_execution(
    agent: AgentBoard,
    consumer: AgentBoard,
    space: str,
    prefix: str,
    user_token: str,
    workload_token: str,
) -> None:
    execution = agent.execution
    runs = execution.runs
    task_id, first, second = (
        os.environ["AGENT_BOARD_SDK_" + key] for key in ("TASK", "FIRST", "SECOND")
    )
    page = runs.list_ids(task_id, page_size=1)
    assert page.run_ids == (first,) and page.next_after_run_id
    page = runs.list_ids(task_id, after=page.next_after_run_id, page_size=1)
    assert page.run_ids == (second,) and not page.next_after_run_id
    assert tuple(runs.ids(task_id, page_size=1)) == (first, second)
    with runs.read(first, RunPart.INPUT) as chunks:
        assert b"".join(chunks) == bytes([0, 255, 128, 65]) * 65537

    spec = TaskSpec(space, ("program", "literal argument"))
    task = execution.tasks.create(f"{prefix}-task", spec)
    assert task.id and not task.initial_run_id, task
    stored = execution.tasks.get(task.id)
    assert stored == task and stored.spec.workspace_id == spec.workspace_id, stored
    assert stored.spec.argv == spec.argv and stored.spec.schedule == spec.schedule, (
        stored
    )
    assert not runs.list(task.id)
    task_page = execution.tasks.list(workspace_id=space)
    assert [(item.id, item.workspace_id) for item in task_page.tasks] == [
        (task.id, space)
    ]
    assert not execution.tasks.list(workspace_id=f"{space}-missing").tasks
    found = execution.tasks.search(workspace_id=space, executable_query=" OGRAM ")
    assert [item.id for item in found.tasks] == [task.id] and not found.next_page_token

    topic, subscription = f"{prefix}-signals", f"{prefix}-worker"
    consumer.inbox.subscribe(topic, subscription)
    program = execution.tasks.create(
        f"{prefix}-program",
        TaskSpec(
            space,
            ("sdk-wait-once",),
            signal_subscription_id=subscription,
            signal_publisher=Publisher("sdk-consumer", "user"),
        ),
    )
    payload = b"x" * (2 * 1024 * 1024 + 1)
    checkpoint = b"k" * (2 * 1024 * 1024)
    run = runs.start(program.id, f"{prefix}-run", payload)
    assert run.task_id == program.id and run.input == payload
    attempt = active_attempt(agent, run.id)
    wait_for_worker(run.id, attempt)
    wrong = execution.worker(run.id, attempt, token=workload_token)
    expect_status(
        grpc.StatusCode.PERMISSION_DENIED, wrong.checkpoint, b"must not write"
    )
    worker = execution.worker(run.id, attempt, token=user_token)
    worker.checkpoint(checkpoint)
    worker.prepare_wait("sdk-wake")
    worker.park("sdk-wake")
    expect_status(grpc.StatusCode.RESOURCE_EXHAUSTED, runs.get, run.id)
    summary = runs.summary(run.id)
    assert (summary.id, summary.task_id, summary.has_checkpoint) == (
        run.id,
        program.id,
        True,
    )
    page = runs.list_summaries(program.id)
    assert tuple(item.id for item in page.runs) == (run.id,)
    assert tuple((item.id, item.executable) for item in page.parents) == (
        (program.id, "sdk-wait-once"),
    )
    try:
        runs.wait(run.id, timeout=3, max_bytes=1024)
    except RunSizeLimitError as error:
        assert error.run_id == run.id and error.limit == 1024
    else:
        raise AssertionError("oversized Run passed the capped wait")
    try:
        runs.wait(run.id, timeout=0.25, poll_interval=0.05)
    except TimeoutError:
        pass
    except grpc.RpcError as error:
        assert (
            isinstance(error, grpc.Call)
            and error.code() == grpc.StatusCode.DEADLINE_EXCEEDED
        )
    else:
        raise AssertionError("unwoken Run already terminal")
    assert runs.attempts(run.id)[0].id == attempt
    agent.inbox.publish(
        topic,
        f"{prefix}-wake",
        json.dumps(
            {"run_id": run.id, "wait_key": "sdk-wake", "payload": {"ready": True}}
        ).encode(),
    )
    done = runs.wait(run.id, timeout=15, poll_interval=0.05)
    assert (done.id, done.state, done.exit_code) == (run.id, "succeeded", 0), done.state
    assert done.input == payload and done.checkpoint == checkpoint
    assert json.loads(done.signal_payload) == {"ready": True}
    attempts = runs.attempts(run.id)
    assert (
        len(attempts) == 2 and attempts[0].id == attempt and attempts[1].id != attempt
    ), attempts
    assert [item.number for item in attempts] == [1, 2]
    assert (attempts[0].resumed_as_attempt, attempts[0].retried_as_attempt) == (2, 0)
    expect_status(grpc.StatusCode.FAILED_PRECONDITION, worker.checkpoint, b"stale")

    cancel = runs.start(program.id, f"{prefix}-canceled")
    replay = runs.start_summary(program.id, f"{prefix}-canceled")
    assert replay.id == cancel.id
    wait_for_worker(cancel.id, active_attempt(agent, cancel.id))
    compact_cancel = runs.cancel_summary(cancel.id)
    assert (compact_cancel.id, compact_cancel.state) == (cancel.id, "canceled")
    assert compact_cancel.command_stop in {"pending", "confirmed", "unconfirmed"}
    assert runs.cancel(cancel.id).state == "canceled"
    assert runs.get(cancel.id).state == "canceled"


def wait_for_worker(run_id: str, attempt_id: str) -> None:
    query = urlencode({"run_id": run_id, "attempt_id": attempt_id})
    with urlopen(
        f"{os.environ['AGENT_BOARD_SDK_WORKER_STARTED_URL']}?{query}", timeout=5
    ) as barrier:
        assert barrier.status == 204


def main() -> None:
    endpoint = os.environ["AGENT_BOARD_SDK_ENDPOINT"]
    user_token = os.environ["AGENT_BOARD_SDK_TOKEN"]
    workload_token = os.environ["AGENT_BOARD_SDK_WORKLOAD_TOKEN"]
    assert user_token != workload_token, (
        "Inbox producer and consumer need distinct credentials"
    )
    prefix = f"python-{uuid4().hex}"
    roots = Path(os.environ["AGENT_BOARD_SDK_CA"]).read_bytes()
    with (
        AgentBoard(
            endpoint,
            user_token,
            namespace="sdk-smoke",
            root_certificates=roots,
            timeout=5,
            execution=RoleOptions(
                target=os.environ.get("AGENT_BOARD_SDK_EXECUTION_ENDPOINT")
            ),
        ) as agent,
        AgentBoard(
            endpoint,
            workload_token,
            namespace="sdk-smoke",
            root_certificates=roots,
            timeout=5,
        ) as consumer,
    ):
        verify_gateway(agent, consumer, prefix)
        verify_inbox(agent, consumer, prefix)
        split_inbox = os.environ.get("AGENT_BOARD_SDK_INBOX_ENDPOINT")
        if split_inbox:
            split_workload = partial(
                AgentBoard,
                split_inbox,
                workload_token,
                namespace="sdk-smoke",
                root_certificates=roots,
                timeout=5,
            )
            with (
                AgentBoard(
                    endpoint,
                    user_token,
                    namespace="sdk-smoke",
                    root_certificates=roots,
                    timeout=5,
                    inbox=RoleOptions(target=split_inbox),
                ) as split_agent,
                split_workload() as split_consumer,
            ):
                topic, subscription = verify_inbox(
                    split_agent, split_consumer, f"{prefix}-split"
                )
                message_id = f"{prefix}-split-close"
                split_agent.inbox.publish(topic, message_id, b"held across close")
                with split_workload() as lease_holder:
                    held = lease_holder.inbox.claim(subscription)
                    assert held is not None and held.message_id == message_id
                    assert held.lease.subscription_id == subscription
                    assert held.lease.delivery_id

                # Inspection reports active leases as pending. Claim detects release.
                assert split_consumer.inbox.claim(subscription) is None, (
                    "closing the workload client made its leased delivery eligible"
                )
                pending = split_agent.inbox.get_delivery(
                    subscription, held.lease.delivery_id
                ).delivery
                assert (pending.delivery_id, pending.message_id, pending.state) == (
                    held.lease.delivery_id,
                    message_id,
                    "pending",
                )
                assert split_agent.gateway.capabilities.invoke(
                    "echo", "r1", {"text": "split"}
                ).output == {
                    "text": "split",
                }

        with agent.workspaces.temporary(f"{prefix}-workspace") as space:
            assert (space.image, space.state) == ("sdk:fixture", "Running"), space
            assert space.expires_at is not None, space
            assert (space.expires_at.seconds, space.expires_at.nanos) == (
                int(os.environ["AGENT_BOARD_SDK_EXPIRY_SECONDS"]),
                int(os.environ["AGENT_BOARD_SDK_EXPIRY_NANOS"]),
            ), space
            assert agent.workspaces.get(space.id) == space
            inspected = agent.workspaces.inspect(space.id, observe_provider=True)
            observation = inspected.provider_observation
            assert inspected.workspace.id == space.id
            assert inspected.workspace.image == space.image
            assert inspected.workspace.recorded_expires_at == space.expires_at
            assert not inspected.workspace.deletion_recorded
            assert inspected.binding_read_at is not None
            assert observation.status is WorkspaceProviderObservationStatus.PRESENT
            assert observation.checked_at is not None
            assert observation.provider_state == space.state
            assert observation.provider_expires_at == space.expires_at
            seeded = os.environ["AGENT_BOARD_SDK_WORKSPACE"]
            first = agent.workspaces.list(page_size=1)
            (first_space,) = first.workspaces
            assert first.next_after_workspace_id == first_space.id, first
            last = agent.workspaces.list(
                after_workspace_id=first.next_after_workspace_id, page_size=1
            )
            (last_space,) = last.workspaces
            assert last.next_after_workspace_id == "", last
            assert first.workspaces + last.workspaces == tuple(
                WorkspaceSummary(id, "sdk:fixture", space.expires_at)
                for id in sorted((space.id, seeded))
            )
            assert not any(hasattr(item, "state") for item in (first_space, last_space))
            assert agent.workspaces.run(space.id, ["sdk-finish"]) == 0
            verify_execution(
                agent, consumer, space.id, prefix, user_token, workload_token
            )

            with agent.workspaces.command(space.id, ["sdk-cancel"]) as pending:
                with urlopen(
                    os.environ["AGENT_BOARD_SDK_COMMAND_STARTED_URL"], timeout=5
                ) as barrier:
                    assert barrier.status == 204
                assert pending.cancel(), (
                    "active Workspace command could not be canceled"
                )
                try:
                    pending.result()
                except grpc.FutureCancelledError:
                    pass
                else:
                    raise AssertionError("canceled Workspace command returned a result")
        expect_status(grpc.StatusCode.NOT_FOUND, agent.workspaces.get, space.id)
        recorded = agent.workspaces.inspect(space.id)
        assert (
            recorded.workspace.id == space.id and recorded.workspace.deletion_recorded
        )
        assert recorded.workspace.recorded_expires_at == space.expires_at
        assert (
            recorded.provider_observation.status
            is WorkspaceProviderObservationStatus.NOT_QUERIED
        )
        assert recorded.provider_observation.checked_at is None
        observed = agent.workspaces.inspect(space.id, observe_provider=True)
        assert observed.workspace == recorded.workspace
        assert (
            observed.provider_observation.status
            is WorkspaceProviderObservationStatus.ABSENT
        )
        assert observed.provider_observation.checked_at is not None
        remaining = agent.workspaces.list()
        assert [item.id for item in remaining.workspaces] == [seeded], remaining
        assert remaining.next_after_workspace_id == "", remaining

    print(
        "Installed Python SDK: live Gateway, Inbox, Workspace, and Execution verified"
    )


if __name__ == "__main__":
    if os.environ.get("AGENT_BOARD_ASSIGNMENT_VERIFY") == "1":
        verify_workload_assignment()
    elif os.environ.get("AGENT_BOARD_POLICY_VERIFY") == "1":
        verify_workspace_create_policy()
    else:
        main()
