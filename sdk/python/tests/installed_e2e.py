"""Run explicitly against the provisioned services with an installed wheel."""

import os
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import grpc
import pytest

from agent_board import AgentBoard, RoleOptions, WorkspaceCreatePolicySpec
from agent_board.execution.v1.workload_assignment_pb2 import (
    WORKLOAD_ASSIGNMENT_ACTION_CLEAR,
    WORKLOAD_ASSIGNMENT_ACTION_SET,
    WorkloadAssignment,
)


def required_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        pytest.fail(f"Installed SDK E2E requires {name}")
    return value


def test_inbox_ack_and_live_lease_on_close() -> None:
    namespace = required_env("SDK_E2E_NAMESPACE")
    endpoint = required_env("SDK_INBOX_ENDPOINT")
    roots = Path(required_env("SDK_INBOX_CA")).read_bytes()
    operator_token = required_env("SDK_OPERATOR_TOKEN")
    worker_token = required_env("SDK_WORKLOAD_TOKEN")
    prefix = f"python-{uuid4().hex}"
    topic, subscription = f"{prefix}-topic", f"{prefix}-sub"
    message_id, payload = f"{prefix}-msg", b"\x00\xff\x80\x41"

    def worker_client() -> AgentBoard:
        return AgentBoard(
            endpoint,
            worker_token,
            namespace=namespace,
            root_certificates=roots,
            timeout=5,
        )

    with (
        AgentBoard(
            endpoint,
            operator_token,
            namespace=namespace,
            root_certificates=roots,
            timeout=5,
        ) as operator,
        worker_client() as worker,
    ):
        publisher = operator.inbox
        registered = publisher.register_subscription_with_receipt(
            topic, subscription, "worker"
        )
        assert registered.subscription_id == subscription
        assert worker.inbox.claim(subscription) is None

        receipt = publisher.publish_with_receipt(topic, message_id, payload)
        assert receipt.message_id == message_id
        with pytest.raises(grpc.RpcError) as denied:
            publisher.claim(subscription)
        assert denied.value.code() == grpc.StatusCode.PERMISSION_DENIED

        delivery = worker.inbox.claim(subscription)
        assert delivery is not None
        assert (delivery.message_id, delivery.payload) == (message_id, payload)
        assert (delivery.lease.namespace, delivery.lease.subscription_id) == (
            namespace,
            subscription,
        )
        delivery_id = delivery.lease.delivery_id
        assert delivery_id
        delivery.ack()
        observed = publisher.get_delivery(subscription, delivery_id).delivery
        assert (observed.delivery_id, observed.message_id, observed.state) == (
            delivery_id,
            message_id,
            "acked",
        )
        assert worker.inbox.claim(subscription) is None

        rejected_message = f"{prefix}-rejected"
        publisher.publish(topic, rejected_message, payload)
        rejected = worker.inbox.claim(subscription)
        assert rejected is not None and rejected.message_id == rejected_message
        rejected.reject("not accepted")
        rejected_id = rejected.lease.delivery_id
        detail = publisher.get_delivery(subscription, rejected_id)
        assert (detail.delivery.delivery_id, detail.delivery.state) == (
            rejected_id,
            "rejected",
        )
        assert detail.rejection_reason == "not accepted"
        first = publisher.list_deliveries(subscription, page_size=1)
        assert len(first.deliveries) == 1
        assert first.next_after_delivery_id == first.deliveries[0].delivery_id
        last = publisher.list_deliveries(
            subscription, after_delivery_id=first.next_after_delivery_id, page_size=1
        )
        assert len(last.deliveries) == 1 and not last.next_after_delivery_id
        assert {
            (row.delivery_id, row.state)
            for row in (*first.deliveries, *last.deliveries)
        } == {(delivery_id, "acked"), (rejected_id, "rejected")}

        held_message = f"{prefix}-held"
        publisher.publish(topic, held_message, payload)
        with worker_client() as holder:
            held = holder.inbox.claim(subscription)
            assert held is not None
            assert (held.message_id, held.payload) == (held_message, payload)
            held_id = held.lease.delivery_id
            assert held_id

        # Inspection reports active leases as pending; claim detects a release.
        assert worker.inbox.claim(subscription) is None
        pending = publisher.get_delivery(subscription, held_id).delivery
        assert (pending.delivery_id, pending.message_id, pending.state) == (
            held_id,
            held_message,
            "pending",
        )


def test_workload_assignment_compare_and_set() -> None:
    namespace = required_env("SDK_E2E_NAMESPACE")
    assignment_role = RoleOptions(
        target=required_env("SDK_ASSIGNMENT_ENDPOINT"),
        token=required_env("SDK_OPERATOR_TOKEN"),
        root_certificates=Path(required_env("SDK_ASSIGNMENT_CA")).read_bytes(),
    )
    with AgentBoard(
        "127.0.0.1:1",
        "wrong-default",
        namespace=namespace,
        insecure=True,
        execution=assignment_role,
        timeout=5,
    ) as operator:
        execution = operator.execution
        initial = WorkloadAssignment(namespace=namespace, owner_id="owner", revision=0)
        assert execution.get_workload_assignment("owner") == initial

        assigned = execution.set_workload_assignment(
            "owner", "worker", request_id="python-set", expected_revision=0
        )
        assert (assigned.action, assigned.request_id, assigned.expected_revision) == (
            WORKLOAD_ASSIGNMENT_ACTION_SET,
            "python-set",
            0,
        )
        active = WorkloadAssignment(
            namespace=namespace, owner_id="owner", workload_id="worker", revision=1
        )
        assert assigned.assignment == active

        with pytest.raises(grpc.RpcError) as stale:
            execution.clear_workload_assignment(
                "owner", request_id="python-stale", expected_revision=0
            )
        assert stale.value.code() == grpc.StatusCode.ABORTED
        assert execution.get_workload_assignment("owner") == active

        cleared = execution.clear_workload_assignment(
            "owner", request_id="python-clear", expected_revision=1
        )
        assert (cleared.action, cleared.request_id, cleared.expected_revision) == (
            WORKLOAD_ASSIGNMENT_ACTION_CLEAR,
            "python-clear",
            1,
        )
        empty = WorkloadAssignment(namespace=namespace, owner_id="owner", revision=2)
        assert cleared.assignment == empty
        assert execution.get_workload_assignment("owner") == empty


def test_workspace_create_policy_authorization_and_replay() -> None:
    namespace = required_env("SDK_POLICY_NAMESPACE")
    endpoint = required_env("SDK_POLICY_ENDPOINT")
    roots = Path(required_env("SDK_POLICY_CA")).read_bytes()
    operator_token = required_env("SDK_POLICY_OPERATOR_TOKEN")
    guest_token = required_env("SDK_POLICY_GUEST_TOKEN")

    def client(ns: str, token: str) -> AgentBoard:
        return AgentBoard(
            endpoint, token, namespace=ns, root_certificates=roots, timeout=5
        )

    initial = WorkspaceCreatePolicySpec(
        "policy:old", ("policy:old",), timedelta(minutes=1), timedelta(minutes=1)
    )
    updated = WorkspaceCreatePolicySpec(
        "policy:new", ("policy:new",), timedelta(minutes=2), timedelta(minutes=2)
    )
    with (
        client(namespace, operator_token) as operator,
        client(namespace, guest_token) as guest,
        client("east", operator_token) as other,
    ):
        workspaces = operator.workspaces
        assert workspaces.get_create_policy() is None
        with pytest.raises(grpc.RpcError) as denied:
            guest.workspaces.set_create_policy("denied", 0, updated)
        assert denied.value.code() == grpc.StatusCode.PERMISSION_DENIED
        with pytest.raises(grpc.RpcError) as wrong_namespace:
            other.workspaces.set_create_policy("wrong-namespace", 0, updated)
        assert wrong_namespace.value.code() == grpc.StatusCode.PERMISSION_DENIED
        assert workspaces.get_create_policy() is None

        first = workspaces.set_create_policy("initialize", 0, initial)
        assert (first.namespace, first.request_id, first.expected_revision) == (
            namespace,
            "initialize",
            0,
        )
        assert (first.policy.revision, first.policy.spec) == (1, initial)
        second = workspaces.set_create_policy("update", 1, updated)
        assert (second.policy.revision, second.policy.spec) == (2, updated)
        assert workspaces.set_create_policy("initialize", 0, initial) == first
        assert workspaces.get_create_policy() == second.policy
