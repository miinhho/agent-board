use std::{env, error::Error, fs, time::Duration};

use agent_board_sdk::{
    AgentBoard, AgentBoardOptions, ConnectionOptions, RoleOptions, TlsOptions, WorkloadAssignment,
    WorkloadAssignmentAction, WorkspaceCreatePolicySpec,
};
use tonic::Code;

type Check = Result<(), Box<dyn Error>>;

fn setting(name: &str) -> String {
    let value = env::var(name).unwrap_or_else(|err| panic!("{name}: {err}"));
    assert!(!value.is_empty(), "{name} must not be empty");
    value
}

fn connection(endpoint: &str, ca: &str, token: &str) -> ConnectionOptions {
    let mut options =
        ConnectionOptions::new(format!("https://{}", setting(endpoint)), setting(token));
    options.tls =
        TlsOptions::custom_ca(fs::read(setting(ca)).unwrap_or_else(|err| panic!("{ca}: {err}")));
    options.timeout = Duration::from_secs(5);
    options
}

#[tokio::test]
#[ignore = "requires the real SDK fixture"]
async fn inbox() -> Check {
    let namespace = setting("SDK_E2E_NAMESPACE");
    let connect = |token| {
        AgentBoard::new(
            &namespace,
            connection("SDK_INBOX_ENDPOINT", "SDK_INBOX_CA", token),
        )
    };
    let operator = connect("SDK_OPERATOR_TOKEN")?;
    let workload = connect("SDK_WORKLOAD_TOKEN")?;
    let publisher = operator.inbox();
    let consumer = workload.inbox();
    let (topic, subscription, message) = ("rust-topic", "rust-subscription", "rust-ack");
    let payload = vec![0, 255, 128, 10];

    let registered = publisher
        .register_subscription_with_receipt(topic, subscription, "worker")
        .await?;
    assert_eq!(registered.subscription_id, subscription);
    assert!(consumer.claim(subscription).await?.is_none());
    let receipt = publisher
        .publish_with_receipt(topic, message, payload.clone())
        .await?;
    assert_eq!(receipt.message_id, message);
    assert_eq!(
        publisher
            .claim(subscription)
            .await
            .expect_err("operator must not claim the worker's delivery")
            .code(),
        Some(Code::PermissionDenied)
    );
    let claimed = consumer
        .claim(subscription)
        .await?
        .expect("published delivery");
    assert_eq!(claimed.message_id, message);
    assert_eq!(claimed.payload, payload);
    assert_eq!(claimed.namespace(), namespace);
    assert_eq!(claimed.subscription_id(), subscription);
    assert!(claimed.expires_at().is_some());
    let id = claimed.delivery_id();
    assert!(!id.is_empty());
    claimed.ack().await?;
    let acked = publisher.get_delivery(subscription, id).await?;
    assert_eq!(acked.delivery.delivery_id, id);
    assert_eq!(acked.delivery.message_id, message);
    assert_eq!(acked.delivery.state, "acked");
    assert_eq!(
        claimed.ack().await.unwrap_err().code(),
        Some(Code::FailedPrecondition)
    );

    let rejected_message = "rust-reject";
    let reason = "payload cannot be processed";
    publisher
        .publish(topic, rejected_message, payload.clone())
        .await?;
    let rejected_lease = consumer
        .claim(subscription)
        .await?
        .expect("delivery to reject");
    assert_eq!(rejected_lease.message_id, rejected_message);
    let rejected_id = rejected_lease.delivery_id();
    rejected_lease.reject(reason).await?;
    let rejected = publisher.get_delivery(subscription, rejected_id).await?;
    assert_eq!(rejected.delivery.delivery_id, rejected_id);
    assert_eq!(rejected.delivery.message_id, rejected_message);
    assert_eq!(rejected.delivery.state, "rejected");
    assert_eq!(rejected.rejection_reason, reason);
    assert!(!rejected.rejection_reason_omitted);

    let first = publisher.list_deliveries(subscription, None, 1).await?;
    assert_eq!(first.deliveries, [acked.delivery]);
    let cursor = first.next_after_delivery_id.as_deref();
    assert_eq!(cursor, Some(id));
    let second = publisher.list_deliveries(subscription, cursor, 1).await?;
    assert_eq!(second.deliveries, [rejected.delivery]);
    assert_eq!(second.next_after_delivery_id, None);

    let disposable = connect("SDK_WORKLOAD_TOKEN")?;
    let live_message = "rust-close-live-lease";
    publisher.publish(topic, live_message, payload).await?;
    let live = disposable
        .inbox()
        .claim(subscription)
        .await?
        .expect("delivery for disposable owner");
    assert_eq!(live.message_id, live_message);
    disposable.close();
    assert!(matches!(
        live.ack().await,
        Err(agent_board_sdk::Error::Closed)
    ));
    let detail = publisher
        .get_delivery(subscription, live.delivery_id())
        .await?;
    assert_eq!(detail.delivery.delivery_id, live.delivery_id());
    assert_eq!(detail.delivery.message_id, live_message);
    assert_eq!(detail.delivery.state, "pending");
    assert!(
        consumer.claim(subscription).await?.is_none(),
        "close released a live lease"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires the real SDK fixture"]
async fn assignment() -> Check {
    let namespace = setting("SDK_E2E_NAMESPACE");
    let endpoint = connection(
        "SDK_ASSIGNMENT_ENDPOINT",
        "SDK_ASSIGNMENT_CA",
        "SDK_OPERATOR_TOKEN",
    );
    let mut options = AgentBoardOptions::from(ConnectionOptions::new(
        "https://127.0.0.1:1",
        "wrong-default",
    ));
    options.execution = RoleOptions {
        endpoint: Some(endpoint.endpoint),
        credential: Some(endpoint.credential),
        tls: Some(endpoint.tls),
        timeout: Some(endpoint.timeout),
    };
    let app = AgentBoard::new(&namespace, options)?;
    let execution = app.execution();
    let owner = "owner";
    let expected = |workload: &str, revision| WorkloadAssignment {
        owner_id: owner.into(),
        namespace: namespace.clone(),
        workload_id: workload.into(),
        revision,
    };
    assert_eq!(
        execution.get_workload_assignment(owner).await?,
        expected("", 0)
    );

    let set = execution
        .set_workload_assignment(owner, "worker", "rust-set", 0)
        .await?;
    assert_eq!(set.action(), WorkloadAssignmentAction::Set);
    assert_eq!(set.request_id, "rust-set");
    assert_eq!(set.expected_revision, 0);
    assert_eq!(set.assignment, Some(expected("worker", 1)));
    assert_eq!(
        execution
            .clear_workload_assignment(owner, "rust-stale-clear", 0)
            .await
            .unwrap_err()
            .code(),
        Some(Code::Aborted)
    );
    assert_eq!(
        execution.get_workload_assignment(owner).await?,
        expected("worker", 1)
    );

    let clear = execution
        .clear_workload_assignment(owner, "rust-clear", 1)
        .await?;
    assert_eq!(clear.action(), WorkloadAssignmentAction::Clear);
    assert_eq!(clear.request_id, "rust-clear");
    assert_eq!(clear.expected_revision, 1);
    assert_eq!(clear.assignment, Some(expected("", 2)));
    assert_eq!(
        execution.get_workload_assignment(owner).await?,
        expected("", 2)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires the real Workspace policy fixture"]
async fn workspace_policy() -> Check {
    let namespace = setting("SDK_POLICY_NAMESPACE");
    let connect = |ns, token| {
        AgentBoard::new(
            ns,
            connection("SDK_POLICY_ENDPOINT", "SDK_POLICY_CA", token),
        )
    };
    let operator = connect(namespace.as_str(), "SDK_POLICY_OPERATOR_TOKEN")?;
    let guest = connect(namespace.as_str(), "SDK_POLICY_GUEST_TOKEN")?;
    let wrong_namespace = connect("east", "SDK_POLICY_OPERATOR_TOKEN")?;
    let spec = |image: &str, seconds| WorkspaceCreatePolicySpec {
        default_image: image.into(),
        allowed_images: vec![image.into()],
        default_ttl: Duration::from_secs(seconds),
        max_ttl: Duration::from_secs(seconds),
    };
    let initial = spec("policy:old", 60);
    let updated = spec("policy:new", 120);
    let workspaces = operator.workspaces();
    assert_eq!(workspaces.get_create_policy().await?, None);
    for (request_id, client) in [("denied", guest), ("wrong-namespace", wrong_namespace)] {
        assert_eq!(
            client
                .workspaces()
                .set_create_policy(request_id, 0, updated.clone())
                .await
                .unwrap_err()
                .code(),
            Some(Code::PermissionDenied)
        );
        assert_eq!(
            workspaces.get_create_policy().await?,
            None,
            "{request_id} mutated policy"
        );
    }

    let first = workspaces
        .set_create_policy("initialize", 0, initial.clone())
        .await?;
    assert_eq!(first.namespace, namespace);
    assert_eq!(first.request_id, "initialize");
    assert_eq!(first.expected_revision, 0);
    assert_eq!(first.policy.revision, 1);
    assert_eq!(first.policy.spec, initial);
    let second = workspaces
        .set_create_policy("update", 1, updated.clone())
        .await?;
    assert_eq!(second.policy.revision, 2);
    assert_eq!(second.policy.spec, updated);
    assert_eq!(
        workspaces
            .set_create_policy("initialize", 0, initial)
            .await?,
        first
    );
    assert_eq!(workspaces.get_create_policy().await?, Some(second.policy));
    Ok(())
}
