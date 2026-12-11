use std::{
    collections::HashMap,
    env,
    error::Error,
    io::{self, BufRead, BufReader, Write},
    net::{SocketAddr, TcpStream},
    time::Duration,
};

use agent_board_sdk::execution::v1::WorkloadAssignmentAction;
use agent_board_sdk::workspace::v1::WorkspaceSummary as WireWorkspaceSummary;
use agent_board_sdk::{
    AgentBoard, AgentBoardOptions, Capability, CommandTarget, ConfiguredGrantPrincipal,
    ConnectionOptions, Credential, DeliveryState, Error as SdkError, Gateway, Grant, Inbox,
    ManagedMcpTarget, ManagedMcpTargetKind, ManagedMcpUpstreamUse, Protocol, RunPart, Runs,
    Schedule, ScheduleKind, SearchDeliveriesOptions, SearchSubscriptionsOptions, SignalPublisher,
    TaskSpec, TemporaryError, Timestamp, TlsOptions, ToolBinding, Upstream, VirtualServer,
    WaitOptions, WorkspaceCreatePolicySpec, WorkspaceInspectOptions, WorkspaceListOptions,
    WorkspaceProviderObservationStatus, WorkspaceSummary, Workspaces,
};
use futures_util::TryStreamExt;
use serde_json::{Value, json};
use tokio::time::Instant;
use tonic::Code;

type Check = Result<(), Box<dyn Error + Send + Sync>>;
const PAYLOAD: &[u8] = &[0, 255, 128, 10];
const POLL_INTERVAL: Duration = Duration::from_millis(25);

// Old raw consumers can still construct a summary without inspection fields.
const _: WireWorkspaceSummary = WireWorkspaceSummary {
    id: String::new(),
    image: String::new(),
    recorded_expires_at: None,
};

fn wait_for_command_start(url: &str) -> io::Result<()> {
    let (authority, path) = url
        .strip_prefix("http://")
        .and_then(|url| url.split_once('/'))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid command start URL"))?;
    let address: SocketAddr = authority
        .parse()
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
    let timeout = Duration::from_secs(5);
    let mut stream = TcpStream::connect_timeout(&address, timeout)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    write!(
        stream,
        "GET /{path} HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n"
    )?;
    let mut status = String::new();
    BufReader::new(stream).read_line(&mut status)?;
    assert_eq!(
        status.split_ascii_whitespace().nth(1),
        Some("204"),
        "Workspace command did not start: {status:?}"
    );
    Ok(())
}

async fn verify_gateway(gateway: Gateway, config: &ConnectionOptions) -> Check {
    let anonymous = AgentBoard::new(
        "sdk-smoke",
        ConnectionOptions {
            credential: Credential::Anonymous,
            ..config.clone()
        },
    )?;
    assert_eq!(
        anonymous
            .gateway()
            .admin()
            .upstreams()
            .list()
            .await
            .unwrap_err()
            .code(),
        Some(Code::Unauthenticated)
    );
    let untrusted = AgentBoard::new(
        "sdk-smoke",
        ConnectionOptions {
            tls: TlsOptions::default(),
            ..config.clone()
        },
    )?;
    assert!(
        untrusted
            .gateway()
            .admin()
            .upstreams()
            .list()
            .await
            .is_err()
    );
    let upstream = Upstream {
        id: "rust-upstream".into(),
        endpoint: "https://example.invalid/mcp".into(),
        protocol: Protocol::Mcp,
    };
    let admin = gateway.admin();
    let tools = gateway.tools();
    let capabilities = gateway.capabilities();
    let first_use = admin.upstreams().list_uses("sdk-upstream", None, 1).await?;
    assert_eq!(
        first_use.uses,
        vec![ManagedMcpUpstreamUse {
            capability_id: "echo".into(),
            revision: "r1".into(),
            upstream_tool: "echo".into(),
            publication_id: "sdk-tools".into(),
            alias: "echo".into(),
        }]
    );
    let first_token = first_use.next_page_token.expect("second use exists");
    assert!(!first_use.unused);
    let next_use = admin
        .upstreams()
        .list_uses("sdk-upstream", Some(&first_token), 1)
        .await?;
    assert_eq!(
        next_use.uses,
        vec![ManagedMcpUpstreamUse {
            capability_id: "fail".into(),
            revision: "r1".into(),
            upstream_tool: "fail".into(),
            publication_id: "sdk-tools".into(),
            alias: "fail".into(),
        }]
    );
    assert!(next_use.next_page_token.is_none() && !next_use.unused);
    let grant_fixture = "rust-grant-saved";
    let saved = ToolBinding {
        alias: "saved".into(),
        capability_id: grant_fixture.into(),
        revision: String::new(),
    };
    admin
        .capabilities()
        .put(Capability {
            id: grant_fixture.into(),
            revision: String::new(),
            permission: grant_fixture.into(),
            description: String::new(),
            protocol: Protocol::Mcp,
            upstream_id: "sdk-upstream".into(),
            upstream_tool: "echo".into(),
            command: None,
            input_schema: None,
            output_schema: None,
        })
        .await?;
    admin
        .virtual_servers()
        .create(VirtualServer {
            id: grant_fixture.into(),
            tools: vec![saved.clone()],
        })
        .await?;
    admin
        .grants()
        .allow(Grant {
            principal_kind: "workload".into(),
            subject_id: "rust-grantee".into(),
            permission: grant_fixture.into(),
        })
        .await?;
    let configured = admin
        .grants()
        .for_saved_binding(grant_fixture, &saved, None, 1)
        .await?;
    assert_eq!(configured.permission, grant_fixture);
    assert_eq!(
        configured.principals,
        vec![ConfiguredGrantPrincipal {
            principal_kind: "workload".into(),
            subject_id: "rust-grantee".into()
        }]
    );
    assert!(configured.next_page_token.is_none());
    admin.upstreams().put(upstream.clone()).await?;
    assert!(admin.upstreams().list().await?.contains(&upstream));
    let approved_card = admin.upstreams().register_a2a_card("sdk-a2a-card").await?;
    let approved_upstream = Upstream {
        id: "sdk-a2a-card".into(),
        endpoint: env::var("AGENT_BOARD_VERIFY_CARD_ENDPOINT")?,
        protocol: Protocol::A2a,
    };
    assert_eq!(approved_card.upstream, approved_upstream);
    assert!(approved_card.streaming && !approved_card.push);
    assert!(admin.upstreams().list().await?.contains(&approved_upstream));
    assert!(
        admin
            .virtual_servers()
            .list()
            .await?
            .iter()
            .any(|id| id == "sdk-tools")
    );
    assert!(
        tools
            .list("sdk-tools")
            .await?
            .iter()
            .any(|tool| tool.alias == "echo"
                && tool.capability_id == "echo"
                && tool.revision == "r1")
    );
    let mut echo = admin
        .capabilities()
        .list()
        .await?
        .into_iter()
        .find(|capability| capability.id == "echo" && capability.revision == "r1")
        .expect("the explicitly granted capability should be discoverable");
    echo.id = "rust-echo".into();
    echo.permission = "rust-echo-permission".into();
    let mut legacy = echo.clone();
    legacy.revision.clear();
    legacy.input_schema = None;
    legacy.output_schema = None;
    admin.capabilities().put(legacy).await?;
    let target = ManagedMcpTargetKind::McpUpstream {
        upstream_id: echo.upstream_id.clone(),
        tool: echo.upstream_tool.clone(),
    };
    admin.capabilities().put(echo).await?;
    let command = CommandTarget {
        id: "formatter".into(),
        revision: "build-1".into(),
    };
    admin
        .capabilities()
        .put(Capability {
            id: "rust-format".into(),
            revision: String::new(),
            upstream_id: String::new(),
            upstream_tool: String::new(),
            permission: "rust-format-permission".into(),
            description: String::new(),
            protocol: Protocol::Unspecified,
            command: Some(command.clone()),
            input_schema: None,
            output_schema: None,
        })
        .await?;
    let targets = admin.list_managed_mcp_targets().await?;
    for revision in ["", "r1"] {
        assert!(targets.contains(&ManagedMcpTarget {
            capability_id: "rust-echo".into(),
            revision: revision.into(),
            target: target.clone(),
        }));
    }
    assert!(targets.contains(&ManagedMcpTarget {
        capability_id: "rust-format".into(),
        revision: String::new(),
        target: ManagedMcpTargetKind::Command(command),
    }));
    let servers = admin.virtual_servers();
    let original = VirtualServer {
        id: "rust-tools".into(),
        tools: vec![ToolBinding {
            alias: "rust-echo".into(),
            capability_id: "rust-echo".into(),
            revision: "r1".into(),
        }],
    };
    let mut winner = original.clone();
    winner.tools[0].alias = "winner".into();
    servers.create(original.clone()).await?;
    assert!(servers.list_managed().await?.contains(&original.id));
    assert!(!servers.list().await?.contains(&original.id));
    let before = servers.get_managed(&original.id).await?;
    assert_eq!(before.virtual_server, original);
    assert!(!before.content_tag.is_empty());
    assert_eq!(
        servers.create(winner.clone()).await.unwrap_err().code(),
        Some(Code::AlreadyExists)
    );
    servers.replace(winner.clone(), &before.content_tag).await?;
    assert_eq!(
        servers
            .replace(original, &before.content_tag)
            .await
            .unwrap_err()
            .code(),
        Some(Code::Aborted)
    );
    let after = servers.get_managed(&winner.id).await?;
    assert_eq!(after.virtual_server, winner);
    assert!(!after.content_tag.is_empty());
    assert_ne!(after.content_tag, before.content_tag);
    let grant = Grant {
        principal_kind: "user".into(),
        subject_id: "sdk-consumer".into(),
        permission: "rust-echo-permission".into(),
    };
    admin.grants().allow(grant.clone()).await?;
    assert!(admin.grants().list().await?.contains(&grant));
    assert!(
        admin
            .virtual_servers()
            .list()
            .await?
            .iter()
            .any(|id| id == "rust-tools")
    );
    let published_input = json!({"text": "published"});
    let published = tools
        .call("rust-tools", "winner", published_input.as_object().unwrap())
        .await?;
    assert!(!published.is_error);
    assert_eq!(published.structured_content, Some(published_input));
    admin.grants().revoke(grant.clone()).await?;
    assert!(!admin.grants().list().await?.contains(&grant));
    assert!(
        !admin
            .virtual_servers()
            .list()
            .await?
            .iter()
            .any(|id| id == "rust-tools")
    );
    let input = json!({"text": "rust"});
    let arguments = input.as_object().unwrap();
    let alias = tools.call("sdk-tools", "echo", arguments).await?;
    assert!(!alias.is_error);
    assert_eq!(alias.structured_content, Some(input.clone()));
    assert!(alias.content.iter().any(|block| block["type"] == "text"));
    let direct = capabilities.invoke("echo", "r1", arguments).await?;
    assert!(!direct.failed);
    assert_eq!(direct.output, input);
    let failed_alias = tools.call("sdk-tools", "fail", arguments).await?;
    assert!(failed_alias.is_error);
    assert!(
        failed_alias
            .content
            .iter()
            .any(|block| block["text"] == "fixture tool failure")
    );
    let failed_direct = capabilities.invoke("fail", "r1", arguments).await?;
    assert!(failed_direct.failed);
    assert!(failed_direct.output.is_object());
    assert_eq!(
        tools
            .call("sdk-tools", "absent", arguments)
            .await
            .unwrap_err()
            .code(),
        Some(Code::NotFound)
    );
    assert_eq!(
        capabilities
            .invoke("absent", "r1", arguments)
            .await
            .unwrap_err()
            .code(),
        Some(Code::NotFound)
    );
    println!(
        "Gateway: TLS and bearer enforcement, discovery, alias/direct results, and RPC failures"
    );
    Ok(())
}

async fn verify_inbox(sender: Inbox, consumer: Inbox, disposable_owner: AgentBoard) -> Check {
    assert_eq!(
        sender
            .list_subscription_workloads(None, 1)
            .await
            .unwrap_err()
            .code(),
        Some(Code::Unimplemented)
    );
    let (topic, subscription) = ("rust-topic", "rust-subscription");
    const PREVIEW_LIMIT: usize = 16 * 1024;
    let mut payload = PAYLOAD.repeat(PREVIEW_LIMIT / PAYLOAD.len() + 1);
    payload[PREVIEW_LIMIT] = b'B';
    let registered = sender
        .register_subscription_with_receipt(topic, subscription, "sdk-worker")
        .await?;
    assert_eq!(registered.subscription_id, subscription);
    consumer
        .subscribe("rust-topic-legacy", "rust-subscription-legacy")
        .await?;
    let subs = sender.list_subscriptions(None, 1).await?;
    let [sub] = subs.subscriptions.as_slice() else {
        panic!("expected one subscription, got {subs:?}");
    };
    assert_eq!(sub.subscription_id, subscription);
    assert_eq!(sub.topic, topic);
    assert_eq!(sub.workload_id, "sdk-worker");
    assert!(!sub.topic_omitted && !sub.workload_id_omitted);
    assert_eq!(
        subs.next_after_subscription_id.as_deref(),
        Some(subscription)
    );
    let tail = sender
        .list_subscriptions(subs.next_after_subscription_id.as_deref(), 1)
        .await?;
    assert_eq!(tail.subscriptions.len(), 1);
    assert_eq!(
        tail.subscriptions[0].subscription_id,
        "rust-subscription-legacy"
    );
    assert!(tail.next_after_subscription_id.is_none());
    assert_eq!(
        sender
            .search_subscriptions(SearchSubscriptionsOptions {
                subscription_id: Some("rust-subscription-legacy"),
                topic: Some("rust-topic-legacy"),
                page_size: 1,
                ..Default::default()
            })
            .await?,
        tail
    );
    assert!(consumer.claim(subscription).await?.is_none());
    let receipt = sender
        .publish_with_receipt(topic, "rust-ack", payload.clone())
        .await?;
    assert_eq!(receipt.message_id, "rust-ack");
    let page = sender.list_deliveries(subscription, None, 1).await?;
    let [pending] = page.deliveries.as_slice() else {
        panic!("expected one pending delivery, got {page:?}");
    };
    assert!(page.next_after_delivery_id.is_none());
    assert!(!pending.delivery_id.is_empty());
    assert_eq!(pending.message_id, "rust-ack");
    assert_eq!(pending.publisher_subject_id, "sdk-consumer");
    assert_eq!(pending.publisher_kind, "user");
    assert_eq!(pending.state, "pending");
    assert!(!pending.message_id_omitted && !pending.publisher_subject_id_omitted);
    let fanout = sender
        .list_publication_deliveries(&receipt.message_id, None, 1)
        .await?;
    let [recipient] = fanout.deliveries.as_slice() else {
        panic!("expected one publication recipient, got {fanout:?}");
    };
    assert_eq!(recipient.delivery_id, pending.delivery_id);
    assert_eq!(recipient.subscription_id, subscription);
    assert_eq!(recipient.state, "pending");
    assert!(!recipient.subscription_id_omitted && fanout.next_after_delivery_id.is_none());
    assert_eq!(
        sender
            .search_deliveries(
                subscription,
                SearchDeliveriesOptions {
                    message_id: Some("rust-ack"),
                    state: Some(DeliveryState::Pending),
                    page_size: 1,
                    ..Default::default()
                },
            )
            .await?,
        page
    );
    let detail = sender
        .get_delivery(subscription, &pending.delivery_id)
        .await?;
    assert_eq!(&detail.delivery, pending);
    assert_eq!(detail.payload_preview, payload[..PREVIEW_LIMIT]);
    assert!(detail.payload_truncated);
    assert!(detail.rejection_reason.is_empty() && !detail.rejection_reason_omitted);
    assert_eq!(
        sender
            .claim(subscription)
            .await
            .expect_err("publisher claim on pending delivery must be denied")
            .code(),
        Some(Code::PermissionDenied)
    );
    let delivery = consumer
        .claim(subscription)
        .await?
        .expect("missing published delivery");
    assert_eq!(delivery.message_id, "rust-ack");
    assert_eq!(delivery.payload, payload);
    assert_eq!(delivery.namespace(), "sdk-smoke");
    assert_eq!(delivery.publisher.subject_id, "sdk-consumer");
    assert_eq!(delivery.publisher.kind, "user");
    assert_eq!(delivery.subscription_id(), subscription);
    assert_eq!(delivery.delivery_id(), pending.delivery_id);
    assert!(delivery.expires_at().is_some());
    delivery.ack().await?;
    assert_eq!(
        delivery.ack().await.unwrap_err().code(),
        Some(Code::FailedPrecondition)
    );
    sender
        .publish(topic, "rust-reject", PAYLOAD.to_vec())
        .await?;
    let delivery = consumer
        .claim(subscription)
        .await?
        .expect("missing delivery to reject");
    assert_eq!(delivery.message_id, "rust-reject");
    delivery.reject("intentionally rejected").await?;
    let rejected = sender
        .get_delivery(subscription, delivery.delivery_id())
        .await?;
    assert_eq!(rejected.delivery.state, "rejected");
    assert_eq!(rejected.rejection_reason, "intentionally rejected");
    assert!(!rejected.rejection_reason_omitted);
    let found = sender
        .search_deliveries(
            subscription,
            SearchDeliveriesOptions {
                state: Some(DeliveryState::Rejected),
                page_size: 1,
                ..Default::default()
            },
        )
        .await?;
    assert_eq!(found.deliveries, [rejected.delivery]);
    assert!(found.next_after_delivery_id.is_none());
    let page = sender.list_deliveries(subscription, None, 1).await?;
    assert_eq!(page.deliveries.len(), 1);
    let first = &page.deliveries[0];
    assert_eq!(
        page.next_after_delivery_id.as_deref(),
        Some(first.delivery_id.as_str())
    );
    let tail = sender
        .list_deliveries(subscription, page.next_after_delivery_id.as_deref(), 1)
        .await?;
    assert_eq!(tail.deliveries.len(), 1);
    assert!(tail.next_after_delivery_id.is_none());
    let mut states = [first.state.as_str(), tail.deliveries[0].state.as_str()];
    states.sort_unstable();
    assert_eq!(states, ["acked", "rejected"]);
    assert_eq!(
        delivery
            .reject("second rejection")
            .await
            .unwrap_err()
            .code(),
        Some(Code::FailedPrecondition)
    );
    assert!(consumer.claim(subscription).await?.is_none());

    let message = "rust-close-with-live-lease";
    sender.publish(topic, message, PAYLOAD.to_vec()).await?;
    let delivery = disposable_owner
        .inbox()
        .claim(subscription)
        .await?
        .expect("missing delivery for disposable owner");
    assert_eq!(delivery.message_id, message);
    disposable_owner.close();

    let detail = sender
        .get_delivery(subscription, delivery.delivery_id())
        .await?;
    assert_eq!(detail.delivery.delivery_id, delivery.delivery_id());
    assert_eq!(detail.delivery.message_id, message);
    assert_eq!(detail.delivery.state, "pending");
    // Inspection reports both queued and leased deliveries as pending.
    assert!(
        consumer.claim(subscription).await?.is_none(),
        "closing the disposable owner released its live lease"
    );
    println!(
        "Inbox: operator registration, publisher claim denial, paged inspection, binary preview, exact lease settlement, and close preserving a live lease"
    );
    Ok(())
}

async fn verify_seeded_history(runs: &Runs) -> Check {
    let task_id = env::var("AGENT_BOARD_SDK_TASK")?;
    let first = env::var("AGENT_BOARD_SDK_FIRST")?;
    let second = env::var("AGENT_BOARD_SDK_SECOND")?;
    let ids: Vec<String> = runs.ids(&task_id, 1).try_collect().await?;
    assert_eq!(ids, [first.as_str(), second.as_str()]);
    let page = runs.list_ids(&task_id, Some(&first), 1).await?;
    assert_eq!(page.run_ids, [second]);
    assert!(page.next_after_run_id.is_none());
    let mut chunks = std::pin::pin!(runs.read(&first, RunPart::Input).await?);
    let mut input = Vec::new();
    while let Some(chunk) = chunks.try_next().await? {
        input.extend(chunk);
    }
    assert_eq!(input, [0, 255, 128, 65].repeat(65537));
    assert_eq!(runs.get(&first).await?.input, input);
    let runs = runs.list(&task_id).await?;
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0].input, input);
    Ok(())
}

async fn verify_workspaces(workspaces: &Workspaces, config: &ConnectionOptions) -> Check {
    let space = workspaces.create("rust-workspace", None, None).await?;
    assert_eq!(space.image, "sdk:fixture");
    assert_eq!(space.state, "Running");
    assert_eq!(
        space.expires_at,
        Some(Timestamp {
            seconds: env::var("AGENT_BOARD_SDK_EXPIRY_SECONDS")?.parse()?,
            nanos: env::var("AGENT_BOARD_SDK_EXPIRY_NANOS")?.parse()?,
        })
    );
    assert_eq!(workspaces.get(&space.id).await?, space);
    let observe = WorkspaceInspectOptions {
        observe_provider: true,
    };
    let inspected = workspaces.inspect(&space.id, observe).await?;
    assert_eq!(inspected.workspace.id, space.id);
    assert_eq!(inspected.workspace.image, space.image);
    assert_eq!(inspected.workspace.recorded_expires_at, space.expires_at);
    assert!(!inspected.workspace.deletion_recorded);
    assert!(inspected.binding_read_at.is_some());
    assert_eq!(
        inspected.provider_observation.status,
        WorkspaceProviderObservationStatus::Present
    );
    assert!(inspected.provider_observation.checked_at.is_some());
    assert_eq!(inspected.provider_observation.provider_state, space.state);
    assert_eq!(
        inspected.provider_observation.provider_expires_at,
        space.expires_at
    );
    let seeded = env::var("AGENT_BOARD_SDK_WORKSPACE")?;
    let options = WorkspaceListOptions {
        page_size: 1,
        ..Default::default()
    };
    let first = workspaces.list(options).await?;
    assert_eq!(first.workspaces.len(), 1);
    assert_eq!(
        first.next_after_workspace_id.as_deref(),
        Some(first.workspaces[0].id.as_str())
    );
    let last = workspaces
        .list(WorkspaceListOptions {
            after_workspace_id: first.next_after_workspace_id.as_deref(),
            ..options
        })
        .await?;
    assert_eq!(last.workspaces.len(), 1);
    assert_eq!(last.next_after_workspace_id, None);
    let mut ids = [space.id.as_str(), seeded.as_str()];
    ids.sort_unstable();
    assert_eq!(
        first
            .workspaces
            .into_iter()
            .chain(last.workspaces)
            .collect::<Vec<_>>(),
        ids.map(|id| WorkspaceSummary {
            id: id.into(),
            image: "sdk:fixture".into(),
            recorded_expires_at: space.expires_at,
        })
    );
    assert_eq!(
        workspaces
            .run(&space.id, vec!["sdk-finish".into()], HashMap::new())
            .await?,
        0
    );
    let started_url = env::var("AGENT_BOARD_SDK_COMMAND_STARTED_URL")?;
    let command_client = workspaces.clone();
    let workspace_id = space.id.clone();
    let command_task = tokio::spawn(async move {
        command_client
            .run(&workspace_id, vec!["sdk-cancel".into()], HashMap::new())
            .await
    });
    tokio::task::spawn_blocking(move || wait_for_command_start(&started_url)).await??;
    command_task.abort();
    assert!(
        command_task
            .await
            .expect_err("RunCommand finished before cancellation")
            .is_cancelled()
    );
    workspaces.delete(&space.id).await?;
    assert_eq!(
        workspaces.get(&space.id).await.unwrap_err().code(),
        Some(Code::NotFound)
    );
    let recorded = workspaces.inspect(&space.id, Default::default()).await?;
    assert_eq!(recorded.workspace.id, space.id);
    assert!(recorded.workspace.deletion_recorded);
    assert_eq!(recorded.workspace.recorded_expires_at, space.expires_at);
    assert_eq!(
        recorded.provider_observation.status,
        WorkspaceProviderObservationStatus::NotQueried
    );
    assert_eq!(recorded.provider_observation.checked_at, None);
    let observed = workspaces.inspect(&space.id, observe).await?;
    assert_eq!(observed.workspace, recorded.workspace);
    assert_eq!(
        observed.provider_observation.status,
        WorkspaceProviderObservationStatus::Absent
    );
    assert!(observed.provider_observation.checked_at.is_some());
    let operation_id = "rust-lost-create-reply";
    let image = Some("sdk:lost-create-reply");
    let failure = workspaces
        .temporary(
            operation_id,
            image,
            None,
            async |_| -> Result<(), SdkError> {
                panic!("temporary operation ran without a Workspace ID");
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(failure, TemporaryError::Create { operation_id: recorded, source }
        if recorded == operation_id && source.code() == Some(Code::FailedPrecondition))
    );
    let reconciled = workspaces.create(operation_id, image, None).await?;
    assert_eq!(Some(reconciled.image.as_str()), image);
    workspaces.delete(&reconciled.id).await?;

    let remaining = workspaces.list(WorkspaceListOptions::default()).await?;
    assert_eq!(
        remaining
            .workspaces
            .iter()
            .map(|item| item.id.as_str())
            .collect::<Vec<_>>(),
        [seeded.as_str()]
    );
    assert_eq!(remaining.next_after_workspace_id, None);
    let temporary_id = workspaces
        .temporary("rust-temporary", None, None, async |space| {
            assert_eq!(
                workspaces
                    .run(&space.id, vec!["sdk-finish".into()], HashMap::new())
                    .await?,
                0
            );
            Ok::<_, SdkError>(space.id.clone())
        })
        .await?;
    assert_eq!(
        workspaces.get(&temporary_id).await.unwrap_err().code(),
        Some(Code::NotFound)
    );
    let closed = AgentBoard::new("sdk-smoke", config.clone())?;
    let mut cleanup_id = None;
    let failure = closed
        .workspaces()
        .temporary("rust-temporary-closed", None, None, async |space| {
            cleanup_id = Some(space.id.clone());
            closed.close();
            Err::<(), _>(io::Error::other("operation failure"))
        })
        .await
        .unwrap_err();
    assert!(matches!(failure, TemporaryError::OperationAndCleanup {
        operation, cleanup: SdkError::Closed,
    } if operation.to_string() == "operation failure"));
    let cleanup_id = cleanup_id.expect("operation never received a Workspace");
    assert_eq!(workspaces.get(&cleanup_id).await?.id, cleanup_id);
    workspaces.delete(&cleanup_id).await?;
    println!(
        "Workspaces: fixture-backed create/get/run/delete, awaited cleanup, and in-flight cancellation"
    );
    Ok(())
}

async fn active_attempt(runs: &Runs, run_id: &str) -> Result<String, SdkError> {
    let deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < deadline {
        let run = runs.get(run_id).await?;
        if let Some(id) = run.active_attempt_id {
            return Ok(id);
        }
        assert!(!run.is_terminal(), "Run stopped before starting an Attempt");
        tokio::time::sleep(POLL_INTERVAL).await;
    }
    Err(SdkError::DeadlineExceeded)
}

async fn verify_execution(
    app: &AgentBoard,
    config: &ConnectionOptions,
    workload: &AgentBoard,
    inbox_endpoint: &str,
    execution_endpoint: &str,
) -> Check {
    let execution = app.execution();
    let tasks = execution.tasks();
    let runs = execution.runs();
    verify_seeded_history(&runs).await?;
    let (topic, subscription) = ("rust-wake", "rust-wake-subscription");
    let consumer = workload.inbox();
    consumer.subscribe(topic, subscription).await?;
    // Start from a role-only default address so a forgotten override cannot pass.
    let mut session_options = AgentBoardOptions::from(ConnectionOptions {
        endpoint: inbox_endpoint.into(),
        ..config.clone()
    });
    session_options.workspaces.endpoint = Some(config.endpoint.clone());
    session_options.execution.endpoint = Some(execution_endpoint.into());
    let session = AgentBoard::new("sdk-smoke", session_options)?;
    let workspace = session
        .workspaces()
        .create("rust-execution-workspace", None, None)
        .await?;
    let spec = TaskSpec {
        workspace_id: workspace.id.clone(),
        argv: vec!["sdk-finish".into(), "argument with spaces".into()],
        schedule: Some(Schedule {
            kind: ScheduleKind::Manual,
            ..Schedule::default()
        }),
        run_timeout: Some(Duration::new(37, 123_000_000)),
        ..TaskSpec::default()
    };
    let definition = tasks.create("rust-task", spec.clone()).await?;
    assert_eq!(definition.initial_run_id, None);
    assert_eq!(definition.spec.workspace_id, spec.workspace_id);
    assert_eq!(definition.spec.argv, spec.argv);
    assert_eq!(definition.spec.run_timeout, spec.run_timeout);
    assert_eq!(
        definition.spec.schedule.as_ref().unwrap().kind,
        ScheduleKind::Manual
    );
    assert_eq!(tasks.get(&definition.id).await?, definition);
    let task_page = tasks.list(Some(&workspace.id), None, 0).await?;
    assert_eq!(task_page.tasks.len(), 1);
    assert_eq!(task_page.tasks[0].id, definition.id);
    assert_eq!(task_page.tasks[0].workspace_id, workspace.id);
    assert_eq!(task_page.tasks[0].schedule_kind, ScheduleKind::Manual);
    let missing_workspace = format!("{}-missing", workspace.id);
    assert!(
        tasks
            .list(Some(&missing_workspace), None, 0)
            .await?
            .tasks
            .is_empty()
    );
    let matches = tasks
        .search(Some(&workspace.id), Some(" FINISH "), None, 0)
        .await?;
    assert_eq!(matches.tasks, task_page.tasks);
    assert_eq!(matches.next_page_token, None);
    let worker_spec = TaskSpec {
        argv: vec!["sdk-wait-once".into()],
        signal_subscription_id: subscription.into(),
        signal_publisher: Some(SignalPublisher {
            subject_id: "sdk-consumer".into(),
            kind: "user".into(),
        }),
        ..spec
    };
    let worker_task = tasks
        .create("rust-worker-task", worker_spec.clone())
        .await?;
    assert_eq!(
        worker_task.spec.signal_subscription_id,
        worker_spec.signal_subscription_id
    );
    assert_eq!(
        worker_task.spec.signal_publisher,
        worker_spec.signal_publisher
    );
    assert_eq!(
        tasks.create("rust-worker-task", worker_spec).await?,
        worker_task
    );

    let input = vec![0xa5; (2 << 20) + 1];
    let checkpoint = vec![0x3b; 2 << 20];
    let session_runs = session.execution().runs();
    let run = session_runs
        .start(&worker_task.id, "rust-worker-run", input.clone())
        .await?;
    let attempt = active_attempt(&runs, &run.id).await?;
    let start_url = format!(
        "{}?run_id={}&attempt_id={}",
        env::var("AGENT_BOARD_SDK_WORKER_STARTED_URL")?,
        run.id,
        attempt
    );
    tokio::task::spawn_blocking(move || wait_for_command_start(&start_url)).await??;
    let fast = WaitOptions {
        timeout: Duration::from_millis(100),
        poll_interval: POLL_INTERVAL,
        ..WaitOptions::default()
    };
    let local_wait = session_runs.wait(&run.id, fast).await.unwrap_err();
    assert!(
        matches!(local_wait, SdkError::DeadlineExceeded)
            || local_wait.code() == Some(Code::DeadlineExceeded),
        "expected a wait deadline, got {local_wait:?}"
    );
    session.close();
    assert!(matches!(
        session_runs.get(&run.id).await,
        Err(SdkError::Closed)
    ));
    assert_eq!(app.workspaces().get(&workspace.id).await?, workspace);
    assert_eq!(
        runs.get(&run.id).await?.active_attempt_id.as_deref(),
        Some(attempt.as_str())
    );
    let wrong = workload.execution().worker(&run.id, &attempt);
    assert_eq!(
        wrong.checkpoint(vec![1]).await.unwrap_err().code(),
        Some(Code::PermissionDenied)
    );
    let worker = execution.worker(&run.id, &attempt);
    worker.checkpoint(checkpoint.clone()).await?;
    let oversized = runs.get(&run.id).await.unwrap_err();
    assert!(matches!(
        oversized.code(),
        Some(Code::OutOfRange | Code::ResourceExhausted)
    ));
    let summary = runs.summary(&run.id).await?;
    assert_eq!(summary.id, run.id);
    assert_eq!(summary.task_id, worker_task.id);
    assert!(summary.has_checkpoint);
    let run_page = runs.list_summaries(Some(&worker_task.id), None, 0).await?;
    assert_eq!(run_page.runs.len(), 1);
    assert_eq!(run_page.runs[0].id, run.id);
    assert_eq!(run_page.parents.len(), 1);
    assert_eq!(run_page.parents[0].id, worker_task.id);
    assert_eq!(run_page.parents[0].executable, "sdk-wait-once");
    let cap = WaitOptions {
        max_snapshot_bytes: 1 << 20,
        ..WaitOptions::default()
    };
    assert!(
        matches!(runs.wait(&run.id, cap).await, Err(SdkError::SnapshotTooLarge { limit }) if limit == cap.max_snapshot_bytes)
    );
    assert!(
        runs.list_attempts(&run.id)
            .await?
            .iter()
            .any(|item| item.id == attempt && item.state == "running")
    );
    worker.prepare_wait("sdk-wake").await?;
    worker.park("sdk-wake").await?;
    let mut partial = Box::pin(runs.read(&run.id, RunPart::Checkpoint).await?);
    let first_chunk = partial.try_next().await?.expect("empty checkpoint stream");
    assert!(!first_chunk.is_empty() && first_chunk.len() < checkpoint.len());
    assert_eq!(first_chunk, checkpoint[..first_chunk.len()]);
    drop(partial);
    app.inbox()
        .publish(
            topic,
            "rust-wake-message",
            serde_json::to_vec(&json!({
                "run_id": run.id, "wait_key": "sdk-wake", "payload": {"ready": true},
            }))?,
        )
        .await?;
    let done = runs
        .wait(
            &run.id,
            WaitOptions {
                timeout: Duration::from_secs(10),
                poll_interval: POLL_INTERVAL,
                ..WaitOptions::default()
            },
        )
        .await?;
    assert_eq!(
        (done.id.as_str(), done.state.as_str(), done.exit_code),
        (run.id.as_str(), "succeeded", Some(0))
    );
    assert_eq!(done.input, input);
    assert_eq!(done.checkpoint, checkpoint);
    assert_eq!(
        serde_json::from_slice::<Value>(&done.signal_payload)?,
        json!({"ready": true})
    );
    let attempts = runs.list_attempts(&run.id).await?;
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].id, attempt);
    assert_eq!(attempts[0].state, "waiting");
    assert_eq!(attempts[0].number, 1);
    assert_eq!(attempts[0].resumed_as_attempt, 2);
    assert_eq!(attempts[0].retried_as_attempt, 0);
    assert_ne!(attempts[1].id, attempt);
    assert_eq!(attempts[1].state, "succeeded");
    assert_eq!(attempts[1].number, 2);
    assert_eq!(
        worker.checkpoint(vec![2]).await.unwrap_err().code(),
        Some(Code::FailedPrecondition)
    );

    let canceled = runs
        .start(&worker_task.id, "rust-cancel-run", vec![])
        .await?;
    let replay = runs
        .start_summary(&worker_task.id, "rust-cancel-run", vec![])
        .await?;
    assert_eq!(replay.id, canceled.id);
    let compact_cancel = runs.cancel_summary(&canceled.id).await?;
    assert_eq!(compact_cancel.id, canceled.id);
    assert_eq!(compact_cancel.state, "canceled");
    assert!(matches!(
        compact_cancel.command_stop.as_deref(),
        None | Some("pending" | "confirmed" | "unconfirmed")
    ));
    assert_eq!(runs.cancel(&canceled.id).await?.state, "canceled");
    assert_eq!(runs.get(&canceled.id).await?.state, "canceled");
    app.workspaces().delete(&workspace.id).await?;
    println!(
        "Execution: task round-trip, ordered ID paging, raw streaming, worker wake, oversize fallback/cap, and explicit cancel"
    );
    Ok(())
}

async fn verify_workspace_create_policy() -> Check {
    let namespace = env::var("AGENT_BOARD_POLICY_NAMESPACE")?;
    let endpoint = format!("https://{}", env::var("AGENT_BOARD_POLICY_ADDRESS")?);
    let ca = env::var("AGENT_BOARD_POLICY_CA")?.into_bytes();
    let client = |ns: &str, key| -> Result<AgentBoard, Box<dyn Error + Send + Sync>> {
        let mut config = ConnectionOptions::new(endpoint.clone(), env::var(key)?);
        config.tls = TlsOptions::custom_ca(ca.clone());
        config.timeout = Duration::from_secs(5);
        Ok(AgentBoard::new(ns, config)?)
    };
    let operator = client(&namespace, "AGENT_BOARD_POLICY_OPERATOR")?;
    let guest = client(&namespace, "AGENT_BOARD_POLICY_GUEST")?;
    let other = client("east", "AGENT_BOARD_POLICY_OPERATOR")?;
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
    assert_eq!(
        guest
            .workspaces()
            .set_create_policy("denied", 0, updated.clone())
            .await
            .unwrap_err()
            .code(),
        Some(Code::PermissionDenied)
    );
    assert_eq!(
        other
            .workspaces()
            .set_create_policy("wrong-namespace", 0, updated.clone())
            .await
            .unwrap_err()
            .code(),
        Some(Code::PermissionDenied)
    );
    assert_eq!(
        workspaces.get_create_policy().await?,
        None,
        "denied mutation changed policy"
    );
    let first = workspaces
        .set_create_policy("initialize", 0, initial.clone())
        .await?;
    assert_eq!(first.namespace, namespace);
    assert_eq!(first.request_id, "initialize");
    assert_eq!(first.expected_revision, 0);
    assert_eq!(first.policy.revision, 1);
    assert_eq!(first.policy.spec, initial);
    let second = workspaces
        .set_create_policy("update", first.policy.revision, updated.clone())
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
    println!(
        "Installed Rust SDK: Workspace policy authorization, no-write, and exact replay verified"
    );
    Ok(())
}

async fn verify_assignment() -> Check {
    let mut defaults = ConnectionOptions::new("http://127.0.0.1:1", "wrong-default");
    defaults.tls = TlsOptions::Plaintext;
    let mut options = AgentBoardOptions::from(defaults);
    options.execution.endpoint = Some(format!(
        "http://{}",
        env::var("AGENT_BOARD_ASSIGNMENT_ENDPOINT")?
    ));
    options.execution.credential = Some(Credential::Bearer(env::var(
        "AGENT_BOARD_ASSIGNMENT_TOKEN",
    )?));
    let app = AgentBoard::new("sdk-assignment", options)?;
    let execution = app.execution();
    let initial = execution.get_workload_assignment("owner").await?;
    assert_eq!(initial.owner_id, "owner");
    assert_eq!(initial.namespace, "sdk-assignment");
    assert_eq!(initial.workload_id, "");
    assert_eq!(initial.revision, 0);

    let set = execution
        .set_workload_assignment("owner", "workload", "set-initial", 0)
        .await?;
    assert_eq!(set.action(), WorkloadAssignmentAction::Set);
    assert_eq!(set.request_id, "set-initial");
    assert_eq!(set.expected_revision, 0);
    let assignment = set.assignment.unwrap();
    assert_eq!(assignment.owner_id, "owner");
    assert_eq!(assignment.namespace, "sdk-assignment");
    assert_eq!(assignment.workload_id, "workload");
    assert_eq!(assignment.revision, 1);

    let clear = execution
        .clear_workload_assignment("owner", "clear-workload", 1)
        .await?;
    assert_eq!(clear.action(), WorkloadAssignmentAction::Clear);
    assert_eq!(clear.request_id, "clear-workload");
    assert_eq!(clear.expected_revision, 1);
    let assignment = clear.assignment.unwrap();
    assert_eq!(assignment.owner_id, "owner");
    assert_eq!(assignment.namespace, "sdk-assignment");
    assert_eq!(assignment.workload_id, "");
    assert_eq!(assignment.revision, 2);
    assert_eq!(
        execution
            .clear_workload_assignment("owner", "stale-clear", 1)
            .await
            .unwrap_err()
            .code(),
        Some(Code::Aborted)
    );
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Check {
    if env::var("AGENT_BOARD_ASSIGNMENT_VERIFY").as_deref() == Ok("1") {
        return verify_assignment().await;
    }
    if env::var("AGENT_BOARD_POLICY_VERIFY").as_deref() == Ok("1") {
        return verify_workspace_create_policy().await;
    }
    let mut config = ConnectionOptions::new(
        format!("https://{}", env::var("AGENT_BOARD_SDK_ENDPOINT")?),
        env::var("AGENT_BOARD_SDK_TOKEN")?,
    );
    config.tls = TlsOptions::custom_ca(std::fs::read(env::var("AGENT_BOARD_SDK_CA")?)?);
    config.timeout = Duration::from_secs(5);
    let execution_endpoint = match env::var("AGENT_BOARD_SDK_EXECUTION_ENDPOINT") {
        Ok(endpoint) => format!("https://{endpoint}"),
        Err(env::VarError::NotPresent) => config.endpoint.clone(),
        Err(error) => return Err(error.into()),
    };
    let with_execution = |config| {
        let mut options = AgentBoardOptions::from(config);
        options.execution.endpoint = Some(execution_endpoint.clone());
        options
    };
    let mut options = with_execution(config.clone());
    let mut worker_options = with_execution(ConnectionOptions {
        credential: Credential::Bearer(env::var("AGENT_BOARD_SDK_WORKLOAD_TOKEN")?),
        ..config.clone()
    });
    let app = AgentBoard::new("sdk-smoke", with_execution(config.clone()))?;
    let workload = AgentBoard::new("sdk-smoke", with_execution(worker_options.default.clone()))?;
    let endpoint = format!("https://{}", env::var("AGENT_BOARD_SDK_INBOX_ENDPOINT")?);
    assert_ne!(endpoint, config.endpoint);
    options.inbox.endpoint = Some(endpoint.clone());
    worker_options.inbox.endpoint = Some(endpoint.clone());
    let mut disposable_options = AgentBoardOptions::from(worker_options.default.clone());
    disposable_options.inbox = worker_options.inbox.clone();
    let disposable_owner = AgentBoard::new("sdk-smoke", disposable_options)?;
    let split = AgentBoard::new("sdk-smoke", options)?;
    let split_workload = AgentBoard::new("sdk-smoke", worker_options)?;
    verify_gateway(split.gateway(), &config).await?;
    verify_inbox(split.inbox(), split_workload.inbox(), disposable_owner).await?;
    assert_eq!(
        workload
            .inbox()
            .claim("rust-subscription")
            .await
            .unwrap_err()
            .code(),
        Some(Code::NotFound)
    );
    verify_workspaces(&split.workspaces(), &config).await?;
    verify_execution(&app, &config, &workload, &endpoint, &execution_endpoint).await?;
    Ok(())
}
