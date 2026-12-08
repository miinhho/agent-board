use std::{
    env,
    error::Error,
    io::{self, BufRead, BufReader, Write},
    net::{SocketAddr, TcpStream},
    time::Duration,
};

use agent_board_sdk::{
    Client, RunPart,
    execution::v1::{
        CreateTaskRequest, GetTaskRequest, Schedule, ScheduleKind, TaskSpec,
        execution_service_client::ExecutionServiceClient,
    },
    gateway::v1::{
        ListUpstreamsRequest, Protocol, PutUpstreamRequest, Upstream,
        gateway_service_client::GatewayServiceClient,
    },
    workspace::v1::{
        CreateWorkspaceRequest, DeleteWorkspaceRequest, RunCommandRequest,
        workspace_service_client::WorkspaceServiceClient,
    },
};
use futures_util::TryStreamExt;
use tonic::{Code, Request, metadata::AsciiMetadataValue, transport::Endpoint};

fn authenticated<T>(token: &AsciiMetadataValue, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request
        .metadata_mut()
        .insert("authorization", token.clone());
    request
}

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

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let endpoint = env::var("AGENT_BOARD_SDK_ENDPOINT")?;
    let user = format!("Bearer {}", env::var("AGENT_BOARD_SDK_TOKEN")?).parse()?;

    let tls = tonic::transport::ClientTlsConfig::new().ca_certificate(
        tonic::transport::Certificate::from_pem(std::fs::read(env::var("AGENT_BOARD_SDK_CA")?)?),
    );
    let uri = format!("https://{endpoint}");
    let client =
        Client::connect(&uri, &env::var("AGENT_BOARD_SDK_TOKEN")?, Some(tls.clone())).await?;
    let result = client
        .invoke_capability("echo", "r1", br#"{"text":"rust"}"#.to_vec())
        .await?;
    assert!(!result.failed);
    assert_eq!(result.output_json, br#"{"text":"rust"}"#);
    let task_id = env::var("AGENT_BOARD_SDK_TASK")?;
    let first = env::var("AGENT_BOARD_SDK_FIRST")?;
    let second = env::var("AGENT_BOARD_SDK_SECOND")?;
    let page = client.list_run_ids(&task_id, "", 1).await?;
    assert_eq!(page.run_ids, [first.as_str()]);
    assert!(!page.next_after_run_id.is_empty());
    let page = client
        .list_run_ids(&task_id, &page.next_after_run_id, 1)
        .await?;
    assert_eq!(page.run_ids, [second]);
    assert!(page.next_after_run_id.is_empty());
    let mut chunks = client.read_run(&first, RunPart::Input).await?;
    let mut input = Vec::new();
    while let Some(chunk) = chunks.try_next().await? {
        input.extend(chunk);
    }
    assert_eq!(input, [0, 255, 128, 65].repeat(65537));
    let consumer = Client::connect(
        &uri,
        &env::var("AGENT_BOARD_SDK_WORKLOAD_TOKEN")?,
        Some(tls.clone()),
    )
    .await?;
    let channel = Endpoint::from_shared(uri)?
        .tls_config(tls)?
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(5))
        .connect()
        .await?;

    let mut gateway = GatewayServiceClient::new(channel.clone());
    let denied = gateway
        .list_upstreams(ListUpstreamsRequest {})
        .await
        .unwrap_err();
    assert_eq!(denied.code(), Code::Unauthenticated);
    let upstream = Upstream {
        id: "rust-upstream".into(),
        endpoint: "https://example.invalid/mcp".into(),
        protocol: Protocol::Mcp.into(),
    };
    gateway
        .put_upstream(authenticated(
            &user,
            PutUpstreamRequest {
                upstream: Some(upstream.clone()),
            },
        ))
        .await?;
    let listed = gateway
        .list_upstreams(authenticated(&user, ListUpstreamsRequest {}))
        .await?
        .into_inner()
        .upstreams;
    assert!(
        listed.contains(&upstream),
        "Gateway did not return the saved upstream"
    );
    println!("Gateway: authenticated upstream round-trip and Unauthenticated status");

    let (topic, subscription, message) = ("rust-topic", "rust-subscription", "rust-message");
    let payload = [0x00, 0xff, 0x80, 0x0a];
    consumer.subscribe(topic, subscription).await?;
    client.publish(topic, message, payload.to_vec()).await?;
    let delivery = consumer
        .claim(subscription)
        .await?
        .expect("Inbox did not return the published delivery");
    assert_eq!(delivery.message_id, message);
    assert_eq!(delivery.payload, payload);
    assert_eq!(delivery.publisher_tenant_id, "sdk-smoke");
    assert_eq!(delivery.publisher_subject_id, "sdk-consumer");
    assert_eq!(delivery.publisher_kind, "user");
    let lease = delivery.lease.expect("Inbox delivery has no lease");
    assert_eq!(lease.subscription_id, subscription);
    assert!(!lease.delivery_id.is_empty() && !lease.token.is_empty() && lease.expires_at.is_some());
    consumer.ack(lease.clone()).await?;
    let stale = consumer.ack(lease).await.unwrap_err();
    assert_eq!(stale.code(), Code::FailedPrecondition);
    assert!(consumer.claim(subscription).await?.is_none());
    println!("Inbox: raw bytes, publisher, acknowledgment, and stale lease status");

    let mut workspace = WorkspaceServiceClient::new(channel.clone());
    let space = workspace
        .create_workspace(authenticated(
            &user,
            CreateWorkspaceRequest {
                operation_id: "rust-workspace".into(),
                ..Default::default()
            },
        ))
        .await?
        .into_inner()
        .workspace
        .expect("Workspace create did not return a workspace");
    assert!(!space.id.is_empty());
    assert_eq!(space.image, "sdk:fixture");
    assert_eq!(space.state, "Running");
    assert_eq!(
        space.expires_at,
        Some(prost_types::Timestamp {
            seconds: env::var("AGENT_BOARD_SDK_EXPIRY_SECONDS")?.parse()?,
            nanos: env::var("AGENT_BOARD_SDK_EXPIRY_NANOS")?.parse()?,
        })
    );
    let workspace_id = space.id.clone();
    assert_eq!(client.get_workspace(&workspace_id).await?, space);
    println!("Workspace: fixture-backed create/get and exact expiry timestamp");

    let mut execution = ExecutionServiceClient::new(channel);
    let kind = ScheduleKind::Manual.into();
    let argv = ["sdk-program".to_owned(), "argument with spaces".to_owned()];
    let timeout = prost_types::Duration {
        seconds: 37,
        nanos: 123_000_000,
    };
    let task = execution
        .create_task(authenticated(
            &user,
            CreateTaskRequest {
                operation_id: "rust-task".into(),
                spec: Some(TaskSpec {
                    workspace_id: workspace_id.clone(),
                    argv: argv.to_vec(),
                    schedule: Some(Schedule {
                        kind,
                        ..Default::default()
                    }),
                    run_timeout: Some(timeout),
                    ..Default::default()
                }),
            },
        ))
        .await?
        .into_inner()
        .task
        .expect("Execution create did not return a task");
    assert!(!task.id.is_empty());
    assert!(task.initial_run_id.is_empty());
    let spec = task.spec.as_ref().expect("Execution task has no spec");
    assert_eq!(spec.workspace_id, workspace_id);
    assert_eq!(spec.argv, argv);
    assert_eq!(spec.run_timeout, Some(timeout));
    assert_eq!(
        spec.schedule.as_ref().map(|schedule| schedule.kind),
        Some(kind)
    );
    let fetched = execution
        .get_task(authenticated(
            &user,
            GetTaskRequest {
                task_id: task.id.clone(),
            },
        ))
        .await?
        .into_inner();
    assert_eq!(fetched.task, Some(task));
    println!("Execution: manual task and precise timeout round-trip");

    let started_url = env::var("AGENT_BOARD_SDK_COMMAND_STARTED_URL")?;
    let command = authenticated(
        &user,
        RunCommandRequest {
            workspace_id: workspace_id.clone(),
            argv: vec!["sdk-cancel".into()],
            ..Default::default()
        },
    );
    let mut command_client = workspace.clone();
    let command_task = tokio::spawn(async move { command_client.run_command(command).await });
    tokio::task::spawn_blocking(move || wait_for_command_start(&started_url)).await??;
    command_task.abort();
    let cancelled = command_task
        .await
        .expect_err("Workspace RunCommand finished before cancellation");
    assert!(
        cancelled.is_cancelled(),
        "Workspace RunCommand task was not cancelled: {cancelled}"
    );
    println!("Workspace: aborted in-flight RunCommand");
    workspace
        .delete_workspace(authenticated(
            &user,
            DeleteWorkspaceRequest { workspace_id },
        ))
        .await?;
    Ok(())
}
