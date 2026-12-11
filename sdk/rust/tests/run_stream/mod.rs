use std::{
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use agent_board_sdk::{
    AgentBoard, AgentBoardOptions, ConnectionOptions, Credential, RunPart, TlsOptions, WaitOptions,
    execution::v1::{
        GetRunRequest, GetRunResponse, ListRunIdsRequest, ListRunIdsResponse, ReadRunRequest,
        ReadRunResponse, Run, RunPart as WirePart, SaveCheckpointRequest, SaveCheckpointResponse,
    },
};
use futures_util::{Stream, TryStreamExt, stream};
use prost::Message;
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Request, Response, Status,
    body::Body,
    codegen::{BoxFuture, Service, http},
    server::{Grpc, NamedService, ServerStreamingService, UnaryService},
    transport::Server,
};

#[derive(Clone, Default)]
struct ExecutionPeer {
    dropped: Arc<Mutex<Option<oneshot::Sender<()>>>>,
    unexpected_calls: Arc<AtomicUsize>,
    id_requests: Option<mpsc::UnboundedSender<ListRunIdsRequest>>,
}

impl NamedService for ExecutionPeer {
    const NAME: &'static str = "execution.v1.ExecutionService";
}

impl Service<http::Request<Body>> for ExecutionPeer {
    type Response = http::Response<Body>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let peer = self.clone();
        Box::pin(async move {
            let response = match request.uri().path() {
                "/execution.v1.ExecutionService/GetRun" => {
                    Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(GetRun, request)
                        .await
                }
                "/execution.v1.ExecutionService/ReadRun" => {
                    Grpc::new(tonic_prost::ProstCodec::default())
                        .server_streaming(peer, request)
                        .await
                }
                "/execution.v1.ExecutionService/ListRunIds" => {
                    Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(peer, request)
                        .await
                }
                "/execution.v1.ExecutionService/SaveCheckpoint" => {
                    Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(SaveCheckpoint, request)
                        .await
                }
                _ => {
                    peer.unexpected_calls.fetch_add(1, Ordering::Relaxed);
                    Status::unimplemented("unknown RPC").into_http()
                }
            };
            Ok(response)
        })
    }
}

struct GetRun;

impl UnaryService<GetRunRequest> for GetRun {
    type Response = GetRunResponse;
    type Future = std::future::Ready<Result<Response<GetRunResponse>, Status>>;

    fn call(&mut self, request: Request<GetRunRequest>) -> Self::Future {
        assert!(matches!(
            request.into_inner().run_id.as_str(),
            "interrupted" | "mismatched"
        ));
        std::future::ready(Err(Status::resource_exhausted("unary snapshot limit")))
    }
}

impl UnaryService<ListRunIdsRequest> for ExecutionPeer {
    type Response = ListRunIdsResponse;
    type Future = std::future::Ready<Result<Response<ListRunIdsResponse>, Status>>;

    fn call(&mut self, request: Request<ListRunIdsRequest>) -> Self::Future {
        let request = request.into_inner();
        let result = match request.after_run_id.as_str() {
            "" => Ok(ListRunIdsResponse {
                run_ids: vec!["run-a".into(), "run-b".into()],
                next_after_run_id: "run-b".into(),
            }),
            "run-b" if request.task_id == "fails-later" => {
                Err(Status::unavailable("next page unavailable"))
            }
            "run-b" => Ok(ListRunIdsResponse {
                run_ids: vec!["run-c".into()],
                next_after_run_id: String::new(),
            }),
            _ => Err(Status::invalid_argument("wrong cursor")),
        };
        self.id_requests.as_ref().unwrap().send(request).unwrap();
        std::future::ready(result.map(Response::new))
    }
}

struct SaveCheckpoint;

impl UnaryService<SaveCheckpointRequest> for SaveCheckpoint {
    type Response = SaveCheckpointResponse;
    type Future = std::future::Ready<Result<Response<SaveCheckpointResponse>, Status>>;

    fn call(&mut self, request: Request<SaveCheckpointRequest>) -> Self::Future {
        let result = match request
            .metadata()
            .get("authorization")
            .map(|value| value.as_bytes())
        {
            Some(b"Bearer owner-token") => Ok(Response::new(SaveCheckpointResponse {})),
            Some(b"Bearer workload-token") => Err(Status::permission_denied("Run owner required")),
            other => panic!("unexpected checkpoint authorization: {other:?}"),
        };
        let request = request.into_inner();
        assert_eq!(request.namespace, "checkpoint-namespace");
        assert_eq!(request.run_id, "active-run");
        assert_eq!(request.attempt_id, "active-attempt");
        assert_eq!(request.checkpoint, super::PAYLOAD);
        std::future::ready(result)
    }
}

#[tokio::test]
async fn worker_checkpoint_uses_execution_owner_credential_and_active_ids() {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut defaults = ConnectionOptions::new(
        format!("http://{}", socket.local_addr().unwrap()),
        "workload-token",
    );
    defaults.tls = TlsOptions::Plaintext;
    let mut owner_options = AgentBoardOptions::from(defaults.clone());
    owner_options.execution.credential = Some(Credential::Bearer("owner-token".into()));
    let server = tokio::spawn(
        Server::builder()
            .add_service(ExecutionPeer::default())
            .serve_with_incoming(TcpListenerStream::new(socket)),
    );

    let owner = AgentBoard::new("checkpoint-namespace", owner_options).unwrap();
    let workload = AgentBoard::new("checkpoint-namespace", defaults).unwrap();
    let owner_worker = owner.execution().worker("active-run", "active-attempt");
    owner_worker
        .checkpoint(super::PAYLOAD.to_vec())
        .await
        .unwrap();

    let workload_worker = workload.execution().worker("active-run", "active-attempt");
    let error = workload_worker
        .checkpoint(super::PAYLOAD.to_vec())
        .await
        .unwrap_err();
    let status = error.status().unwrap();
    assert_eq!(status.code(), Code::PermissionDenied);
    assert_eq!(status.message(), "Run owner required");
    server.abort();
}

struct NotifyOnDrop(Option<oneshot::Sender<()>>);

impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            let _ = sender.send(());
        }
    }
}

impl ServerStreamingService<ReadRunRequest> for ExecutionPeer {
    type Response = ReadRunResponse;
    type ResponseStream = Pin<Box<dyn Stream<Item = Result<ReadRunResponse, Status>> + Send>>;
    type Future = std::future::Ready<Result<Response<Self::ResponseStream>, Status>>;

    fn call(&mut self, request: Request<ReadRunRequest>) -> Self::Future {
        let request = request.into_inner();
        let stream: Self::ResponseStream = match request.run_id.as_str() {
            "interrupted" => {
                assert_eq!(request.part, WirePart::Full as i32);
                let run = Run {
                    id: request.run_id,
                    state: "succeeded".into(),
                    ..Default::default()
                };
                Box::pin(stream::iter([
                    Ok(ReadRunResponse {
                        data: run.encode_to_vec(),
                    }),
                    Err(Status::aborted("snapshot did not complete")),
                ]))
            }
            "mismatched" => {
                assert_eq!(request.part, WirePart::Full as i32);
                let run = Run {
                    id: "another-run".into(),
                    state: "succeeded".into(),
                    ..Default::default()
                };
                Box::pin(stream::iter([Ok(ReadRunResponse {
                    data: run.encode_to_vec(),
                })]))
            }
            "raw" => {
                assert_eq!(request.part, WirePart::Input as i32);
                let notify = NotifyOnDrop(self.dropped.lock().unwrap().take());
                Box::pin(stream::unfold(
                    (true, notify),
                    |(first, notify)| async move {
                        if first {
                            Some((
                                Ok(ReadRunResponse {
                                    data: super::PAYLOAD.to_vec(),
                                }),
                                (false, notify),
                            ))
                        } else {
                            std::future::pending::<()>().await;
                            drop(notify);
                            None
                        }
                    },
                ))
            }
            _ => return std::future::ready(Err(Status::not_found("unknown Run"))),
        };
        std::future::ready(Ok(Response::new(stream)))
    }
}

#[tokio::test]
async fn bad_snapshots_are_errors_and_dropping_raw_stream_stops_read() {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config =
        ConnectionOptions::new(format!("http://{}", socket.local_addr().unwrap()), "test");
    config.tls = TlsOptions::Plaintext;
    let (done, dropped) = oneshot::channel();
    let peer = ExecutionPeer {
        dropped: Arc::new(Mutex::new(Some(done))),
        ..ExecutionPeer::default()
    };
    let server = tokio::spawn(
        Server::builder()
            .add_service(peer.clone())
            .serve_with_incoming(TcpListenerStream::new(socket)),
    );
    let app = AgentBoard::new("test", config).unwrap();
    let runs = app.execution().runs();
    let error = runs
        .wait("interrupted", WaitOptions::default())
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(Code::Aborted));
    assert_eq!(
        error.status().unwrap().message(),
        "snapshot did not complete"
    );
    let error = runs
        .wait("mismatched", WaitOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        agent_board_sdk::Error::Protocol("full Run snapshot has the wrong ID")
    ));

    let mut raw = Box::pin(runs.read("raw", RunPart::Input).await.unwrap());
    assert_eq!(
        raw.try_next().await.unwrap().as_deref(),
        Some(super::PAYLOAD)
    );
    drop(raw);
    timeout(Duration::from_secs(2), dropped)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(peer.unexpected_calls.load(Ordering::Relaxed), 0);
    server.abort();
}

#[tokio::test]
async fn run_ids_fetches_pages_on_demand_and_stops_on_drop_or_error() {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config =
        ConnectionOptions::new(format!("http://{}", socket.local_addr().unwrap()), "test");
    config.tls = TlsOptions::Plaintext;
    let (requests, mut observed) = mpsc::unbounded_channel();
    let peer = ExecutionPeer {
        id_requests: Some(requests),
        ..ExecutionPeer::default()
    };
    let server = tokio::spawn(
        Server::builder()
            .add_service(peer)
            .serve_with_incoming(TcpListenerStream::new(socket)),
    );
    let app = AgentBoard::new("test", config).unwrap();
    let runs = app.execution().runs();
    let request = |task_id: &str, after_run_id: &str| ListRunIdsRequest {
        namespace: "test".into(),
        task_id: task_id.into(),
        after_run_id: after_run_id.into(),
        page_size: 2,
    };

    drop(runs.ids("never-polled", 2));
    let mut early = Box::pin(runs.ids("early", 2));
    assert_eq!(early.try_next().await.unwrap().as_deref(), Some("run-a"));
    drop(early);
    assert_eq!(observed.try_recv().unwrap(), request("early", ""));

    let mut all = std::pin::pin!(runs.ids("all", 2));
    assert_eq!(all.try_next().await.unwrap().as_deref(), Some("run-a"));
    assert_eq!(all.try_next().await.unwrap().as_deref(), Some("run-b"));
    assert_eq!(observed.try_recv().unwrap(), request("all", ""));
    assert_eq!(observed.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    assert_eq!(all.try_next().await.unwrap().as_deref(), Some("run-c"));
    assert_eq!(all.try_next().await.unwrap(), None);
    assert_eq!(observed.try_recv().unwrap(), request("all", "run-b"));

    let mut failing = std::pin::pin!(runs.ids("fails-later", 2));
    assert_eq!(failing.try_next().await.unwrap().as_deref(), Some("run-a"));
    assert_eq!(failing.try_next().await.unwrap().as_deref(), Some("run-b"));
    let error = failing.try_next().await.unwrap_err();
    assert_eq!(error.code(), Some(Code::Unavailable));
    assert_eq!(failing.try_next().await.unwrap(), None);
    assert_eq!(observed.try_recv().unwrap(), request("fails-later", ""));
    assert_eq!(
        observed.try_recv().unwrap(),
        request("fails-later", "run-b")
    );
    assert!(
        timeout(Duration::from_millis(75), observed.recv())
            .await
            .is_err()
    );
    server.abort();
}
