use super::*;
use agent_board_sdk::{
    TemporaryError,
    workspace::v1::{
        CreateWorkspaceRequest, CreateWorkspaceResponse, DeleteWorkspaceRequest,
        DeleteWorkspaceResponse, Workspace,
    },
};
use tokio::sync::mpsc;

#[derive(Clone)]
struct WorkspacePeer(mpsc::UnboundedSender<DeleteWorkspaceRequest>);

impl NamedService for WorkspacePeer {
    const NAME: &'static str = "workspace.v1.WorkspaceService";
}

impl Service<http::Request<Body>> for WorkspacePeer {
    type Response = http::Response<Body>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let peer = self.clone();
        Box::pin(async move {
            Ok(match request.uri().path() {
                "/workspace.v1.WorkspaceService/CreateWorkspace" => {
                    Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(Create, request)
                        .await
                }
                "/workspace.v1.WorkspaceService/DeleteWorkspace" => {
                    Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(peer, request)
                        .await
                }
                _ => Status::unimplemented("unknown RPC").into_http(),
            })
        })
    }
}

struct Create;

impl UnaryService<CreateWorkspaceRequest> for Create {
    type Response = CreateWorkspaceResponse;
    type Future = std::future::Ready<Result<Response<Self::Response>, Status>>;

    fn call(&mut self, request: Request<CreateWorkspaceRequest>) -> Self::Future {
        std::future::ready(match request.into_inner().operation_id.as_str() {
            "unknown-outcome" => Err(Status::failed_precondition("create outcome unknown")),
            "temporary" => Ok(Response::new(CreateWorkspaceResponse {
                workspace: Some(Workspace {
                    id: "created-workspace".into(),
                    ..Default::default()
                }),
            })),
            _ => Err(Status::invalid_argument("unexpected operation ID")),
        })
    }
}

impl UnaryService<DeleteWorkspaceRequest> for WorkspacePeer {
    type Response = DeleteWorkspaceResponse;
    type Future = std::future::Ready<Result<Response<Self::Response>, Status>>;

    fn call(&mut self, request: Request<DeleteWorkspaceRequest>) -> Self::Future {
        self.0.send(request.into_inner()).unwrap();
        std::future::ready(Ok(Response::new(DeleteWorkspaceResponse {})))
    }
}

#[tokio::test]
async fn temporary_cleans_up_returned_workspace_and_preserves_failures() {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    let (record, mut deletes) = mpsc::unbounded_channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(WorkspacePeer(record))
            .serve_with_incoming(TcpListenerStream::new(socket)),
    );
    let mut options = ConnectionOptions::new(format!("http://{address}"), "test");
    options.tls = TlsOptions::Plaintext;
    options.timeout = Duration::from_secs(5);
    let app = AgentBoard::new("test", options).unwrap();
    let workspaces = app.workspaces();

    let failure = workspaces
        .temporary(
            "unknown-outcome",
            None,
            None,
            async |_| -> Result<(), &str> { panic!("operation ran without a Workspace ID") },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(failure, TemporaryError::Create { operation_id, source }
        if operation_id == "unknown-outcome" && source.code() == Some(Code::FailedPrecondition))
    );
    assert!(matches!(
        deletes.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    let id = workspaces
        .temporary("temporary", None, None, async |workspace| {
            assert!(matches!(
                deletes.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
            Ok::<_, &str>(workspace.id.clone())
        })
        .await
        .unwrap();
    assert_eq!(id, "created-workspace");
    assert_eq!(
        deletes.try_recv().unwrap(),
        DeleteWorkspaceRequest {
            workspace_id: id,
            namespace: "test".into(),
        }
    );

    let failure = workspaces
        .temporary("temporary", None, None, async |_| {
            app.close();
            Err::<(), _>("operation failure")
        })
        .await
        .unwrap_err();
    assert!(matches!(
        failure,
        TemporaryError::OperationAndCleanup {
            operation: "operation failure",
            cleanup: Error::Closed,
        }
    ));
    server.abort();
}
