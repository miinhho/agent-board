use std::{
    collections::HashMap,
    task::{Context, Poll},
    time::Duration,
};

use agent_board_sdk::{
    AgentBoard, AgentBoardOptions, ConnectionOptions, Credential, Error, Timestamp, TlsOptions,
    access::v1::{GetCallerResponse, NamespaceAdmission, NamespaceRole},
    gateway::v1::{
        CallToolRequest, CallToolResponse, InvokeCapabilityRequest, InvokeCapabilityResponse,
        ListManagedVirtualServersRequest, ListManagedVirtualServersResponse,
        ListVirtualServersRequest, ListVirtualServersResponse,
    },
    inbox::v1::{AckRequest, AckResponse, ClaimRequest, ClaimResponse, Delivery, Lease},
};
use futures_util::FutureExt;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Request, Response, Status,
    body::Body,
    codegen::{BoxFuture, Service, http},
    server::{Grpc, NamedService, UnaryService},
    transport::Server,
};

const PAYLOAD: &[u8] = &[0, 255, 128, 10];
const SECONDS: i64 = 9_007_199_254_740_993;

#[test]
fn caller_response_remains_a_hash_key() {
    let member = GetCallerResponse {
        subject_id: "alice".into(),
        principal_kind: "user".into(),
        namespaces: vec!["red".into()],
        authority_id: "test-authority".into(),
        admissions: vec![NamespaceAdmission {
            namespace: "red".into(),
            role: NamespaceRole::Member.into(),
        }],
        access_admin: false,
    };
    let cached = HashMap::from([(member.clone(), "member-view")]);
    assert_eq!(cached.get(&member), Some(&"member-view"));
    let mut operator = member;
    operator.admissions[0].role = NamespaceRole::Operator.into();
    assert!(!cached.contains_key(&operator));
}

#[derive(Clone)]
struct InboxPeer;

impl NamedService for InboxPeer {
    const NAME: &'static str = "inbox.v1.InboxService";
}

impl Service<http::Request<Body>> for InboxPeer {
    type Response = http::Response<Body>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        Box::pin(async move {
            let response = match request.uri().path() {
                "/inbox.v1.InboxService/Claim" => {
                    Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(Claim, request)
                        .await
                }
                "/inbox.v1.InboxService/Ack" => {
                    Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(Ack, request)
                        .await
                }
                _ => Status::unimplemented("unknown RPC").into_http(),
            };
            Ok(response)
        })
    }
}

struct Claim;
struct Ack;

fn wire_lease() -> Lease {
    Lease {
        namespace: "test".into(),
        subscription_id: "present".into(),
        delivery_id: "wire-delivery".into(),
        token: "opaque-token".into(),
        // Verify exact wire int64 and nanos, not timestamp validity.
        expires_at: Some(prost_types::Timestamp {
            seconds: SECONDS,
            nanos: 123,
        }),
    }
}

impl UnaryService<AckRequest> for Ack {
    type Response = AckResponse;
    type Future = std::future::Ready<Result<Response<AckResponse>, Status>>;

    fn call(&mut self, request: Request<AckRequest>) -> Self::Future {
        assert_eq!(
            request.metadata().get("authorization").unwrap(),
            "Bearer test"
        );
        let request = request.into_inner();
        assert_eq!(request.namespace, "test");
        assert_eq!(request.lease, Some(wire_lease()));
        std::future::ready(Ok(Response::new(AckResponse {})))
    }
}

impl UnaryService<ClaimRequest> for Claim {
    type Response = ClaimResponse;
    type Future = std::future::Ready<Result<Response<ClaimResponse>, Status>>;

    fn call(&mut self, request: Request<ClaimRequest>) -> Self::Future {
        assert_eq!(
            request.metadata().get("authorization").unwrap(),
            "Bearer test"
        );
        let request = request.into_inner();
        assert_eq!(request.namespace, "test");
        let result = if request.subscription_id == "present" {
            Ok(Response::new(ClaimResponse {
                delivery: Some(Delivery {
                    payload: PAYLOAD.to_vec(),
                    lease: Some(wire_lease()),
                    ..Delivery::default()
                }),
            }))
        } else {
            Err(Status::not_found("subscription missing"))
        };
        std::future::ready(result)
    }
}

#[tokio::test]
async fn inbox_claim_preserves_wire_values_and_status() {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    let server = tokio::spawn(
        Server::builder()
            .add_service(InboxPeer)
            .serve_with_incoming(TcpListenerStream::new(socket)),
    );

    let unused = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut defaults = ConnectionOptions::new(
        format!("http://{}", unused.local_addr().unwrap()),
        "default-role-token",
    );
    defaults.tls = TlsOptions::Plaintext;
    defaults.timeout = Duration::from_secs(5);
    let mut options = AgentBoardOptions::from(defaults);
    options.inbox.endpoint = Some(format!("http://{address}"));
    options.inbox.credential = Some(Credential::Bearer("test".into()));
    let app = AgentBoard::new("test", options).unwrap();
    let inbox = app.inbox();

    let delivery = inbox.claim("present").await.unwrap().unwrap();
    assert_eq!(delivery.payload, PAYLOAD);
    assert_eq!(delivery.delivery_id(), "wire-delivery");
    assert_eq!(
        delivery.expires_at(),
        Some(Timestamp {
            seconds: SECONDS,
            nanos: 123
        })
    );
    delivery.ack().await.unwrap();

    let error = inbox.claim("missing").await.unwrap_err();
    let status = std::error::Error::source(&error)
        .unwrap()
        .downcast_ref::<Status>()
        .unwrap();
    assert_eq!(status.code(), Code::NotFound);
    assert_eq!(status.message(), "subscription missing");
    assert!(
        unused.accept().now_or_never().is_none(),
        "unused default endpoint was dialed"
    );
    app.close();
    assert!(matches!(delivery.ack().await, Err(Error::Closed)));
    assert!(matches!(inbox.claim("present").await, Err(Error::Closed)));
    server.abort();
}

#[derive(Clone, Copy)]
struct GatewayPeer;

impl NamedService for GatewayPeer {
    const NAME: &'static str = "gateway.v1.GatewayService";
}

impl Service<http::Request<Body>> for GatewayPeer {
    type Response = http::Response<Body>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        Box::pin(async move {
            let path = request.uri().path();
            let response = match path {
                "/gateway.v1.GatewayService/ListVirtualServers" => {
                    Grpc::new(tonic_prost::ProstCodec::<
                        ListVirtualServersResponse,
                        ListVirtualServersRequest,
                    >::default())
                    .unary(GatewayPeer, request)
                    .await
                }
                "/gateway.v1.GatewayService/ListManagedVirtualServers" => {
                    Grpc::new(tonic_prost::ProstCodec::<
                        ListManagedVirtualServersResponse,
                        ListManagedVirtualServersRequest,
                    >::default())
                    .unary(GatewayPeer, request)
                    .await
                }
                "/gateway.v1.GatewayService/CallTool" => {
                    Grpc::new(
                        tonic_prost::ProstCodec::<CallToolResponse, CallToolRequest>::default(),
                    )
                    .unary(GatewayPeer, request)
                    .await
                }
                "/gateway.v1.GatewayService/InvokeCapability" => {
                    Grpc::new(tonic_prost::ProstCodec::<
                        InvokeCapabilityResponse,
                        InvokeCapabilityRequest,
                    >::default())
                    .unary(GatewayPeer, request)
                    .await
                }
                _ => Status::unimplemented("unknown RPC").into_http(),
            };
            Ok(response)
        })
    }
}

impl UnaryService<ListVirtualServersRequest> for GatewayPeer {
    type Response = ListVirtualServersResponse;
    type Future = std::future::Ready<Result<Response<Self::Response>, Status>>;

    fn call(&mut self, request: Request<ListVirtualServersRequest>) -> Self::Future {
        assert_eq!(request.into_inner().namespace, "test");
        std::future::ready(Ok(Response::new(ListVirtualServersResponse {
            ids: vec!["visible".into()],
        })))
    }
}

impl UnaryService<ListManagedVirtualServersRequest> for GatewayPeer {
    type Response = ListManagedVirtualServersResponse;
    type Future = std::future::Ready<Result<Response<Self::Response>, Status>>;

    fn call(&mut self, request: Request<ListManagedVirtualServersRequest>) -> Self::Future {
        assert_eq!(request.into_inner().namespace, "test");
        std::future::ready(Ok(Response::new(ListManagedVirtualServersResponse {
            ids: vec!["visible".into(), "operator-only".into()],
        })))
    }
}

impl UnaryService<CallToolRequest> for GatewayPeer {
    type Response = CallToolResponse;
    type Future = std::future::Ready<Result<Response<Self::Response>, Status>>;

    fn call(&mut self, request: Request<CallToolRequest>) -> Self::Future {
        let request = request.into_inner();
        assert_eq!(request.namespace, "test");
        assert_eq!(request.virtual_server_id, "visible");
        let result = match request.alias.as_str() {
            "tool" => Ok(Response::new(CallToolResponse {
                result_json:
                    br#"{"isError":true,"content":[{"type":"text","text":"tool failed"}]}"#.to_vec(),
            })),
            "restricted" => Err(Status::permission_denied("tool not granted")),
            other => panic!("unexpected tool alias: {other}"),
        };
        std::future::ready(result)
    }
}

impl UnaryService<InvokeCapabilityRequest> for GatewayPeer {
    type Response = InvokeCapabilityResponse;
    type Future = std::future::Ready<Result<Response<Self::Response>, Status>>;

    fn call(&mut self, request: Request<InvokeCapabilityRequest>) -> Self::Future {
        let request = request.into_inner();
        assert_eq!(request.namespace, "test");
        assert_eq!(request.revision, "v1");
        let result = match request.capability_id.as_str() {
            "capability" => Ok(Response::new(InvokeCapabilityResponse {
                output_json: br#"{"detail":"invocation failed"}"#.to_vec(),
                failed: true,
            })),
            "restricted" => Err(Status::permission_denied("capability not granted")),
            other => panic!("unexpected capability ID: {other}"),
        };
        std::future::ready(result)
    }
}

#[tokio::test]
async fn gateway_distinguishes_discovery_inventory_and_application_errors() {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config =
        ConnectionOptions::new(format!("http://{}", socket.local_addr().unwrap()), "test");
    config.tls = TlsOptions::Plaintext;
    let server = tokio::spawn(
        Server::builder()
            .add_service(GatewayPeer)
            .serve_with_incoming(TcpListenerStream::new(socket)),
    );
    let app = AgentBoard::new("test", config).unwrap();
    let gateway = app.gateway();
    let publications = gateway.admin().virtual_servers();
    assert_eq!(publications.list().await.unwrap(), ["visible"]);
    assert_eq!(
        publications.list_managed().await.unwrap(),
        ["visible", "operator-only"]
    );

    let input = serde_json::Map::new();
    let tools = gateway.tools();
    let result = tools.call("visible", "tool", &input).await.unwrap();
    assert!(result.is_error);
    assert_eq!(
        result.content,
        [serde_json::json!({"type": "text", "text": "tool failed"})]
    );
    let error = tools
        .call("visible", "restricted", &input)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(Code::PermissionDenied));
    assert_eq!(error.status().unwrap().message(), "tool not granted");

    let capabilities = gateway.capabilities();
    let result = capabilities
        .invoke("capability", "v1", &input)
        .await
        .unwrap();
    assert!(result.failed);
    assert_eq!(
        result.output,
        serde_json::json!({"detail": "invocation failed"})
    );
    let error = capabilities
        .invoke("restricted", "v1", &input)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(Code::PermissionDenied));
    assert_eq!(error.status().unwrap().message(), "capability not granted");
    server.abort();
}

mod run_stream;
mod workspace_cleanup;
