use std::{
    task::{Context, Poll},
    time::Duration,
};

use agent_board_sdk::{
    execution::v1::execution_service_client::ExecutionServiceClient,
    gateway::v1::gateway_service_client::GatewayServiceClient,
    inbox::v1::{
        ClaimRequest, ClaimResponse, Delivery, Lease, inbox_service_client::InboxServiceClient,
    },
    workspace::v1::workspace_service_client::WorkspaceServiceClient,
};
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
            if request.uri().path() != "/inbox.v1.InboxService/Claim" {
                return Ok(Status::unimplemented("unknown RPC").into_http());
            }
            Ok(Grpc::new(tonic_prost::ProstCodec::default())
                .unary(Claim, request)
                .await)
        })
    }
}

struct Claim;

impl UnaryService<ClaimRequest> for Claim {
    type Response = ClaimResponse;
    type Future = std::future::Ready<Result<Response<ClaimResponse>, Status>>;

    fn call(&mut self, request: Request<ClaimRequest>) -> Self::Future {
        let result = if request.into_inner().subscription_id == "present" {
            Ok(Response::new(ClaimResponse {
                delivery: Some(Delivery {
                    payload: PAYLOAD.to_vec(),
                    lease: Some(Lease {
                        // This deliberately tests the raw int64 field, not timestamp validity.
                        expires_at: Some(prost_types::Timestamp {
                            seconds: SECONDS,
                            nanos: 123,
                        }),
                        ..Lease::default()
                    }),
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

    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(5))
        .connect()
        .await
        .unwrap();
    let _ = ExecutionServiceClient::new(channel.clone());
    let _ = GatewayServiceClient::new(channel.clone());
    let _ = WorkspaceServiceClient::new(channel.clone());
    let mut inbox = InboxServiceClient::new(channel);

    let response = inbox
        .claim(ClaimRequest {
            subscription_id: "present".into(),
        })
        .await
        .unwrap();
    let delivery = response.into_inner().delivery.unwrap();
    assert_eq!(delivery.payload, PAYLOAD);
    let expires_at = delivery.lease.unwrap().expires_at.unwrap();
    assert_eq!((expires_at.seconds, expires_at.nanos), (SECONDS, 123));

    let error = inbox
        .claim(ClaimRequest {
            subscription_id: "missing".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::NotFound);
    assert_eq!(error.message(), "subscription missing");
    server.abort();
}
