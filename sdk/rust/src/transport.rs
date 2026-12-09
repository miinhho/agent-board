use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;
use tonic::{
    Request, Response, Status,
    metadata::AsciiMetadataValue,
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity},
};

use crate::{Error, Result};

const ROLE_COUNT: usize = 4;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// Bearer credentials must be issued by the server's configured identity provider.
#[derive(Clone, PartialEq, Eq)]
pub enum Credential {
    Bearer(String),
    Anonymous,
}

/// Which CA roots the client trusts for this endpoint.
#[derive(Clone, PartialEq, Eq)]
pub enum Trust {
    PublicRoots,
    CustomCa(Vec<u8>),
}

/// PEM-encoded client certificate chain and private key for mutual TLS.
#[derive(Clone, PartialEq, Eq)]
pub struct TlsIdentity {
    pub certificate: Vec<u8>,
    pub private_key: Vec<u8>,
}

/// TLS is required by default. Explicit plaintext is for trusted local endpoints only.
#[derive(Clone, PartialEq, Eq)]
pub enum TlsOptions {
    Https {
        trust: Trust,
        server_name: Option<String>,
        identity: Option<TlsIdentity>,
    },
    Plaintext,
}

impl Default for TlsOptions {
    fn default() -> Self {
        Self::Https {
            trust: Trust::PublicRoots,
            server_name: None,
            identity: None,
        }
    }
}

impl TlsOptions {
    pub fn custom_ca(pem: impl Into<Vec<u8>>) -> Self {
        Self::Https {
            trust: Trust::CustomCa(pem.into()),
            server_name: None,
            identity: None,
        }
    }
}

/// Default endpoint, security settings, and per-RPC time limit for the four services.
#[derive(Clone)]
pub struct ConnectionOptions {
    pub endpoint: String,
    pub credential: Credential,
    pub tls: TlsOptions,
    pub timeout: Duration,
}

impl ConnectionOptions {
    pub fn new(endpoint: impl Into<String>, bearer_token: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            credential: Credential::Bearer(bearer_token.into()),
            tls: TlsOptions::default(),
            timeout: DEFAULT_TIMEOUT,
        }
    }
}

/// Fields that replace the corresponding defaults for a service. Changing only the timeout
/// does not create another logical channel.
#[derive(Clone, Default)]
pub struct RoleOptions {
    pub endpoint: Option<String>,
    pub credential: Option<Credential>,
    pub tls: Option<TlsOptions>,
    pub timeout: Option<Duration>,
}

pub struct AgentBoardOptions {
    pub default: ConnectionOptions,
    pub gateway: RoleOptions,
    pub inbox: RoleOptions,
    pub workspaces: RoleOptions,
    pub execution: RoleOptions,
}

impl From<ConnectionOptions> for AgentBoardOptions {
    fn from(default: ConnectionOptions) -> Self {
        Self {
            default,
            gateway: RoleOptions::default(),
            inbox: RoleOptions::default(),
            workspaces: RoleOptions::default(),
            execution: RoleOptions::default(),
        }
    }
}

#[derive(PartialEq, Eq)]
struct RouteKey<'a> {
    endpoint: &'a str,
    credential: &'a Credential,
    tls: &'a TlsOptions,
}

struct Route {
    endpoint: Endpoint,
    channel: Option<Channel>,
    authorization: Option<AsciiMetadataValue>,
}

impl Route {
    fn new(key: &RouteKey<'_>) -> Result<Self> {
        let mut endpoint = Endpoint::from_shared(key.endpoint.to_owned())?;
        let scheme = endpoint.uri().scheme_str();
        match key.tls {
            TlsOptions::Https {
                trust,
                server_name,
                identity,
            } => {
                if scheme != Some("https") {
                    return Err(Error::Configuration("TLS requires an https endpoint"));
                }
                let mut config = match trust {
                    Trust::PublicRoots => ClientTlsConfig::new().with_webpki_roots(),
                    Trust::CustomCa(pem) => {
                        ClientTlsConfig::new().ca_certificate(Certificate::from_pem(pem))
                    }
                };
                if let Some(name) = server_name {
                    config = config.domain_name(name);
                }
                if let Some(identity) = identity {
                    config = config.identity(Identity::from_pem(
                        &identity.certificate,
                        &identity.private_key,
                    ));
                }
                endpoint = endpoint.tls_config(config)?;
            }
            TlsOptions::Plaintext if scheme != Some("http") => {
                return Err(Error::Configuration("plaintext requires an http endpoint"));
            }
            TlsOptions::Plaintext => {}
        }
        let authorization = match key.credential {
            Credential::Bearer(token) if token.is_empty() => {
                return Err(Error::Configuration("bearer token is empty"));
            }
            Credential::Bearer(token) => {
                let mut value: AsciiMetadataValue =
                    format!("Bearer {token}").parse().map_err(|_| {
                        Error::Configuration("bearer token is not valid ASCII metadata")
                    })?;
                value.set_sensitive(true);
                Some(value)
            }
            Credential::Anonymous => None,
        };
        Ok(Self {
            endpoint,
            channel: None,
            authorization,
        })
    }
}

pub(crate) struct Channels {
    namespace: String,
    routes: Mutex<Option<Vec<Route>>>,
    closed: CancellationToken,
}

impl Channels {
    pub(crate) fn new(
        namespace: String,
        options: AgentBoardOptions,
    ) -> Result<(Arc<Self>, [Transport; ROLE_COUNT])> {
        if namespace.is_empty() {
            return Err(Error::Configuration("namespace is required"));
        }
        let default = &options.default;
        let overrides = [
            &options.gateway,
            &options.inbox,
            &options.workspaces,
            &options.execution,
        ];
        let mut keys = Vec::new();
        let mut routes = Vec::new();
        let mut selections = [(0, DEFAULT_TIMEOUT); ROLE_COUNT];
        for (selection, role) in selections.iter_mut().zip(overrides) {
            let key = RouteKey {
                endpoint: role.endpoint.as_deref().unwrap_or(&default.endpoint),
                credential: role.credential.as_ref().unwrap_or(&default.credential),
                tls: role.tls.as_ref().unwrap_or(&default.tls),
            };
            let timeout = role.timeout.unwrap_or(default.timeout);
            if timeout.is_zero() || Instant::now().checked_add(timeout).is_none() {
                return Err(Error::Configuration(
                    "RPC timeout must be positive and representable",
                ));
            }
            let index = match keys.iter().position(|other| *other == key) {
                Some(index) => index,
                None => {
                    routes.push(Route::new(&key)?);
                    keys.push(key);
                    routes.len() - 1
                }
            };
            *selection = (index, timeout);
        }
        let channels = Arc::new(Self {
            namespace,
            routes: Mutex::new(Some(routes)),
            closed: CancellationToken::new(),
        });
        let transports = selections.map(|(index, timeout)| Transport {
            channels: channels.clone(),
            index,
            timeout,
        });
        Ok((channels, transports))
    }

    pub(crate) fn close(&self) {
        self.routes.lock().expect("channel pool lock").take();
        self.closed.cancel();
    }
}

#[derive(Clone)]
pub(crate) struct Transport {
    channels: Arc<Channels>,
    index: usize,
    timeout: Duration,
}

impl Transport {
    pub(crate) fn namespace(&self) -> &str {
        &self.channels.namespace
    }

    pub(crate) fn deadline(&self, outer: Option<Instant>) -> Instant {
        let deadline = Instant::now() + self.timeout;
        outer.map_or(deadline, |outer| outer.min(deadline))
    }

    pub(crate) async fn until<T>(
        &self,
        deadline: Instant,
        future: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        tokio::select! {
            biased;
            _ = self.channels.closed.cancelled() => Err(Error::Closed),
            result = timeout_at(deadline, future) => match result {
                Ok(closed @ Err(Error::Closed)) => closed,
                // Tonic and the local timer can both be ready in the same poll.
                Ok(result) if Instant::now() < deadline => result,
                _ => Err(Error::DeadlineExceeded),
            },
        }
    }

    pub(crate) async fn call<T, R, F>(
        &self,
        limit: Option<Instant>,
        body: T,
        send: impl FnOnce(Channel, Request<T>) -> F,
    ) -> Result<R>
    where
        F: Future<Output = std::result::Result<Response<R>, Status>>,
    {
        self.call_until(self.deadline(limit), body, send).await
    }

    pub(crate) async fn call_until<T, R, F>(
        &self,
        deadline: Instant,
        body: T,
        send: impl FnOnce(Channel, Request<T>) -> F,
    ) -> Result<R>
    where
        F: Future<Output = std::result::Result<Response<R>, Status>>,
    {
        self.until(deadline, async {
            let mut request = Request::new(body);
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Error::DeadlineExceeded);
            }
            request.set_timeout(remaining);
            let channel = {
                let mut routes = self.channels.routes.lock().expect("channel pool lock");
                let route = &mut routes.as_mut().ok_or(Error::Closed)?[self.index];
                if let Some(authorization) = &route.authorization {
                    request
                        .metadata_mut()
                        .insert("authorization", authorization.clone());
                }
                route
                    .channel
                    .get_or_insert_with(|| route.endpoint.connect_lazy())
                    .clone()
            };
            Ok(send(channel, request).await?.into_inner())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;

    #[tokio::test]
    async fn ready_transport_error_cannot_win_after_the_deadline() {
        let options = ConnectionOptions::new("https://localhost:443", "test");
        let (_, [transport, ..]) = Channels::new("test".into(), options.into()).unwrap();
        let failure = || async { Err::<(), _>(Status::unknown("transport error").into()) };

        let before = transport
            .until(transport.deadline(None), failure())
            .await
            .unwrap_err();
        assert_eq!(before.code(), Some(Code::Unknown));

        let elapsed = transport.until(Instant::now(), failure()).await;
        assert!(matches!(elapsed, Err(Error::DeadlineExceeded)));

        let closed = transport
            .until(Instant::now(), async { Err::<(), _>(Error::Closed) })
            .await;
        assert!(matches!(closed, Err(Error::Closed)));
    }
}
