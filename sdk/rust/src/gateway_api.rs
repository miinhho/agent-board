use serde::Deserialize;
use serde_json::{Map, Value};

use crate::{Error, Result, error::required, gateway::v1 as wire, transport::Transport};
use wire::gateway_service_client::GatewayServiceClient;

/// A JSON object, with lossless JSON numbers through serde_json's arbitrary precision support.
pub type JsonObject = Map<String, Value>;

#[derive(Clone)]
pub struct Gateway(pub(crate) Transport);

#[derive(Clone)]
pub struct Tools(Transport);

#[derive(Clone)]
pub struct Capabilities(Transport);

/// Gateway registry and grant operations. Grouping these APIs does not grant operator access.
#[derive(Clone)]
pub struct GatewayAdmin(Transport);

#[derive(Clone)]
pub struct Upstreams(Transport);

#[derive(Clone)]
pub struct CapabilityRegistry(Transport);

#[derive(Clone)]
pub struct VirtualServers(Transport);

#[derive(Clone)]
pub struct Grants(Transport);

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolResult {
    /// MCP content blocks, including their protocol-specific properties.
    #[serde(default, deserialize_with = "deserialize_content")]
    pub content: Vec<Value>,
    pub structured_content: Option<Value>,
    #[serde(default)]
    pub is_error: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Invocation {
    pub output: Value,
    pub failed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    Unspecified,
    Mcp,
    A2a,
    Unknown(i32),
}

impl From<i32> for Protocol {
    fn from(value: i32) -> Self {
        match wire::Protocol::try_from(value) {
            Ok(wire::Protocol::Unspecified) => Self::Unspecified,
            Ok(wire::Protocol::Mcp) => Self::Mcp,
            Ok(wire::Protocol::A2a) => Self::A2a,
            Err(_) => Self::Unknown(value),
        }
    }
}

impl From<Protocol> for i32 {
    fn from(value: Protocol) -> Self {
        match value {
            Protocol::Unspecified => wire::Protocol::Unspecified as i32,
            Protocol::Mcp => wire::Protocol::Mcp as i32,
            Protocol::A2a => wire::Protocol::A2a as i32,
            Protocol::Unknown(value) => value,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Upstream {
    pub id: String,
    pub endpoint: String,
    pub protocol: Protocol,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct A2aCardReceipt {
    pub upstream: Upstream,
    pub streaming: bool,
    pub push: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandTarget {
    pub id: String,
    pub revision: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedMcpTarget {
    pub capability_id: String,
    /// Empty identifies the exact unversioned capability, not the latest revision.
    pub revision: String,
    pub target: ManagedMcpTargetKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManagedMcpTargetKind {
    McpUpstream { upstream_id: String, tool: String },
    Command(CommandTarget),
}

impl TryFrom<wire::ManagedMcpTarget> for ManagedMcpTarget {
    type Error = Error;

    fn try_from(item: wire::ManagedMcpTarget) -> Result<Self> {
        use wire::managed_mcp_target::Target;

        let target = match required(item.target, "missing managed MCP target kind")? {
            Target::McpUpstream(target) => ManagedMcpTargetKind::McpUpstream {
                upstream_id: target.upstream_id,
                tool: target.tool,
            },
            Target::Command(target) => ManagedMcpTargetKind::Command(CommandTarget {
                id: target.id,
                revision: target.revision,
            }),
        };
        Ok(Self {
            capability_id: item.capability_id,
            revision: item.revision,
            target,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedMcpUpstreamUse {
    pub capability_id: String,
    /// Empty identifies the exact unversioned capability.
    pub revision: String,
    pub upstream_tool: String,
    pub publication_id: String,
    pub alias: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedMcpUpstreamUsesPage {
    pub uses: Vec<ManagedMcpUpstreamUse>,
    pub next_page_token: Option<String>,
    pub unused: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Capability {
    pub id: String,
    pub revision: String,
    pub upstream_id: String,
    pub upstream_tool: String,
    pub permission: String,
    pub description: String,
    pub protocol: Protocol,
    pub command: Option<CommandTarget>,
    pub input_schema: Option<Value>,
    pub output_schema: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolBinding {
    pub alias: String,
    pub capability_id: String,
    pub revision: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VirtualServer {
    pub id: String,
    pub tools: Vec<ToolBinding>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedVirtualServer {
    pub virtual_server: VirtualServer,
    pub content_tag: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grant {
    pub principal_kind: String,
    pub subject_id: String,
    pub permission: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfiguredGrantPrincipal {
    pub principal_kind: String,
    pub subject_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfiguredGrantPage {
    pub permission: String,
    pub principals: Vec<ConfiguredGrantPrincipal>,
    pub next_page_token: Option<String>,
}

impl Gateway {
    pub fn tools(&self) -> Tools {
        Tools(self.0.clone())
    }

    pub fn capabilities(&self) -> Capabilities {
        Capabilities(self.0.clone())
    }

    pub fn admin(&self) -> GatewayAdmin {
        GatewayAdmin(self.0.clone())
    }
}

impl GatewayAdmin {
    pub fn upstreams(&self) -> Upstreams {
        Upstreams(self.0.clone())
    }

    pub fn capabilities(&self) -> CapabilityRegistry {
        CapabilityRegistry(self.0.clone())
    }

    pub fn virtual_servers(&self) -> VirtualServers {
        VirtualServers(self.0.clone())
    }

    pub fn grants(&self) -> Grants {
        Grants(self.0.clone())
    }

    /// Lists configured MCP targets in the bound namespace, not live eligibility.
    pub async fn list_managed_mcp_targets(&self) -> Result<Vec<ManagedMcpTarget>> {
        let reply = self
            .0
            .call(
                None,
                wire::ListManagedMcpTargetsRequest {
                    namespace: self.0.namespace().to_owned(),
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel)
                        .list_managed_mcp_targets(request)
                        .await
                },
            )
            .await?;
        reply.targets.into_iter().map(TryInto::try_into).collect()
    }
}

impl Tools {
    pub async fn list(&self, virtual_server_id: &str) -> Result<Vec<ToolBinding>> {
        Ok(self
            .0
            .call(
                None,
                wire::ListToolsRequest {
                    namespace: self.0.namespace().to_owned(),
                    virtual_server_id: virtual_server_id.into(),
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel).list_tools(request).await
                },
            )
            .await?
            .tools
            .into_iter()
            .map(Into::into)
            .collect())
    }

    pub async fn call(
        &self,
        virtual_server_id: &str,
        alias: &str,
        arguments: &JsonObject,
    ) -> Result<ToolResult> {
        let result = self
            .0
            .call(
                None,
                wire::CallToolRequest {
                    namespace: self.0.namespace().to_owned(),
                    virtual_server_id: virtual_server_id.into(),
                    alias: alias.into(),
                    arguments_json: serde_json::to_vec(arguments)?,
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel).call_tool(request).await
                },
            )
            .await?;
        Ok(serde_json::from_slice(&result.result_json)?)
    }
}

impl Capabilities {
    pub async fn invoke(&self, id: &str, revision: &str, input: &JsonObject) -> Result<Invocation> {
        let result = self
            .0
            .call(
                None,
                wire::InvokeCapabilityRequest {
                    namespace: self.0.namespace().to_owned(),
                    capability_id: id.into(),
                    revision: revision.into(),
                    input_json: serde_json::to_vec(input)?,
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel)
                        .invoke_capability(request)
                        .await
                },
            )
            .await?;
        Ok(Invocation {
            output: serde_json::from_slice(&result.output_json)?,
            failed: result.failed,
        })
    }
}

impl Upstreams {
    pub async fn put(&self, upstream: Upstream) -> Result<()> {
        self.0
            .call(
                None,
                wire::PutUpstreamRequest {
                    namespace: self.0.namespace().to_owned(),
                    upstream: Some(wire::Upstream {
                        id: upstream.id,
                        endpoint: upstream.endpoint,
                        protocol: upstream.protocol.into(),
                    }),
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel)
                        .put_upstream(request)
                        .await
                },
            )
            .await?;
        Ok(())
    }

    /// Registers the selected interface from a deployment-approved Agent Card.
    pub async fn register_a2a_card(&self, upstream_id: &str) -> Result<A2aCardReceipt> {
        let reply = self
            .0
            .call(
                None,
                wire::RegisterA2aCardRequest {
                    namespace: self.0.namespace().to_owned(),
                    upstream_id: upstream_id.into(),
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel)
                        .register_a2a_card(request)
                        .await
                },
            )
            .await?;
        let upstream = required(reply.upstream, "A2A card receipt upstream")?;
        Ok(A2aCardReceipt {
            upstream: Upstream {
                id: upstream.id,
                endpoint: upstream.endpoint,
                protocol: upstream.protocol.into(),
            },
            streaming: reply.streaming,
            push: reply.push,
        })
    }

    /// Lists upstreams in the bound namespace. This requires operator access.
    pub async fn list(&self) -> Result<Vec<Upstream>> {
        Ok(self
            .0
            .call(
                None,
                wire::ListUpstreamsRequest {
                    namespace: self.0.namespace().to_owned(),
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel)
                        .list_upstreams(request)
                        .await
                },
            )
            .await?
            .upstreams
            .into_iter()
            .map(|upstream| Upstream {
                id: upstream.id,
                endpoint: upstream.endpoint,
                protocol: upstream.protocol.into(),
            })
            .collect())
    }

    /// Reads saved MCP relationships, not live exposure. This requires operator access.
    pub async fn list_uses(
        &self,
        upstream_id: &str,
        page_token: Option<&str>,
        page_size: i32,
    ) -> Result<ManagedMcpUpstreamUsesPage> {
        let reply = self
            .0
            .call(
                None,
                wire::ListManagedMcpUpstreamUsesRequest {
                    namespace: self.0.namespace().to_owned(),
                    upstream_id: upstream_id.into(),
                    page_token: page_token.unwrap_or_default().into(),
                    page_size,
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel)
                        .list_managed_mcp_upstream_uses(request)
                        .await
                },
            )
            .await?;
        Ok(ManagedMcpUpstreamUsesPage {
            uses: reply
                .uses
                .into_iter()
                .map(|item| ManagedMcpUpstreamUse {
                    capability_id: item.capability_id,
                    revision: item.revision,
                    upstream_tool: item.upstream_tool,
                    publication_id: item.publication_id,
                    alias: item.alias,
                })
                .collect(),
            next_page_token: (!reply.next_page_token.is_empty()).then_some(reply.next_page_token),
            unused: reply.unused,
        })
    }
}

impl CapabilityRegistry {
    pub async fn put(&self, capability: Capability) -> Result<()> {
        self.0
            .call(
                None,
                wire::PutCapabilityRequest {
                    namespace: self.0.namespace().to_owned(),
                    capability: Some(wire::Capability {
                        id: capability.id,
                        revision: capability.revision,
                        upstream_id: capability.upstream_id,
                        upstream_tool: capability.upstream_tool,
                        permission: capability.permission,
                        description: capability.description,
                        protocol: capability.protocol.into(),
                        command: capability.command.map(|command| wire::CommandTarget {
                            id: command.id,
                            revision: command.revision,
                        }),
                        input_schema_json: encode_schema(capability.input_schema)?,
                        output_schema_json: encode_schema(capability.output_schema)?,
                    }),
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel)
                        .put_capability(request)
                        .await
                },
            )
            .await?;
        Ok(())
    }

    /// Lists only capabilities discoverable by the current principal.
    pub async fn list(&self) -> Result<Vec<Capability>> {
        self.0
            .call(
                None,
                wire::ListCapabilitiesRequest {
                    namespace: self.0.namespace().to_owned(),
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel)
                        .list_capabilities(request)
                        .await
                },
            )
            .await?
            .capabilities
            .into_iter()
            .map(|capability| {
                Ok(Capability {
                    id: capability.id,
                    revision: capability.revision,
                    upstream_id: capability.upstream_id,
                    upstream_tool: capability.upstream_tool,
                    permission: capability.permission,
                    description: capability.description,
                    protocol: capability.protocol.into(),
                    command: capability.command.map(|command| CommandTarget {
                        id: command.id,
                        revision: command.revision,
                    }),
                    input_schema: decode_schema(&capability.input_schema_json)?,
                    output_schema: decode_schema(&capability.output_schema_json)?,
                })
            })
            .collect()
    }
}

impl VirtualServers {
    pub async fn put(&self, server: VirtualServer) -> Result<()> {
        self.0
            .call(
                None,
                wire::PutVirtualServerRequest {
                    namespace: self.0.namespace().to_owned(),
                    virtual_server: Some(server.into()),
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel)
                        .put_virtual_server(request)
                        .await
                },
            )
            .await?;
        Ok(())
    }

    /// Returns discoverable virtual-server IDs, not an inventory of all configured servers.
    pub async fn list(&self) -> Result<Vec<String>> {
        Ok(self
            .0
            .call(
                None,
                wire::ListVirtualServersRequest {
                    namespace: self.0.namespace().to_owned(),
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel)
                        .list_virtual_servers(request)
                        .await
                },
            )
            .await?
            .ids)
    }

    /// Returns the operator inventory in the bound namespace.
    pub async fn list_managed(&self) -> Result<Vec<String>> {
        Ok(self
            .0
            .call(
                None,
                wire::ListManagedVirtualServersRequest {
                    namespace: self.0.namespace().to_owned(),
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel)
                        .list_managed_virtual_servers(request)
                        .await
                },
            )
            .await?
            .ids)
    }

    /// Returns the complete publication, including bindings hidden from discovery.
    pub async fn get_managed(&self, id: &str) -> Result<ManagedVirtualServer> {
        let reply = self
            .0
            .call(
                None,
                wire::GetManagedVirtualServerRequest {
                    namespace: self.0.namespace().to_owned(),
                    virtual_server_id: id.to_owned(),
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel)
                        .get_managed_virtual_server(request)
                        .await
                },
            )
            .await?;
        let server = required(reply.virtual_server, "managed virtual server")?;
        if reply.content_tag.is_empty() {
            return Err(Error::Protocol(
                "missing managed virtual server content tag",
            ));
        }
        Ok(ManagedVirtualServer {
            virtual_server: VirtualServer {
                id: server.id,
                tools: server.tools.into_iter().map(ToolBinding::from).collect(),
            },
            content_tag: reply.content_tag,
        })
    }

    /// Creates a publication without overwriting an existing ID.
    pub async fn create(&self, server: VirtualServer) -> Result<()> {
        self.0
            .call(
                None,
                wire::CreateVirtualServerRequest {
                    namespace: self.0.namespace().to_owned(),
                    virtual_server: Some(server.into()),
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel)
                        .create_virtual_server(request)
                        .await
                },
            )
            .await?;
        Ok(())
    }

    /// Replaces the complete publication only if its content tag still matches.
    pub async fn replace(&self, server: VirtualServer, expected_content_tag: &str) -> Result<()> {
        self.0
            .call(
                None,
                wire::ReplaceVirtualServerRequest {
                    namespace: self.0.namespace().to_owned(),
                    virtual_server: Some(server.into()),
                    expected_content_tag: expected_content_tag.to_owned(),
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel)
                        .replace_virtual_server(request)
                        .await
                },
            )
            .await?;
        Ok(())
    }
}

impl Grants {
    /// Lists grants in the bound namespace (requires operator authorization).
    pub async fn list(&self) -> Result<Vec<Grant>> {
        let reply = self
            .0
            .call(
                None,
                wire::ListGrantsRequest {
                    namespace: self.0.namespace().to_owned(),
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel)
                        .list_grants(request)
                        .await
                },
            )
            .await?;
        Ok(reply
            .grants
            .into_iter()
            .map(|grant| Grant {
                principal_kind: grant.principal_kind,
                subject_id: grant.subject_id,
                permission: grant.permission,
            })
            .collect())
    }

    /// Inspect an exact saved alias; an empty binding revision is unversioned.
    pub async fn for_saved_binding(
        &self,
        publication_id: &str,
        binding: &ToolBinding,
        page_token: Option<&str>,
        page_size: i32,
    ) -> Result<ConfiguredGrantPage> {
        self.read_configured(
            wire::configured_grant_source::Selector::Binding(wire::ConfiguredGrantBinding {
                publication_id: publication_id.to_owned(),
                alias: binding.alias.clone(),
                capability_id: binding.capability_id.clone(),
                public_revision: Some(binding.revision.clone()),
            }),
            page_token,
            page_size,
        )
        .await
    }

    /// Inspect the public capability revision, not the provider revision.
    pub async fn for_command_revision(
        &self,
        capability_id: &str,
        revision: &str,
        page_token: Option<&str>,
        page_size: i32,
    ) -> Result<ConfiguredGrantPage> {
        self.read_configured(
            wire::configured_grant_source::Selector::Command(wire::ConfiguredGrantCommand {
                capability_id: capability_id.to_owned(),
                public_revision: Some(revision.to_owned()),
            }),
            page_token,
            page_size,
        )
        .await
    }

    async fn read_configured(
        &self,
        selector: wire::configured_grant_source::Selector,
        page_token: Option<&str>,
        page_size: i32,
    ) -> Result<ConfiguredGrantPage> {
        let reply = self
            .0
            .call(
                None,
                wire::ReadConfiguredGrantContextRequest {
                    namespace: self.0.namespace().to_owned(),
                    source: Some(wire::ConfiguredGrantSource {
                        selector: Some(selector),
                    }),
                    page_token: page_token.unwrap_or_default().to_owned(),
                    page_size,
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel)
                        .read_configured_grant_context(request)
                        .await
                },
            )
            .await?;
        Ok(ConfiguredGrantPage {
            permission: reply.permission,
            principals: reply
                .principals
                .into_iter()
                .map(|p| ConfiguredGrantPrincipal {
                    principal_kind: p.principal_kind,
                    subject_id: p.subject_id,
                })
                .collect(),
            next_page_token: (!reply.next_page_token.is_empty()).then_some(reply.next_page_token),
        })
    }

    pub async fn allow(&self, grant: Grant) -> Result<()> {
        self.set_grant(grant, true).await
    }

    pub async fn revoke(&self, grant: Grant) -> Result<()> {
        self.set_grant(grant, false).await
    }

    async fn set_grant(&self, grant: Grant, allowed: bool) -> Result<()> {
        self.0
            .call(
                None,
                wire::SetGrantRequest {
                    namespace: self.0.namespace().to_owned(),
                    grant: Some(wire::Grant {
                        principal_kind: grant.principal_kind,
                        subject_id: grant.subject_id,
                        permission: grant.permission,
                    }),
                    allowed,
                },
                |channel, request| async move {
                    GatewayServiceClient::new(channel).set_grant(request).await
                },
            )
            .await?;
        Ok(())
    }
}

impl From<VirtualServer> for wire::VirtualServer {
    fn from(server: VirtualServer) -> Self {
        Self {
            id: server.id,
            tools: server
                .tools
                .into_iter()
                .map(|binding| wire::ToolBinding {
                    alias: binding.alias,
                    capability_id: binding.capability_id,
                    revision: binding.revision,
                })
                .collect(),
        }
    }
}

impl From<wire::ToolBinding> for ToolBinding {
    fn from(binding: wire::ToolBinding) -> Self {
        Self {
            alias: binding.alias,
            capability_id: binding.capability_id,
            revision: binding.revision,
        }
    }
}

fn encode_schema(schema: Option<Value>) -> Result<Vec<u8>> {
    Ok(schema
        .as_ref()
        .map(serde_json::to_vec)
        .transpose()?
        .unwrap_or_default())
}

fn decode_schema(schema: &[u8]) -> Result<Option<Value>> {
    if schema.is_empty() {
        Ok(None)
    } else {
        Ok(Some(serde_json::from_slice(schema)?))
    }
}

fn deserialize_content<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<Value>, D::Error> {
    Ok(Option::deserialize(deserializer)?.unwrap_or_default())
}
