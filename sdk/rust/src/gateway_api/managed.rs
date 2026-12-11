use serde_json::Value;

use super::{
    Capability, CapabilityRegistry, CommandTarget, GatewayAdmin, Protocol, ToolBinding,
    VirtualServers,
};
use crate::{Error, Result, error::required, gateway::v1 as wire, transport::Transport};
use wire::gateway_service_client::GatewayServiceClient;

#[derive(Clone)]
pub struct Upstreams(pub(super) Transport);
#[derive(Clone)]
pub struct Grants(pub(super) Transport);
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

impl GatewayAdmin {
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
fn encode_schema(schema: Option<Value>) -> Result<Vec<u8>> {
    Ok(schema
        .as_ref()
        .map(serde_json::to_vec)
        .transpose()?
        .unwrap_or_default())
}
