use serde::Deserialize;
use serde_json::{Map, Value};

use crate::transport::Transport;

use super::{CapabilityRegistry, Protocol, VirtualServers};
use crate::{Result, gateway::v1 as wire};
use wire::gateway_service_client::GatewayServiceClient;

/// A JSON object, with lossless JSON numbers through serde_json's arbitrary precision support.
pub type JsonObject = Map<String, Value>;
#[derive(Clone)]
pub struct Tools(pub(super) Transport);

#[derive(Clone)]
pub struct Capabilities(pub(super) Transport);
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandTarget {
    pub id: String,
    pub revision: String,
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

impl CapabilityRegistry {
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
