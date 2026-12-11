mod caller;
mod managed;

use crate::{gateway::v1 as wire, transport::Transport};

pub use caller::{
    Capabilities, Capability, CommandTarget, Invocation, JsonObject, ToolBinding, ToolResult, Tools,
};
pub use managed::{
    A2aCardReceipt, ConfiguredGrantPage, ConfiguredGrantPrincipal, Grant, Grants, ManagedMcpTarget,
    ManagedMcpTargetKind, ManagedMcpUpstreamUse, ManagedMcpUpstreamUsesPage, ManagedVirtualServer,
    Upstream, Upstreams, VirtualServer,
};

#[derive(Clone)]
pub struct Gateway(pub(crate) Transport);
/// Gateway registry and grant operations. Grouping these APIs does not grant operator access.
#[derive(Clone)]
pub struct GatewayAdmin(Transport);
#[derive(Clone)]
pub struct CapabilityRegistry(Transport);

#[derive(Clone)]
pub struct VirtualServers(Transport);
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
}
