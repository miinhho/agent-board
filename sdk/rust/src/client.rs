use std::sync::Arc;

use crate::{
    AgentBoardOptions, Execution, Gateway, Inbox, Result, Workspaces, transport::Channels,
};

/// Owns the connections shared by the four service facets. Constructing an AgentBoard validates
/// configuration but does not need a Tokio runtime or open any connection. RPCs need Tokio.
///
/// Cloned facets remain tied to this app: keeping a facet does not keep the app open.
pub struct AgentBoard {
    channels: Arc<Channels>,
    gateway: Gateway,
    inbox: Inbox,
    workspaces: Workspaces,
    execution: Execution,
}

impl AgentBoard {
    pub fn new(
        namespace: impl Into<String>,
        options: impl Into<AgentBoardOptions>,
    ) -> Result<Self> {
        let (channels, [gateway, inbox, workspaces, execution]) =
            Channels::new(namespace.into(), options.into())?;
        Ok(Self {
            channels,
            gateway: Gateway(gateway),
            inbox: Inbox(inbox),
            workspaces: Workspaces(workspaces),
            execution: Execution(execution),
        })
    }

    pub fn gateway(&self) -> Gateway {
        self.gateway.clone()
    }

    pub fn inbox(&self) -> Inbox {
        self.inbox.clone()
    }

    pub fn workspaces(&self) -> Workspaces {
        self.workspaces.clone()
    }

    pub fn execution(&self) -> Execution {
        self.execution.clone()
    }

    /// Idempotently closes local transports and prevents further calls. This does not settle
    /// deliveries, delete Workspaces, or cancel remote Runs. In-flight operations may already
    /// have committed before their local RPC was interrupted.
    pub fn close(&self) {
        self.channels.close();
    }
}

impl Drop for AgentBoard {
    fn drop(&mut self) {
        self.close();
    }
}
