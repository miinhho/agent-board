include!("generated/mod.rs");

mod client;
mod error;
mod execution_api;
mod gateway_api;
mod inbox_api;
mod transport;
mod types;
mod workload_assignment;
mod workspaces;

pub use client::AgentBoard;
pub use error::{Error, Result};
pub use execution::v1::{WorkloadAssignment, WorkloadAssignmentAction, WorkloadAssignmentReceipt};
pub use execution_api::{
    Attempt, AttemptReason, Execution, Run, RunIdPage, RunPart, RunSummary, RunSummaryPage, Runs,
    Schedule, ScheduleKind, SignalPublisher, Task, TaskListItem, TaskPage, TaskSpec, Tasks,
    WaitOptions, Worker,
};
pub use gateway_api::{
    A2aCardReceipt, Capabilities, Capability, CapabilityRegistry, CommandTarget,
    ConfiguredGrantPage, ConfiguredGrantPrincipal, Gateway, GatewayAdmin, Grant, Grants,
    Invocation, JsonObject, ManagedMcpTarget, ManagedMcpTargetKind, ManagedMcpUpstreamUse,
    ManagedMcpUpstreamUsesPage, ManagedVirtualServer, Protocol, ToolBinding, ToolResult, Tools,
    Upstream, Upstreams, VirtualServer, VirtualServers,
};
pub use inbox_api::{
    Delivery, DeliveryDetail, DeliveryPage, DeliveryState, DeliverySummary, Inbox,
    PublicationDeliveryPage, PublicationDeliverySummary, PublicationReceipt, Publisher,
    SearchDeliveriesOptions, SearchSubscriptionsOptions, SubscriptionPage, SubscriptionReceipt,
    SubscriptionSummary, SubscriptionWorkloadPage,
};
pub use transport::{
    AgentBoardOptions, ConnectionOptions, Credential, RoleOptions, TlsIdentity, TlsOptions, Trust,
};
pub use types::Timestamp;
pub use workspaces::{
    TemporaryError, Workspace, WorkspaceBinding, WorkspaceCreatePolicy,
    WorkspaceCreatePolicyReceipt, WorkspaceCreatePolicySpec, WorkspaceInspectOptions,
    WorkspaceInspection, WorkspaceListOptions, WorkspacePage, WorkspaceProviderObservation,
    WorkspaceProviderObservationStatus, WorkspaceSummary, Workspaces,
};
