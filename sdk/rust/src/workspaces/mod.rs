mod create_policy;
mod resource;
mod temporary;

use crate::transport::Transport;

pub use create_policy::{
    WorkspaceCreatePolicy, WorkspaceCreatePolicyReceipt, WorkspaceCreatePolicySpec,
};
pub use resource::{
    Workspace, WorkspaceBinding, WorkspaceInspectOptions, WorkspaceInspection,
    WorkspaceListOptions, WorkspacePage, WorkspaceProviderObservation,
    WorkspaceProviderObservationStatus, WorkspaceSummary,
};
pub use temporary::TemporaryError;

#[derive(Clone)]
pub struct Workspaces(pub(crate) Transport);
