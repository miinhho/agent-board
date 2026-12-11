mod runs;
mod tasks;
mod worker;

use crate::transport::Transport;

pub use runs::{
    Attempt, AttemptReason, Run, RunIdPage, RunPart, RunSummary, RunSummaryPage, Runs, WaitOptions,
};
pub use tasks::{
    Schedule, ScheduleKind, SignalPublisher, Task, TaskListItem, TaskPage, TaskSpec, Tasks,
};
pub use worker::Worker;

#[derive(Clone)]
pub struct Execution(pub(crate) Transport);

impl Execution {
    pub fn tasks(&self) -> Tasks {
        Tasks(self.0.clone())
    }

    pub fn runs(&self) -> Runs {
        Runs(self.0.clone())
    }
}

fn nonempty(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}
