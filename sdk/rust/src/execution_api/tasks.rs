use std::time::Duration;

use super::nonempty;
use crate::types::{decode_duration, encode_duration};
use crate::{
    Error, Result, Timestamp, error::required, execution::v1 as wire, transport::Transport,
};
use wire::execution_service_client::ExecutionServiceClient;

#[derive(Clone)]
pub struct Tasks(pub(super) Transport);
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ScheduleKind {
    #[default]
    Unspecified,
    Manual,
    Immediate,
    Once,
    Recurring,
    Event,
    Unknown(i32),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Schedule {
    pub kind: ScheduleKind,
    pub at: Option<Timestamp>,
    pub every: Option<Duration>,
    pub cron: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalPublisher {
    pub subject_id: String,
    pub kind: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskSpec {
    pub workspace_id: String,
    pub argv: Vec<String>,
    pub schedule: Option<Schedule>,
    pub signal_subscription_id: String,
    pub signal_publisher: Option<SignalPublisher>,
    pub run_timeout: Option<Duration>,
    pub attempt_timeout: Option<Duration>,
    pub retry_delay: Option<Duration>,
    pub max_failures: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Task {
    pub id: String,
    pub spec: TaskSpec,
    pub initial_run_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskListItem {
    pub id: String,
    pub workspace_id: String,
    pub executable: String,
    pub schedule_kind: ScheduleKind,
    pub created_at: Option<Timestamp>,
    pub workspace_id_omitted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskPage {
    pub tasks: Vec<TaskListItem>,
    pub next_page_token: Option<String>,
}
impl Tasks {
    pub async fn create(&self, operation_id: &str, spec: TaskSpec) -> Result<Task> {
        let reply = self
            .0
            .call(
                None,
                wire::CreateTaskRequest {
                    namespace: self.0.namespace().to_owned(),
                    operation_id: operation_id.into(),
                    spec: Some(spec.try_into()?),
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel)
                        .create_task(request)
                        .await
                },
            )
            .await?;
        required(reply.task, "missing created Task")?.try_into()
    }

    pub async fn get(&self, id: &str) -> Result<Task> {
        let reply = self
            .0
            .call(
                None,
                wire::GetTaskRequest {
                    namespace: self.0.namespace().to_owned(),
                    task_id: id.into(),
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel).get_task(request).await
                },
            )
            .await?;
        required(reply.task, "missing Task")?.try_into()
    }

    /// A page with a next token may be empty without exhausting the list.
    pub async fn list(
        &self,
        workspace_id: Option<&str>,
        page_token: Option<&str>,
        page_size: i32,
    ) -> Result<TaskPage> {
        let reply = self
            .0
            .call(
                None,
                wire::ListTasksRequest {
                    namespace: self.0.namespace().to_owned(),
                    workspace_id: workspace_id.unwrap_or_default().into(),
                    page_token: page_token.unwrap_or_default().into(),
                    page_size,
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel)
                        .list_tasks(request)
                        .await
                },
            )
            .await?;
        Ok(TaskPage {
            tasks: reply.tasks.into_iter().map(Into::into).collect(),
            next_page_token: nonempty(reply.next_page_token),
        })
    }

    /// Continue with the same filters whenever a token is returned, even for an empty batch.
    pub async fn search(
        &self,
        workspace_id: Option<&str>,
        executable_query: Option<&str>,
        page_token: Option<&str>,
        page_size: i32,
    ) -> Result<TaskPage> {
        let reply = self
            .0
            .call(
                None,
                wire::SearchTasksRequest {
                    namespace: self.0.namespace().to_owned(),
                    workspace_id: workspace_id.unwrap_or_default().into(),
                    executable_query: executable_query.unwrap_or_default().into(),
                    page_token: page_token.unwrap_or_default().into(),
                    page_size,
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel)
                        .search_tasks(request)
                        .await
                },
            )
            .await?;
        Ok(TaskPage {
            tasks: reply.tasks.into_iter().map(Into::into).collect(),
            next_page_token: nonempty(reply.next_page_token),
        })
    }
}
impl TryFrom<TaskSpec> for wire::TaskSpec {
    type Error = Error;

    fn try_from(spec: TaskSpec) -> Result<Self> {
        Ok(Self {
            workspace_id: spec.workspace_id,
            argv: spec.argv,
            schedule: spec
                .schedule
                .map(|schedule| -> Result<_> {
                    Ok(wire::Schedule {
                        kind: encode_schedule_kind(schedule.kind),
                        at: schedule.at.map(Into::into),
                        every: schedule.every.map(encode_duration).transpose()?,
                        cron: schedule.cron,
                    })
                })
                .transpose()?,
            signal_subscription_id: spec.signal_subscription_id,
            signal_publisher: spec.signal_publisher.map(|publisher| wire::Publisher {
                subject_id: publisher.subject_id,
                kind: publisher.kind,
            }),
            run_timeout: spec.run_timeout.map(encode_duration).transpose()?,
            attempt_timeout: spec.attempt_timeout.map(encode_duration).transpose()?,
            retry_delay: spec.retry_delay.map(encode_duration).transpose()?,
            max_failures: spec.max_failures,
        })
    }
}

impl TryFrom<wire::Task> for Task {
    type Error = Error;

    fn try_from(task: wire::Task) -> Result<Self> {
        let spec = required(task.spec, "missing Task spec")?;
        Ok(Self {
            id: task.id,
            initial_run_id: nonempty(task.initial_run_id),
            spec: TaskSpec {
                workspace_id: spec.workspace_id,
                argv: spec.argv,
                schedule: spec
                    .schedule
                    .map(|schedule| -> Result<_> {
                        Ok(Schedule {
                            kind: decode_schedule_kind(schedule.kind),
                            at: schedule.at.map(Into::into),
                            every: schedule.every.map(decode_duration).transpose()?,
                            cron: schedule.cron,
                        })
                    })
                    .transpose()?,
                signal_subscription_id: spec.signal_subscription_id,
                signal_publisher: spec.signal_publisher.map(|publisher| SignalPublisher {
                    subject_id: publisher.subject_id,
                    kind: publisher.kind,
                }),
                run_timeout: spec.run_timeout.map(decode_duration).transpose()?,
                attempt_timeout: spec.attempt_timeout.map(decode_duration).transpose()?,
                retry_delay: spec.retry_delay.map(decode_duration).transpose()?,
                max_failures: spec.max_failures,
            },
        })
    }
}
impl From<wire::TaskListItem> for TaskListItem {
    fn from(task: wire::TaskListItem) -> Self {
        Self {
            id: task.id,
            workspace_id: task.workspace_id,
            executable: task.executable,
            schedule_kind: decode_schedule_kind(task.schedule_kind),
            created_at: task.created_at.map(Into::into),
            workspace_id_omitted: task.workspace_id_omitted,
        }
    }
}
fn encode_schedule_kind(kind: ScheduleKind) -> i32 {
    match kind {
        ScheduleKind::Unspecified => wire::ScheduleKind::Unspecified as i32,
        ScheduleKind::Manual => wire::ScheduleKind::Manual as i32,
        ScheduleKind::Immediate => wire::ScheduleKind::Immediate as i32,
        ScheduleKind::Once => wire::ScheduleKind::Once as i32,
        ScheduleKind::Recurring => wire::ScheduleKind::Recurring as i32,
        ScheduleKind::Event => wire::ScheduleKind::Event as i32,
        ScheduleKind::Unknown(value) => value,
    }
}

fn decode_schedule_kind(kind: i32) -> ScheduleKind {
    match wire::ScheduleKind::try_from(kind) {
        Ok(wire::ScheduleKind::Unspecified) => ScheduleKind::Unspecified,
        Ok(wire::ScheduleKind::Manual) => ScheduleKind::Manual,
        Ok(wire::ScheduleKind::Immediate) => ScheduleKind::Immediate,
        Ok(wire::ScheduleKind::Once) => ScheduleKind::Once,
        Ok(wire::ScheduleKind::Recurring) => ScheduleKind::Recurring,
        Ok(wire::ScheduleKind::Event) => ScheduleKind::Event,
        Err(_) => ScheduleKind::Unknown(kind),
    }
}
