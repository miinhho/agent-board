use std::time::Duration;

use futures_util::{Stream, TryStreamExt, stream};
use prost::Message;
use tokio::time::{Instant, sleep_until};
use tonic::Code;

use crate::{
    Error, Result, Timestamp,
    error::required,
    execution::v1 as wire,
    transport::Transport,
    types::{decode_duration, encode_duration},
};
use wire::execution_service_client::ExecutionServiceClient;

#[derive(Clone)]
pub struct Execution(pub(crate) Transport);

#[derive(Clone)]
pub struct Tasks(Transport);

#[derive(Clone)]
pub struct Runs(Transport);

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Run {
    pub id: String,
    pub task_id: String,
    pub state: String,
    pub input: Vec<u8>,
    pub checkpoint: Vec<u8>,
    pub signal_payload: Vec<u8>,
    pub wait_key: Option<String>,
    pub active_attempt_id: Option<String>,
    pub deadline: Option<Timestamp>,
    pub finished_at: Option<Timestamp>,
    pub exit_code: Option<i32>,
    /// Command-stop evidence is separate from the Run's lifecycle state.
    pub command_stop: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunSummary {
    pub id: String,
    pub task_id: String,
    pub state: String,
    pub created_at: Option<Timestamp>,
    pub deadline: Option<Timestamp>,
    pub finished_at: Option<Timestamp>,
    pub exit_code: Option<i32>,
    /// Command-stop evidence is separate from the Run's lifecycle state.
    pub command_stop: Option<String>,
    pub has_checkpoint: bool,
    pub wait_key: Option<String>,
    pub wait_key_omitted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunSummaryPage {
    pub runs: Vec<RunSummary>,
    pub parents: Vec<TaskListItem>,
    pub next_page_token: Option<String>,
}

impl Run {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.state.as_str(),
            "succeeded" | "failed" | "canceled" | "deadline_exceeded"
        )
    }
}

pub use wire::AttemptReason;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attempt {
    pub id: String,
    pub state: String,
    pub started_at: Option<Timestamp>,
    pub finished_at: Option<Timestamp>,
    pub exit_code: Option<i32>,
    pub number: i32,
    pub reason: AttemptReason,
    pub retried_as_attempt: i32,
    pub resumed_as_attempt: i32,
    pub retry_eligible_at: Option<Timestamp>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunIdPage {
    pub run_ids: Vec<String>,
    pub next_after_run_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunPart {
    Input,
    Checkpoint,
    SignalPayload,
}

#[derive(Debug, Clone, Copy)]
pub struct WaitOptions {
    pub timeout: Duration,
    pub poll_interval: Duration,
    /// Aggregate byte limit for a full streaming fallback; does not change unary limits.
    pub max_snapshot_bytes: usize,
}

impl Default for WaitOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(60),
            poll_interval: Duration::from_millis(250),
            max_snapshot_bytes: 32 << 20,
        }
    }
}

impl Execution {
    pub fn tasks(&self) -> Tasks {
        Tasks(self.0.clone())
    }

    pub fn runs(&self) -> Runs {
        Runs(self.0.clone())
    }

    /// Binds program operations to this Run and active Attempt. Configure this Execution facet
    /// with the verified owner/user credential supplied by the launcher, not a workload token.
    pub fn worker(&self, run_id: impl Into<String>, attempt_id: impl Into<String>) -> Worker {
        Worker {
            transport: self.0.clone(),
            run_id: run_id.into(),
            attempt_id: attempt_id.into(),
        }
    }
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

impl Runs {
    pub async fn start(&self, task_id: &str, operation_id: &str, input: Vec<u8>) -> Result<Run> {
        let reply = self.start_run(task_id, operation_id, input, false).await?;
        Ok(required(reply.run, "missing started Run")?.into())
    }

    pub async fn start_summary(
        &self,
        task_id: &str,
        operation_id: &str,
        input: Vec<u8>,
    ) -> Result<RunSummary> {
        let reply = self.start_run(task_id, operation_id, input, true).await?;
        Ok(required(reply.summary, "missing started Run summary")?.into())
    }

    async fn start_run(
        &self,
        task_id: &str,
        operation_id: &str,
        input: Vec<u8>,
        summary_only: bool,
    ) -> Result<wire::StartRunResponse> {
        self.0
            .call(
                None,
                wire::StartRunRequest {
                    namespace: self.0.namespace().to_owned(),
                    task_id: task_id.into(),
                    operation_id: operation_id.into(),
                    input,
                    summary_only,
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel)
                        .start_run(request)
                        .await
                },
            )
            .await
    }

    pub async fn get(&self, id: &str) -> Result<Run> {
        self.get_run_before(id, None).await
    }

    async fn get_run_before(&self, id: &str, limit: Option<Instant>) -> Result<Run> {
        let reply = self
            .0
            .call(
                limit,
                wire::GetRunRequest {
                    namespace: self.0.namespace().to_owned(),
                    run_id: id.into(),
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel).get_run(request).await
                },
            )
            .await?;
        Ok(required(reply.run, "missing Run")?.into())
    }

    /// Lists complete Run snapshots. For bounded ID traversal, use [`Self::ids`] instead.
    pub async fn list(&self, task_id: &str) -> Result<Vec<Run>> {
        Ok(self
            .0
            .call(
                None,
                wire::ListRunsRequest {
                    namespace: self.0.namespace().to_owned(),
                    task_id: task_id.into(),
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel)
                        .list_runs(request)
                        .await
                },
            )
            .await?
            .runs
            .into_iter()
            .map(Into::into)
            .collect())
    }

    pub async fn summary(&self, id: &str) -> Result<RunSummary> {
        let reply = self
            .0
            .call(
                None,
                wire::GetRunSummaryRequest {
                    namespace: self.0.namespace().to_owned(),
                    run_id: id.into(),
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel)
                        .get_run_summary(request)
                        .await
                },
            )
            .await?;
        Ok(required(reply.summary, "missing Run summary")?.into())
    }

    pub async fn list_summaries(
        &self,
        task_id: Option<&str>,
        page_token: Option<&str>,
        page_size: i32,
    ) -> Result<RunSummaryPage> {
        let reply = self
            .0
            .call(
                None,
                wire::ListRunSummariesRequest {
                    namespace: self.0.namespace().to_owned(),
                    task_id: task_id.unwrap_or_default().into(),
                    page_token: page_token.unwrap_or_default().into(),
                    page_size,
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel)
                        .list_run_summaries(request)
                        .await
                },
            )
            .await?;
        Ok(RunSummaryPage {
            runs: reply.runs.into_iter().map(Into::into).collect(),
            parents: reply.parents.into_iter().map(Into::into).collect(),
            next_page_token: nonempty(reply.next_page_token),
        })
    }

    /// `None` starts at the first page. Pass back the returned exclusive cursor for the next page.
    pub async fn list_ids(
        &self,
        task_id: &str,
        after: Option<&str>,
        page_size: i32,
    ) -> Result<RunIdPage> {
        self.list_ids_after(task_id, after.unwrap_or_default().into(), page_size)
            .await
    }

    async fn list_ids_after(
        &self,
        task_id: &str,
        after_run_id: String,
        page_size: i32,
    ) -> Result<RunIdPage> {
        let reply = self
            .0
            .call(
                None,
                wire::ListRunIdsRequest {
                    namespace: self.0.namespace().to_owned(),
                    task_id: task_id.into(),
                    after_run_id,
                    page_size,
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel)
                        .list_run_ids(request)
                        .await
                },
            )
            .await?;
        Ok(RunIdPage {
            run_ids: reply.run_ids,
            next_after_run_id: nonempty(reply.next_after_run_id),
        })
    }

    /// Streams Run IDs in insertion order, fetching one page at a time on demand.
    /// No RPC is issued until the stream is polled. Dropping it stops traversal without
    /// fetching another page. A page error ends traversal; use [`Self::list_ids`] for cursors.
    pub fn ids<'a>(
        &'a self,
        task_id: &'a str,
        page_size: i32,
    ) -> impl Stream<Item = Result<String>> + use<'a> {
        // An empty first cursor selects the first page; None is the end of traversal.
        stream::try_unfold(Some(String::new()), move |after| async move {
            let Some(after) = after else {
                return Ok::<_, Error>(None);
            };
            let page = self.list_ids_after(task_id, after, page_size).await?;
            Ok(Some((
                stream::iter(page.run_ids.into_iter().map(Ok)),
                page.next_after_run_id,
            )))
        })
        .try_flatten()
    }

    pub async fn list_attempts(&self, run_id: &str) -> Result<Vec<Attempt>> {
        Ok(self
            .0
            .call(
                None,
                wire::ListAttemptsRequest {
                    namespace: self.0.namespace().to_owned(),
                    run_id: run_id.into(),
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel)
                        .list_attempts(request)
                        .await
                },
            )
            .await?
            .attempts
            .into_iter()
            .map(|attempt| Attempt {
                reason: attempt.reason(),
                id: attempt.id,
                state: attempt.state,
                started_at: attempt.started_at.map(Into::into),
                finished_at: attempt.finished_at.map(Into::into),
                exit_code: attempt.exit_code,
                number: attempt.number,
                retried_as_attempt: attempt.retried_as_attempt,
                resumed_as_attempt: attempt.resumed_as_attempt,
                retry_eligible_at: attempt.retry_eligible_at.map(Into::into),
            })
            .collect())
    }

    /// Explicitly cancels a Run. If the RPC fails in transit, read the Run to reconcile whether
    /// cancellation committed. A canceled Run does not itself confirm that a process stopped.
    pub async fn cancel(&self, id: &str) -> Result<Run> {
        let reply = self.cancel_run(id, false).await?;
        Ok(required(reply.run, "missing canceled Run")?.into())
    }

    pub async fn cancel_summary(&self, id: &str) -> Result<RunSummary> {
        let reply = self.cancel_run(id, true).await?;
        Ok(required(reply.summary, "missing canceled Run summary")?.into())
    }

    async fn cancel_run(&self, id: &str, summary_only: bool) -> Result<wire::CancelRunResponse> {
        self.0
            .call(
                None,
                wire::CancelRunRequest {
                    namespace: self.0.namespace().to_owned(),
                    run_id: id.into(),
                    summary_only,
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel)
                        .cancel_run(request)
                        .await
                },
            )
            .await
    }

    /// Streams raw chunks in order. Only a successful end-of-stream completes the read.
    /// Dropping this stream cancels a partial read, not the remote Run.
    pub async fn read(
        &self,
        id: &str,
        part: RunPart,
    ) -> Result<impl Stream<Item = Result<Vec<u8>>> + use<>> {
        let part = match part {
            RunPart::Input => wire::RunPart::Input,
            RunPart::Checkpoint => wire::RunPart::Checkpoint,
            RunPart::SignalPayload => wire::RunPart::SignalPayload,
        };
        self.read_run_before(id, part, None).await
    }

    async fn read_run_before(
        &self,
        id: &str,
        part: wire::RunPart,
        limit: Option<Instant>,
    ) -> Result<impl Stream<Item = Result<Vec<u8>>> + use<>> {
        let deadline = self.0.deadline(limit);
        let stream = self
            .0
            .call_until(
                deadline,
                wire::ReadRunRequest {
                    namespace: self.0.namespace().to_owned(),
                    run_id: id.into(),
                    part: part as i32,
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel).read_run(request).await
                },
            )
            .await?;
        Ok(stream::try_unfold(
            (self.0.clone(), stream),
            move |(transport, mut stream)| async move {
                let message = transport
                    .until(deadline, async { Ok(stream.message().await?) })
                    .await?;
                Ok(message.map(|message| (message.data, (transport, stream))))
            },
        ))
    }

    /// Polls until the Run is terminal. A locally interrupted or timed-out wait never cancels it.
    /// If GetRun is too large, reads a bounded full snapshot under the same overall deadline.
    pub async fn wait(&self, id: &str, options: WaitOptions) -> Result<Run> {
        let deadline = Instant::now()
            .checked_add(options.timeout)
            .ok_or(Error::InvalidArgument("wait timeout is not representable"))?;
        loop {
            let run = match self.get_run_before(id, Some(deadline)).await {
                Err(error) if is_oversize(&error) => {
                    self.read_snapshot(id, deadline, options.max_snapshot_bytes)
                        .await?
                }
                result => result?,
            };
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::DeadlineExceeded);
            }
            if run.is_terminal() {
                return Ok(run);
            }
            let next = now + options.poll_interval.min(deadline - now);
            self.0
                .until(deadline, async {
                    sleep_until(next).await;
                    Ok(())
                })
                .await?;
        }
    }

    async fn read_snapshot(&self, id: &str, deadline: Instant, limit: usize) -> Result<Run> {
        let mut chunks = std::pin::pin!(
            self.read_run_before(id, wire::RunPart::Full, Some(deadline))
                .await?
        );
        let mut snapshot = Vec::new();
        while let Some(chunk) = chunks.try_next().await? {
            if chunk.len() > limit - snapshot.len() {
                return Err(Error::SnapshotTooLarge { limit });
            }
            snapshot.extend_from_slice(&chunk);
        }
        let run = wire::Run::decode(snapshot.as_slice())
            .map_err(|_| Error::Protocol("invalid full Run snapshot"))?;
        if run.id != id {
            return Err(Error::Protocol("full Run snapshot has the wrong ID"));
        }
        Ok(run.into())
    }
}

#[derive(Clone)]
pub struct Worker {
    transport: Transport,
    run_id: String,
    attempt_id: String,
}

impl Worker {
    pub async fn checkpoint(&self, checkpoint: Vec<u8>) -> Result<()> {
        self.transport
            .call(
                None,
                wire::SaveCheckpointRequest {
                    namespace: self.transport.namespace().to_owned(),
                    run_id: self.run_id.clone(),
                    attempt_id: self.attempt_id.clone(),
                    checkpoint,
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel)
                        .save_checkpoint(request)
                        .await
                },
            )
            .await?;
        Ok(())
    }

    pub async fn prepare_wait(&self, key: &str) -> Result<()> {
        self.transport
            .call(
                None,
                wire::PrepareWaitRequest {
                    namespace: self.transport.namespace().to_owned(),
                    run_id: self.run_id.clone(),
                    attempt_id: self.attempt_id.clone(),
                    key: key.into(),
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel)
                        .prepare_wait(request)
                        .await
                },
            )
            .await?;
        Ok(())
    }

    pub async fn park(&self, key: &str) -> Result<()> {
        self.transport
            .call(
                None,
                wire::ParkAttemptRequest {
                    namespace: self.transport.namespace().to_owned(),
                    run_id: self.run_id.clone(),
                    attempt_id: self.attempt_id.clone(),
                    key: key.into(),
                },
                |channel, request| async move {
                    ExecutionServiceClient::new(channel)
                        .park_attempt(request)
                        .await
                },
            )
            .await?;
        Ok(())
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

impl From<wire::Run> for Run {
    fn from(run: wire::Run) -> Self {
        Self {
            id: run.id,
            task_id: run.task_id,
            state: run.state,
            input: run.input,
            checkpoint: run.checkpoint,
            signal_payload: run.signal_payload,
            wait_key: nonempty(run.wait_key),
            active_attempt_id: nonempty(run.active_attempt_id),
            deadline: run.deadline.map(Into::into),
            finished_at: run.finished_at.map(Into::into),
            exit_code: run.exit_code,
            command_stop: nonempty(run.command_stop),
        }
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

impl From<wire::RunSummary> for RunSummary {
    fn from(run: wire::RunSummary) -> Self {
        Self {
            id: run.id,
            task_id: run.task_id,
            state: run.state,
            created_at: run.created_at.map(Into::into),
            deadline: run.deadline.map(Into::into),
            finished_at: run.finished_at.map(Into::into),
            exit_code: run.exit_code,
            command_stop: nonempty(run.command_stop),
            has_checkpoint: run.has_checkpoint,
            wait_key: nonempty(run.wait_key),
            wait_key_omitted: run.wait_key_omitted,
        }
    }
}

fn is_oversize(error: &Error) -> bool {
    error.status().is_some_and(|status| {
        // Tonic reports an oversized inbound message as OutOfRange, unlike grpc-go.
        status.code() == Code::ResourceExhausted
            || status.code() == Code::OutOfRange
                && status
                    .message()
                    .starts_with("Error, decoded message length too large:")
    })
}

fn nonempty(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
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
