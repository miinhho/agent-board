mod wait;

use futures_util::{Stream, TryStreamExt, stream};
use tokio::time::Instant;

use super::{TaskListItem, nonempty};
use crate::{
    Error, Result, Timestamp, error::required, execution::v1 as wire, transport::Transport,
};
pub use wait::WaitOptions;
use wire::execution_service_client::ExecutionServiceClient;

#[derive(Clone)]
pub struct Runs(pub(super) Transport);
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
