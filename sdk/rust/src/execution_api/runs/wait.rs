use std::time::Duration;

use futures_util::TryStreamExt;
use prost::Message;
use tokio::time::{Instant, sleep_until};
use tonic::Code;

use crate::{Error, Result, execution::v1 as wire};

use super::{Run, Runs};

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

impl Runs {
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
