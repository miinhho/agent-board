import type { Attempt, RunSummary } from "@agent-board/sdk";
import { AttemptReason } from "@agent-board/sdk";
import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import {
  Table,
  TableBody,
  TableCell,
  TableHeader,
  TableHeaderCell,
  TableRow,
} from "@astryxdesign/core/Table";
import { Text } from "@astryxdesign/core/Text";
import * as stylex from "@stylexjs/stylex";
import { useEffect, useRef, useState } from "react";
import type { ApiFailure, ApiResult } from "../../server/session.server";
import { getCheckpointPreview, requestRunCancel } from "./execution.functions";
import type { ExecutionSearch } from "./execution-search";
import type { CheckpointPreview } from "./execution.server";
import {
  ExecutionLink,
  Fact,
  Problem,
  Time,
  executionStyles,
  failureMessages,
  runStateLabel,
} from "./execution-ui";
import { RunStatus } from "./RunStatus";
import { runElapsed } from "./run-elapsed";

type Preview = ApiResult<CheckpointPreview> | "pending" | null;

function Checkpoint({
  namespace,
  runId,
  hasCheckpoint,
}: {
  namespace: string;
  runId: string;
  hasCheckpoint: boolean;
}) {
  const [preview, setPreview] = useState<Preview>(null);
  const request = useRef<AbortController | null>(null);

  useEffect(() => () => request.current?.abort(), []);

  async function read() {
    if (request.current) return;
    const controller = new AbortController();
    request.current = controller;
    setPreview("pending");
    try {
      const result = await getCheckpointPreview({
        data: { namespace, runId },
        signal: controller.signal,
      });
      if (!controller.signal.aborted) setPreview(result);
    } catch {
      if (!controller.signal.aborted) setPreview({ ok: false, reason: "unavailable" });
    } finally {
      if (request.current === controller) request.current = null;
    }
  }

  function hide() {
    request.current?.abort();
    request.current = null;
    setPreview(null);
  }

  return (
    <section {...stylex.props(executionStyles.stack)} aria-labelledby="checkpoint-heading">
      <Heading level={3} id="checkpoint-heading">
        Checkpoint
      </Heading>
      {!hasCheckpoint ? (
        <Text as="p" type="supporting">
          No checkpoint recorded.
        </Text>
      ) : (
        <>
          <section {...stylex.props(executionStyles.row)} aria-label="Checkpoint preview controls">
            <Button
              label={preview === null ? "Preview checkpoint" : "Hide checkpoint preview"}
              onClick={preview === null ? read : hide}
            />
          </section>
          {preview === "pending" && <output>Loading checkpoint preview…</output>}
          {preview &&
            preview !== "pending" &&
            (preview.ok ? (
              preview.value.bytes ? (
                <section {...stylex.props(executionStyles.stack)} aria-label="Checkpoint preview">
                  <Text as="p" type="supporting" hasTabularNumbers>
                    {preview.value.truncated ? "Truncated: first " : ""}
                    {preview.value.bytes} bytes ({preview.value.encoding}).
                  </Text>
                  <pre {...stylex.props(executionStyles.code)}>{preview.value.text}</pre>
                </section>
              ) : (
                <Text as="p" type="supporting">
                  No checkpoint bytes were returned.
                </Text>
              )
            ) : (
              <Problem reason={preview.reason} retry={read} />
            ))}
        </>
      )}
    </section>
  );
}

const attemptReasons = {
  [AttemptReason.ATTEMPT_REASON_NONZERO_EXIT]: "Nonzero exit",
  [AttemptReason.ATTEMPT_REASON_RUNNER_ERROR]: "Runner error",
  [AttemptReason.ATTEMPT_REASON_INVALID_WAIT]: "Invalid wait request",
  [AttemptReason.ATTEMPT_REASON_LEASE_EXPIRED]: "Attempt lease expired",
  [AttemptReason.ATTEMPT_REASON_RUN_DEADLINE]: "Run deadline exceeded",
  [AttemptReason.ATTEMPT_REASON_CANCELED]: "Run canceled",
} as Partial<Record<AttemptReason, string>>;

function attemptReason(attempt: Attempt) {
  return (
    attemptReasons[attempt.reason] ??
    (["failed", "expired", "canceled"].includes(attempt.state) ? "Reason not recorded" : null)
  );
}

function Attempts({
  attempts,
  refresh,
  showEligibility,
}: {
  attempts: ApiResult<Attempt[]>;
  refresh: () => void;
  showEligibility: boolean;
}) {
  return (
    <section {...stylex.props(executionStyles.stack)} aria-labelledby="attempts-heading">
      <Heading level={3} id="attempts-heading">
        Attempts
      </Heading>
      <Text as="p" type="supporting">
        Attempt elapsed is the time between its recorded start and finish, not command runtime.
      </Text>
      {!attempts.ok ? (
        <Problem reason={attempts.reason} retry={refresh} />
      ) : attempts.value.length ? (
        <Table density="compact">
          <TableHeader>
            <TableRow>
              <TableHeaderCell>Attempt</TableHeaderCell>
              <TableHeaderCell>Outcome</TableHeaderCell>
              <TableHeaderCell>Started</TableHeaderCell>
              <TableHeaderCell>Finished</TableHeaderCell>
              <TableHeaderCell>Attempt elapsed</TableHeaderCell>
              <TableHeaderCell>Exit code</TableHeaderCell>
            </TableRow>
          </TableHeader>
          <TableBody>
            {attempts.value.map((attempt) => (
              <TableRow key={attempt.id}>
                <TableCell>
                  <Text weight="semibold">
                    {attempt.number ? `Attempt ${attempt.number}` : "Number not recorded"}
                  </Text>
                  <Text type="supporting" display="block">
                    {attempt.id}
                  </Text>
                </TableCell>
                <TableCell>
                  <Text weight="semibold">{runStateLabel(attempt.state)}</Text>
                  <Text type="supporting" display="block">
                    {attemptReason(attempt)}
                  </Text>
                  {attempt.retriedAsAttempt > 0 && (
                    <Text type="supporting" display="block">
                      Retried as Attempt {attempt.retriedAsAttempt}
                    </Text>
                  )}
                  {attempt.resumedAsAttempt > 0 && (
                    <Text type="supporting" display="block">
                      Resumed as Attempt {attempt.resumedAsAttempt}
                    </Text>
                  )}
                  {showEligibility && attempt.retryEligibleAt && (
                    <Text type="supporting" display="block">
                      Retry eligible from <Time value={attempt.retryEligibleAt} />
                    </Text>
                  )}
                </TableCell>
                <TableCell>
                  <Time value={attempt.startedAt} />
                </TableCell>
                <TableCell>
                  <Time value={attempt.finishedAt} />
                </TableCell>
                <TableCell>
                  {attempt.startedAt && !attempt.finishedAt && attempt.state === "running"
                    ? "Not finished"
                    : runElapsed(attempt.startedAt, attempt.finishedAt)}
                </TableCell>
                <TableCell>{attempt.exitCode ?? "Not recorded"}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      ) : (
        <Text as="p" type="supporting">
          No attempts recorded yet.
        </Text>
      )}
    </section>
  );
}

type RunAction = "cancel" | "retryStop";

export function RunDetail({
  run,
  attempts,
  taskName,
  namespace,
  search,
  refresh,
}: {
  run: RunSummary;
  attempts: ApiResult<Attempt[]>;
  taskName?: string;
  namespace: string;
  search: ExecutionSearch;
  refresh: () => void;
}) {
  const [receipt, setReceipt] = useState<{
    action: RunAction;
    prior: RunSummary;
    summary: RunSummary;
  } | null>(null);
  const [confirm, setConfirm] = useState(false);
  const [pending, setPending] = useState(false);
  const [actionProblem, setProblem] = useState<{ action: RunAction; reason: ApiFailure }>();
  const [checkpointView, setCheckpointView] = useState(0);
  const inFlight = useRef(false);
  const actions = useRef<HTMLElement>(null);
  const shown = receipt?.prior === run ? receipt.summary : run;
  const canCancel =
    shown.state === "queued" || shown.state === "running" || shown.state === "waiting";
  const canRetryStop =
    (shown.state === "canceled" || shown.state === "deadline_exceeded") &&
    shown.commandStop === "pending";
  const problem =
    actionProblem && (actionProblem.action === "retryStop" ? canRetryStop : canCancel)
      ? actionProblem
      : undefined;

  function refreshSnapshot() {
    setCheckpointView((revision) => revision + 1);
    refresh();
  }

  async function requestAction(action: RunAction, trigger?: HTMLButtonElement) {
    if (inFlight.current || !(action === "retryStop" ? canRetryStop : canCancel)) return;
    if (action === "cancel" && !confirm && problem?.reason !== "unavailable") {
      setConfirm(true);
      return;
    }
    inFlight.current = true;
    setPending(true);
    setProblem(undefined);
    try {
      const result = await requestRunCancel({ data: { namespace, runId: run.id } });
      if (result.ok) {
        if (
          action === "retryStop" &&
          result.value.commandStop !== "pending" &&
          document.activeElement === trigger
        ) {
          actions.current?.focus();
        }
        setReceipt({ action, prior: run, summary: result.value });
        refreshSnapshot();
      } else {
        setProblem({ action, reason: result.reason });
      }
    } catch {
      setProblem({ action, reason: "unavailable" });
    } finally {
      setConfirm(false);
      setPending(false);
      inFlight.current = false;
    }
  }

  return (
    <>
      <RunStatus state={runStateLabel(shown.state)} commandStop={shown.commandStop} />
      <dl {...stylex.props(executionStyles.facts)}>
        <Fact label="Run elapsed since creation">
          {runElapsed(run.createdAt, shown.finishedAt)}
        </Fact>
        <Fact label="Attempts recorded">
          {attempts.ok ? attempts.value.length : "Not available"}
        </Fact>
        <Fact label="Created">
          <Time value={run.createdAt} />
        </Fact>
      </dl>
      {shown.state === "canceled" && !shown.commandStop && (
        <Text as="p" type="supporting">
          No remote command-stop result recorded.
        </Text>
      )}
      <section
        ref={actions}
        tabIndex={-1}
        {...stylex.props(executionStyles.row)}
        aria-label="Run actions"
        aria-busy={pending}
      >
        <Button label="Refresh Run" onClick={refreshSnapshot} isDisabled={pending} />
        {canCancel && (
          <Button
            label={
              confirm
                ? "Confirm cancellation"
                : problem?.reason === "unavailable"
                  ? "Retry cancellation"
                  : "Cancel Run"
            }
            variant="destructive"
            onClick={() => requestAction("cancel")}
            isLoading={pending}
          />
        )}
        {canRetryStop && (
          <Button
            label="Retry remote stop"
            onClick={(event) => requestAction("retryStop", event.currentTarget)}
            isLoading={pending}
          />
        )}
        {confirm && !pending && (
          <Button label="Keep Run" variant="ghost" onClick={() => setConfirm(false)} />
        )}
      </section>
      {confirm && (
        <Text as="p" type="supporting">
          Cancel this Run? Cancellation does not confirm that its remote command stopped.
        </Text>
      )}
      {receipt && !pending && !problem && (
        <output>
          {receipt.action === "retryStop"
            ? "Stop retry request completed. See Remote command stop for the result."
            : `Cancel response: ${runStateLabel(receipt.summary.state)}.`}
        </output>
      )}
      {problem && (
        <p role="alert" {...stylex.props(executionStyles.error)}>
          {problem.reason === "unavailable"
            ? problem.action === "retryStop"
              ? "The stop retry response was unavailable. Refresh the Run or retry the remote stop."
              : "Cancellation could not be verified. Refresh the Run or retry cancellation for this same Run."
            : failureMessages[problem.reason]}
        </p>
      )}
      <dl {...stylex.props(executionStyles.facts)}>
        <Fact label="Run ID">{run.id}</Fact>
        <Fact label="Task">
          <ExecutionLink search={{ ...search, task: run.taskId, run: undefined }}>
            {taskName || run.taskId}
          </ExecutionLink>
        </Fact>
        <Fact label="Deadline">
          <Time value={run.deadline} />
        </Fact>
        <Fact label="Finished">
          <Time value={shown.finishedAt} />
        </Fact>
        <Fact label="Exit code">{shown.exitCode ?? "Not recorded"}</Fact>
        <Fact label="Current wait or latest wake">
          {shown.waitKeyOmitted
            ? "Wait key omitted because it exceeds the summary limit."
            : shown.waitKey || "No wait key recorded."}
        </Fact>
      </dl>
      <Attempts
        attempts={attempts}
        refresh={refreshSnapshot}
        showEligibility={shown.state === "queued"}
      />
      <Checkpoint
        key={checkpointView}
        namespace={namespace}
        runId={shown.id}
        hasCheckpoint={shown.hasCheckpoint}
      />
    </>
  );
}
