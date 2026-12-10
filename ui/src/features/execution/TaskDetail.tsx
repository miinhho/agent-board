import type { Task } from "@agent-board/sdk";
import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { TextArea } from "@astryxdesign/core/TextArea";
import * as stylex from "@stylexjs/stylex";
import { useState } from "react";
import type { FormEvent } from "react";
import { InboxLink } from "../inbox/inbox-ui";
import { SandboxLink } from "../sandbox/sandbox-ui";
import { maxRunInputBytes, submitRun } from "./execution.functions";
import type { ExecutionSearch } from "./execution-search";
import { ExecutionLink, Fact, Time, executionStyles, formatDuration } from "./execution-ui";
import { scheduleLabels } from "./task-spec";
import { operationFailure, useOperation } from "./use-operation";

export function TaskDetail({
  task,
  namespace,
  search,
  onStarted,
}: {
  task: Task;
  namespace: string;
  search: ExecutionSearch;
  onStarted: (id: string) => void;
}) {
  const { id, spec, initialRunId } = task;
  const { schedule } = spec;
  const [input, setInput] = useState("");
  const [inputError, setInputError] = useState(false);
  const operation = useOperation((operationId, payload: string) =>
    submitRun({ data: { namespace, taskId: id, operationId, input: payload } }),
  );
  const locked = operation.pending || operation.retry || operation.completed;

  async function handleStart(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (locked) return;
    if (new TextEncoder().encode(input).length > maxRunInputBytes) {
      setInputError(true);
      return;
    }
    const result = await operation.send(input);
    if (result?.ok) onStarted(result.value.id);
  }

  return (
    <>
      <section {...stylex.props(executionStyles.row)} aria-label="Related Runs">
        <ExecutionLink search={{ ...search, task: undefined, runTask: id, runPage: undefined }}>
          Runs for this Task
        </ExecutionLink>
        {initialRunId && (
          <ExecutionLink search={{ ...search, run: initialRunId }}>Initial Run</ExecutionLink>
        )}
      </section>
      <dl {...stylex.props(executionStyles.facts)}>
        <Fact label="Task ID">{id}</Fact>
        {spec.workspaceId && (
          <Fact label="Configured Workspace">
            <SandboxLink search={{ namespace, workspace: spec.workspaceId }}>
              {spec.workspaceId}
            </SandboxLink>
          </Fact>
        )}
        <Fact label="Schedule">{scheduleLabels[schedule?.kind ?? "manual"]}</Fact>
        {schedule?.at && (
          <Fact label="Start time">
            <Time value={schedule.at} />
          </Fact>
        )}
        {schedule?.every && (schedule.every.seconds !== 0n || schedule.every.nanos !== 0) && (
          <Fact label="Repeat every">{formatDuration(schedule.every)}</Fact>
        )}
        {schedule?.cron && <Fact label="Cron expression (UTC)">{schedule.cron}</Fact>}
        <Fact label="Run timeout">{formatDuration(spec.runTimeout)}</Fact>
        <Fact label="Attempt timeout">{formatDuration(spec.attemptTimeout)}</Fact>
        <Fact label="Retry delay">{formatDuration(spec.retryDelay)}</Fact>
        <Fact label="Maximum failures">{spec.maxFailures ?? "Not recorded"}</Fact>
        {spec.signalSubscriptionId && (
          <Fact label="Configured subscription">
            <InboxLink search={{ namespace, subscriptionId: spec.signalSubscriptionId }}>
              {spec.signalSubscriptionId}
            </InboxLink>
          </Fact>
        )}
        {spec.signalPublisher && (
          <Fact label="Expected publisher">
            {spec.signalPublisher.subjectId} ({spec.signalPublisher.kind})
          </Fact>
        )}
      </dl>
      <details {...stylex.props(executionStyles.stack)}>
        <summary>Command arguments</summary>
        <pre {...stylex.props(executionStyles.code)}>{JSON.stringify(spec.argv, null, 2)}</pre>
      </details>
      <section {...stylex.props(executionStyles.stack)} aria-labelledby="start-run-heading">
        <Heading level={3} id="start-run-heading">
          Start a Run
        </Heading>
        <form
          {...stylex.props(executionStyles.form)}
          onSubmit={handleStart}
          aria-busy={operation.pending}
        >
          <TextArea
            label="Run input"
            value={input}
            onChange={(next) => {
              setInput(next);
              setInputError(false);
            }}
            isOptional
            description="Text sent as UTF-8. Up to 64 KiB."
            htmlMaxLength={maxRunInputBytes}
            isReadOnly={locked}
            hasSpellCheck={false}
            status={
              inputError
                ? { type: "error", message: "Run input exceeds 64 KiB in UTF-8." }
                : undefined
            }
          />
          {inputError && (
            <p role="alert" {...stylex.props(executionStyles.error)}>
              Shorten the Run input to 64 KiB or less.
            </p>
          )}
          {operation.problem && (
            <p role="alert" {...stylex.props(executionStyles.error)}>
              {operationFailure(operation.problem, operation.retry)}
            </p>
          )}
          <section {...stylex.props(executionStyles.row)} aria-label="Run actions">
            {operation.retry ? (
              <Button
                label="Retry Start Run"
                variant="primary"
                isLoading={operation.pending}
                onClick={async () => {
                  const result = await operation.retryLast();
                  if (result?.ok) onStarted(result.value.id);
                }}
              />
            ) : (
              <Button
                type="submit"
                label="Start Run"
                variant="primary"
                isLoading={operation.pending}
                isDisabled={operation.completed}
              />
            )}
          </section>
        </form>
      </section>
    </>
  );
}
