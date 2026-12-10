import type { Task } from "@agent-board/sdk";
import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { TextArea } from "@astryxdesign/core/TextArea";
import * as stylex from "@stylexjs/stylex";
import { useRouter } from "@tanstack/react-router";
import { useRef, useState, useSyncExternalStore } from "react";
import type { FormEvent } from "react";
import { InboxLink } from "../inbox/inbox-ui";
import { SandboxLink } from "../sandbox/sandbox-ui";
import { maxRunInputBytes } from "./execution.functions";
import type { ExecutionSearch } from "./execution-search";
import { ExecutionLink, Fact, Time, executionStyles, formatDuration } from "./execution-ui";
import { scheduleLabels } from "./task-spec";
import { operationFailure } from "./use-operation";

export function TaskDetail({
  task,
  subject,
  namespace,
  search,
  onStarted,
}: {
  task: Task;
  subject: string;
  namespace: string;
  search: ExecutionSearch;
  onStarted: (id: string) => void;
}) {
  const { id, spec, initialRunId } = task;
  const { schedule } = spec;
  const router = useRouter();
  const intents = router.startIntents;
  const scope = { subject, namespace, taskId: id };
  const start = useSyncExternalStore(
    intents.subscribe,
    () => intents.get(scope),
    () => undefined,
  );
  const section = useRef<HTMLElement>(null);
  const focusInput = useRef(false);
  const [draft, setDraft] = useState<string>();
  const [inputError, setInputError] = useState(false);
  const pending = start?.state === "pending";
  const retry = start?.state === "uncertain";
  const input =
    pending || retry
      ? start.intent.input
      : (draft ?? (start?.state === "rejected" ? start.input : ""));

  async function handleStart(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (pending || start?.state === "started") return;
    if (!retry && new TextEncoder().encode(input).length > maxRunInputBytes) {
      setInputError(true);
      return;
    }
    const origin = router.latestLocation.href;
    let left = false;
    const unsubscribe = router.subscribe("onBeforeNavigate", ({ toLocation }) => {
      if (toLocation.href !== origin) left = true;
    });
    try {
      const receipt = intents.start(scope, input);
      setDraft(undefined);
      const runId = await receipt;
      if (runId && section.current && !left && router.latestLocation.href === origin) {
        onStarted(runId);
      }
    } finally {
      unsubscribe();
    }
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
      <section
        ref={section}
        {...stylex.props(executionStyles.stack)}
        aria-labelledby="start-run-heading"
      >
        <Heading level={3} id="start-run-heading">
          Start a Run
        </Heading>
        {start?.state === "started" ? (
          <>
            <output>Run started.</output>
            <section {...stylex.props(executionStyles.row)} aria-label="Run actions">
              <ExecutionLink search={{ ...search, run: start.runId }}>Open Run</ExecutionLink>
              <Button
                label="Start another Run"
                onClick={() => {
                  focusInput.current = true;
                  setDraft("");
                  intents.clearReceipt(scope);
                }}
              />
            </section>
          </>
        ) : (
          <>
            {pending && <output>Starting Run…</output>}
            <form
              {...stylex.props(executionStyles.form)}
              onSubmit={handleStart}
              aria-busy={pending}
            >
              <TextArea
                ref={(element) => {
                  if (element && focusInput.current) {
                    focusInput.current = false;
                    element.focus();
                  }
                }}
                label="Run input"
                value={input}
                onChange={(next) => {
                  setDraft(next);
                  setInputError(false);
                }}
                isOptional
                description="Text sent as UTF-8. Up to 64 KiB."
                htmlMaxLength={maxRunInputBytes}
                isReadOnly={pending || retry}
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
              {(start?.state === "rejected" || retry) && (
                <p role="alert" {...stylex.props(executionStyles.error)}>
                  {operationFailure(start.reason, retry)}
                </p>
              )}
              <section {...stylex.props(executionStyles.row)} aria-label="Run actions">
                <Button
                  type="submit"
                  label={retry ? "Retry Start Run" : "Start Run"}
                  variant="primary"
                  isLoading={pending}
                  isDisabled={pending}
                />
              </section>
            </form>
          </>
        )}
      </section>
    </>
  );
}
