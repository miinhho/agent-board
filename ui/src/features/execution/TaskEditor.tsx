import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { Selector } from "@astryxdesign/core/Selector";
import { TextArea } from "@astryxdesign/core/TextArea";
import { TextInput } from "@astryxdesign/core/TextInput";
import * as stylex from "@stylexjs/stylex";
import { useState } from "react";
import type { FormEvent } from "react";
import { submitTask } from "./execution.functions";
import { executionStyles } from "./execution-ui";
import { scheduleLabels, taskDefinition } from "./task-spec";
import type { TaskDefinition } from "./task-spec";
import { operationFailure, useOperation } from "./use-operation";

const scheduleOptions = Object.entries(scheduleLabels).map(([value, label]) => ({ value, label }));
const recurrenceOptions = [
  { value: "interval", label: "Fixed interval" },
  { value: "cron", label: "UTC cron" },
];
const publisherOptions = [
  { value: "user", label: "User" },
  { value: "workload", label: "Workload" },
];

function Field({
  name,
  label,
  required,
  description,
}: {
  name: string;
  label: string;
  required?: boolean;
  description?: string;
}) {
  const [value, setValue] = useState("");
  return (
    <TextInput
      label={label}
      htmlName={name}
      value={value}
      onChange={setValue}
      autoComplete="off"
      hasSpellCheck={false}
      isRequired={required}
      description={description}
    />
  );
}

export function TaskEditor({
  namespace,
  onCreated,
}: {
  namespace: string;
  onCreated: (id: string) => void;
}) {
  const [kind, setKind] = useState("manual");
  const [recurrenceKind, setRecurrenceKind] = useState("interval");
  const [publisherKind, setPublisherKind] = useState("user");
  const [signals, setSignals] = useState(false);
  const [command, setCommand] = useState("");
  const [error, setError] = useState("");
  const operation = useOperation((operationId, definition: TaskDefinition) =>
    submitTask({ data: { namespace, operationId, definition } }),
  );
  const locked = operation.pending || operation.retry || operation.completed;
  const usesSignals = signals || kind === "event";
  const needsStart = kind === "once" || (kind === "recurring" && recurrenceKind === "interval");

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (locked) return;
    const form = new FormData(event.currentTarget);
    const field = (name: string) => String(form.get(name) ?? "");
    const optional = (name: string) => field(name).trim() || undefined;
    let argv: unknown;
    try {
      argv = JSON.parse(command);
    } catch {
      setError("Command arguments: enter a JSON array of strings, with the executable first.");
      return;
    }
    const definition = taskDefinition.safeParse({
      workspaceId: field("workspaceId").trim(),
      argv,
      schedule: {
        kind,
        at: field("at").trim(),
        recurrence:
          recurrenceKind === "cron"
            ? { cron: field("cron") }
            : { at: field("at").trim(), every: field("every").trim() },
      },
      signal: usesSignals
        ? {
            subscriptionId: field("subscriptionId").trim(),
            subjectId: field("publisherSubject").trim(),
            kind: publisherKind,
          }
        : undefined,
      runTimeout: optional("runTimeout"),
      attemptTimeout: optional("attemptTimeout"),
      retryDelay: optional("retryDelay"),
      maxFailures: optional("maxFailures") === undefined ? undefined : Number(field("maxFailures")),
    });
    if (!definition.success) {
      const issue = definition.error.issues[0];
      const labels: Record<string, string> = {
        workspaceId: "Workspace ID",
        argv: "Command arguments",
        schedule: "Schedule",
        signal: "Signal subscription and publisher",
        runTimeout: "Run timeout",
        attemptTimeout: "Attempt timeout",
        retryDelay: "Retry delay",
        maxFailures: "Maximum failures",
      };
      setError(`${labels[String(issue.path[0])]}: ${issue.message}`);
      return;
    }
    setError("");
    const result = await operation.send(definition.data);
    if (result?.ok) onCreated(result.value.id);
  }

  return (
    <form
      {...stylex.props(executionStyles.form)}
      onSubmit={handleSubmit}
      aria-label="Create Task"
      aria-busy={operation.pending}
    >
      <fieldset
        {...stylex.props(executionStyles.fields)}
        disabled={locked}
        aria-label="Task definition"
      >
        <Field name="workspaceId" label="Workspace ID" required />
        <TextArea
          label="Command arguments"
          description={
            'JSON array with the executable first, for example ["python", "job.py"]. Arguments are passed as entered, not joined into a shell command.'
          }
          value={command}
          onChange={setCommand}
          hasSpellCheck={false}
          isRequired
        />
        <Selector label="Schedule" options={scheduleOptions} value={kind} onChange={setKind} />
        {kind === "recurring" && (
          <Selector
            label="Repeat by"
            options={recurrenceOptions}
            value={recurrenceKind}
            onChange={setRecurrenceKind}
          />
        )}
        {needsStart && (
          <Field
            name="at"
            label="Start time (UTC)"
            required
            description="Use an ISO timestamp, for example 2027-01-15T09:00:00Z."
          />
        )}
        {kind === "recurring" &&
          (recurrenceKind === "interval" ? (
            <Field name="every" label="Repeat every (seconds)" required />
          ) : (
            <Field
              name="cron"
              label="Cron expression (UTC)"
              required
              description="Five fields: minute, hour, day of month, month, day of week."
            />
          ))}
        {kind !== "event" && (
          <label>
            <input
              type="checkbox"
              checked={signals}
              onChange={(event) => setSignals(event.currentTarget.checked)}
            />{" "}
            Configure an Inbox signal
          </label>
        )}
        {usesSignals && (
          <fieldset {...stylex.props(executionStyles.fields)}>
            <legend>Inbox signal</legend>
            <Field name="subscriptionId" label="Subscription ID" required />
            <section {...stylex.props(executionStyles.pair)} aria-label="Expected publisher">
              <Field name="publisherSubject" label="Publisher subject ID" required />
              <Selector
                label="Publisher kind"
                options={publisherOptions}
                value={publisherKind}
                onChange={setPublisherKind}
              />
            </section>
          </fieldset>
        )}
        <Heading level={3}>Timeouts and retries</Heading>
        <section {...stylex.props(executionStyles.pair)} aria-label="Timeouts and retries">
          <Field name="runTimeout" label="Run timeout (seconds)" description="Default: one hour." />
          <Field
            name="attemptTimeout"
            label="Attempt timeout (seconds)"
            description="Default: up to five minutes, bounded by the Run timeout."
          />
          <Field name="retryDelay" label="Retry delay (seconds)" description="Default: no delay." />
          <Field
            name="maxFailures"
            label="Maximum failures"
            description="Default: three failures."
          />
        </section>
      </fieldset>
      {(error || operation.problem) && (
        <p role="alert" {...stylex.props(executionStyles.error)}>
          {error || (operation.problem && operationFailure(operation.problem, operation.retry))}
        </p>
      )}
      <section {...stylex.props(executionStyles.row)} aria-label="Task actions">
        {operation.retry ? (
          <Button
            label="Retry Task creation"
            variant="primary"
            isLoading={operation.pending}
            onClick={async () => {
              const result = await operation.retryLast();
              if (result?.ok) onCreated(result.value.id);
            }}
          />
        ) : (
          <Button
            type="submit"
            label="Create Task"
            variant="primary"
            isLoading={operation.pending}
            isDisabled={operation.completed}
          />
        )}
      </section>
    </form>
  );
}
