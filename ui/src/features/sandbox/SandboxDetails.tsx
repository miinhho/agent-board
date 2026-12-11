import type { WorkspaceInspection } from "@agent-board/sdk";
import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import * as stylex from "@stylexjs/stylex";
import { Link } from "@tanstack/react-router";
import { useRef, useState } from "react";
import { useRevealFocusOnResize } from "../../components/use-reveal-focus-on-resize";
import type { ApiFailure } from "../../server/session.server";
import { Fact, Time, executionStyles } from "../execution/execution-ui";
import { checkSandboxProvider, removeSandbox } from "./sandbox.functions";
import type { ReferenceScan, SandboxDetail } from "./sandbox-types";
import { sandboxFailures, sandboxStyles as styles } from "./sandbox-ui";

type ProviderCheck = {
  read: SandboxDetail;
  binding?: WorkspaceInspection;
  checking?: boolean;
  result?: SandboxDetail["inspection"];
};

const observationLabels = {
  not_queried: "Not checked",
  present: "Present",
  absent: "Absent",
  unavailable: "Unavailable",
  unknown: "Unknown",
} satisfies Record<WorkspaceInspection["providerObservation"]["status"], string>;

function bindingStatus(inspection: WorkspaceInspection) {
  const { workspace, bindingReadAt } = inspection;
  if (workspace.deletionRecorded) return "Deletion recorded";
  const expiry = workspace.recordedExpiresAt;
  if (!expiry) return "No recorded expiry";
  if (!bindingReadAt) return "Expiry not evaluated";
  const expired =
    expiry.seconds < bindingReadAt.seconds ||
    (expiry.seconds === bindingReadAt.seconds && expiry.nanos <= bindingReadAt.nanos);
  return expired ? "Expired" : "Not expired at read";
}

function RecordedBinding({
  binding,
  failure,
  receipt,
}: {
  binding: WorkspaceInspection | null;
  failure?: ApiFailure;
  receipt?: string;
}) {
  return (
    <section aria-labelledby="sandbox-record" {...stylex.props(styles.group)}>
      <Heading level={3} id="sandbox-record">
        Recorded binding
      </Heading>
      {binding ? (
        <dl {...stylex.props(executionStyles.facts, styles.facts)}>
          <Fact label="Binding status">{bindingStatus(binding)}</Fact>
          <Fact label="Image">{binding.workspace.image || "Not recorded"}</Fact>
          <Fact label="Recorded expiry">
            <Time value={binding.workspace.recordedExpiresAt} />
          </Fact>
          <Fact label="Binding read at">
            <Time value={binding.bindingReadAt} />
          </Fact>
        </dl>
      ) : failure && failure !== "not-found" ? (
        <p role="alert" {...stylex.props(styles.marginless)}>
          Recorded binding could not be read. {sandboxFailures[failure]}
        </p>
      ) : (
        <p {...stylex.props(styles.marginless)}>No binding is recorded for this Workspace ID.</p>
      )}
      {receipt && <output {...stylex.props(styles.wrap)}>{receipt}</output>}
    </section>
  );
}

export function SandboxDetails({
  detail,
  namespace,
  subject,
  workspace,
  refresh,
}: {
  detail: SandboxDetail;
  namespace: string;
  subject: string;
  workspace: string;
  refresh: () => Promise<boolean>;
}) {
  const [check, setCheck] = useState<ProviderCheck>();
  const currentCheck = check?.read === detail ? check : undefined;
  const checking = currentCheck?.checking ?? false;
  const checked = currentCheck?.result;
  const binding = currentCheck?.binding ?? (detail.inspection.ok ? detail.inspection.value : null);
  const observation = checked?.ok ? checked.value.providerObservation : undefined;
  const [recheck, setRecheck] = useState<{ previous: ReferenceScan; current: ReferenceScan }>();
  const references = recheck?.previous === detail.references ? recheck.current : detail.references;
  const [reviewed, setReviewed] = useState<string>();
  const [action, setAction] = useState<"delete" | "refresh">();
  const [recoveryRead, setRecoveryRead] = useState<"required" | SandboxDetail>();
  const [deleted, setDeleted] = useState(false);
  const [message, setMessage] = useState("");
  const busy = useRef(false);
  const deletionReview = useRef<HTMLElement>(null);
  useRevealFocusOnResize(deletionReview, 'input[type="checkbox"]');
  const recordedDeletion = binding?.workspace.deletionRecorded ?? false;
  const known = binding !== null;
  const pending = action === "delete";
  const refreshing = action === "refresh";
  const needsRead = recoveryRead === "required" || recoveryRead === detail;
  const canReview =
    references.complete && known && !recordedDeletion && !deleted && !needsRead && !refreshing;
  const reviewConfirmed = canReview && reviewed === references.review;

  async function checkProvider() {
    if (!known || checking || busy.current) return;
    const request = { read: detail, binding: currentCheck?.binding, checking: true };
    setCheck(request);
    let result: SandboxDetail["inspection"];
    try {
      result = await checkSandboxProvider({ data: { namespace, subject, workspace } });
    } catch {
      result = { ok: false, reason: "unavailable" };
    }
    setCheck((current) =>
      current === request
        ? { read: detail, binding: result.ok ? result.value : request.binding, result }
        : current,
    );
  }

  async function refreshDetails() {
    if (busy.current) return;
    busy.current = true;
    setAction("refresh");
    setReviewed(undefined);
    setCheck(currentCheck?.binding ? { read: detail, binding: currentCheck.binding } : undefined);
    try {
      if ((await refresh()) && needsRead) setRecoveryRead(detail);
    } finally {
      busy.current = false;
      setAction(undefined);
    }
  }

  async function remove() {
    if (busy.current || checking || !reviewConfirmed || !references.complete) return;
    busy.current = true;
    setAction("delete");
    setCheck(undefined);
    setMessage("");
    try {
      const result = await removeSandbox({
        data: { namespace, subject, workspace, review: references.review },
      });
      if (result.state === "deleted") {
        setDeleted(true);
        setRecoveryRead(undefined);
        void refresh();
      } else if (result.state === "blocked") {
        setRecheck({ previous: detail.references, current: result.references });
        setReviewed(undefined);
        setMessage(
          result.references.complete
            ? "Task references changed. Review the updated list before deleting."
            : "Delete was not sent because the Task reference scan did not finish.",
        );
      } else if (
        result.dispatched &&
        (result.reason === "unavailable" || result.reason === "conflict")
      ) {
        setReviewed(undefined);
        setRecoveryRead("required");
      } else {
        setMessage(sandboxFailures[result.reason]);
      }
    } catch {
      setReviewed(undefined);
      setRecoveryRead("required");
    } finally {
      busy.current = false;
      setAction(undefined);
    }
  }

  return (
    <section aria-label="Sandbox details" {...stylex.props(styles.stack)}>
      <header {...stylex.props(styles.row, styles.toolbar, styles.wrap)}>
        <Heading level={2} id="sandbox-detail">
          {workspace}
        </Heading>
        <Button
          label="Refresh details"
          size="sm"
          isDisabled={pending || refreshing}
          isLoading={refreshing}
          onClick={refreshDetails}
        />
      </header>
      <section {...stylex.props(styles.evidence)}>
        <RecordedBinding
          binding={binding}
          failure={detail.inspection.ok ? undefined : detail.inspection.reason}
          receipt={
            recordedDeletion
              ? "Agent Board recorded this deletion. It does not confirm provider termination or cleanup."
              : deleted
                ? `Delete acknowledged for ${workspace}. This does not confirm provider termination or cleanup.`
                : undefined
          }
        />
        <section aria-labelledby="sandbox-observation" {...stylex.props(styles.group)}>
          <header {...stylex.props(styles.row, styles.toolbar)}>
            <Heading level={3} id="sandbox-observation">
              Provider observation
            </Heading>
            {known && (
              <Button
                label="Check provider"
                size="sm"
                isDisabled={pending || refreshing || checking}
                isLoading={checking}
                onClick={checkProvider}
              />
            )}
          </header>
          <section aria-live="polite" {...stylex.props(styles.group)}>
            {checking ? (
              <p {...stylex.props(styles.note)}>Checking provider…</p>
            ) : checked && !checked.ok ? (
              <p {...stylex.props(styles.note)}>
                Provider check did not return an observation. {sandboxFailures[checked.reason]}
              </p>
            ) : (
              <dl {...stylex.props(executionStyles.facts, styles.facts)}>
                <Fact label="Observation status">
                  {observationLabels[observation?.status ?? "not_queried"]}
                </Fact>
                {observation?.checkedAt && (
                  <Fact label="Provider checked at">
                    <Time value={observation.checkedAt} />
                  </Fact>
                )}
                {observation?.status === "present" && (
                  <>
                    <Fact label="Provider state">
                      {observation.providerState || "Not reported"}
                    </Fact>
                    {observation.providerExpiresAt && (
                      <Fact label="Provider expiry">
                        <Time value={observation.providerExpiresAt} />
                      </Fact>
                    )}
                  </>
                )}
              </dl>
            )}
          </section>
          <p {...stylex.props(styles.note)}>
            A provider check does not confirm process exit or cleanup.
          </p>
        </section>
      </section>
      <section aria-labelledby="sandbox-task-references" {...stylex.props(styles.group)}>
        <Heading level={3} id="sandbox-task-references">
          Task reference scan
        </Heading>
        <p {...stylex.props(styles.note)}>
          Tasks visible to this account that specify this Workspace ID. A reference does not show
          whether a Run is active.
        </p>
        {!references.complete && (
          <p role="alert" {...stylex.props(styles.marginless)}>
            Task reference scan incomplete. Results may be partial.{" "}
            {sandboxFailures[references.reason]}
          </p>
        )}
        {references.tasks.length > 0 ? (
          <ul {...stylex.props(styles.references, styles.wrap)}>
            {references.tasks.map(({ id, executable }) => (
              <li key={id}>
                <Link
                  to="/"
                  search={{ namespace, task: id }}
                  preload={false}
                  {...stylex.props(styles.link)}
                >
                  {id}
                </Link>
                {executable && (
                  <>
                    {" "}
                    — <code>{executable}</code>
                  </>
                )}
              </li>
            ))}
          </ul>
        ) : references.complete ? (
          <p {...stylex.props(styles.marginless)}>
            No configured Task references found for this sandbox.
          </p>
        ) : null}
      </section>
      {!deleted && !recordedDeletion && (
        <section
          ref={deletionReview}
          aria-labelledby="sandbox-delete"
          aria-describedby="sandbox-detail"
          {...stylex.props(styles.group, styles.review, styles.wrap)}
        >
          <Heading level={3} id="sandbox-delete">
            Delete sandbox
          </Heading>
          <p {...stylex.props(styles.note)}>
            Deleting {workspace} does not update Task configuration or send a Run cancellation.
            References are checked again before the request is sent, but can change afterward.
          </p>
          {!references.complete ? (
            <p {...stylex.props(styles.marginless)}>
              Delete is blocked until the Task reference scan completes. Refresh details to try
              again.
            </p>
          ) : !known ? (
            <p {...stylex.props(styles.marginless)}>
              Delete is unavailable without a recorded binding for this ID.
            </p>
          ) : null}
          <label {...stylex.props(styles.check)}>
            <input
              type="checkbox"
              {...stylex.props(styles.reviewCheckbox)}
              checked={reviewConfirmed}
              disabled={!canReview || pending}
              onChange={(event) =>
                setReviewed(
                  event.currentTarget.checked && references.complete
                    ? references.review
                    : undefined,
                )
              }
            />
            I reviewed the Task references above.
          </label>
          <p {...stylex.props(styles.marginless)}>
            <Button
              label={recoveryRead && !needsRead ? "Retry delete" : "Delete sandbox"}
              variant="destructive"
              isDisabled={!reviewConfirmed || checking}
              isLoading={pending}
              onClick={remove}
            />
          </p>
          <p role="alert" {...stylex.props(styles.marginless)}>
            {recoveryRead &&
              (needsRead
                ? "Delete outcome is unknown. Refresh details before retrying."
                : "Delete outcome is unknown. Review the Task references before retrying.")}
            {message}
          </p>
        </section>
      )}
    </section>
  );
}
