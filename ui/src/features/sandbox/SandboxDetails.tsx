import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import * as stylex from "@stylexjs/stylex";
import { Link } from "@tanstack/react-router";
import { useRef, useState } from "react";
import { Fact, Time, executionStyles } from "../execution/execution-ui";
import { removeSandbox } from "./sandbox.functions";
import type { ReferenceScan, SandboxDetail } from "./sandbox-types";
import { sandboxFailures, sandboxStyles as styles } from "./sandbox-ui";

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
  refresh: () => void;
}) {
  const { binding, observation } = detail;
  const [recheck, setRecheck] = useState<{ previous: ReferenceScan; current: ReferenceScan }>();
  const references = recheck?.previous === detail.references ? recheck.current : detail.references;
  const [reviewed, setReviewed] = useState<string>();
  const [pending, setPending] = useState(false);
  const [uncertain, setUncertain] = useState(false);
  const [deleted, setDeleted] = useState(false);
  const [message, setMessage] = useState("");
  const busy = useRef(false);
  const known = (binding.ok && binding.value !== null) || observation.ok;
  const canReview = references.complete && (known || uncertain) && !deleted;
  const reviewConfirmed = canReview && reviewed === references.review;

  async function remove() {
    if (busy.current || !reviewConfirmed || !references.complete) return;
    busy.current = true;
    setPending(true);
    setMessage("");
    try {
      const result = await removeSandbox({
        data: { namespace, subject, workspace, review: references.review },
      });
      if (result.state === "deleted") {
        setDeleted(true);
        setUncertain(false);
        refresh();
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
        setUncertain(true);
      } else {
        setMessage(sandboxFailures[result.reason]);
      }
    } catch {
      setUncertain(true);
    } finally {
      busy.current = false;
      setPending(false);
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
          isDisabled={pending}
          onClick={() => {
            setReviewed(undefined);
            refresh();
          }}
        />
      </header>
      <section aria-labelledby="sandbox-record" {...stylex.props(styles.group)}>
        <Heading level={3} id="sandbox-record">
          Recorded binding
        </Heading>
        {binding.ok ? (
          binding.value ? (
            <dl {...stylex.props(executionStyles.facts)}>
              <Fact label="Image">{binding.value.image || "Not recorded"}</Fact>
              <Fact label="Recorded expiry">
                <Time value={binding.value.recordedExpiresAt} />
              </Fact>
            </dl>
          ) : (
            <p {...stylex.props(styles.marginless)}>
              No binding is recorded for this Workspace ID.
            </p>
          )
        ) : (
          <p role="alert" {...stylex.props(styles.marginless)}>
            Recorded binding could not be read. {sandboxFailures[binding.reason]}
          </p>
        )}
      </section>
      <section aria-labelledby="sandbox-observation" {...stylex.props(styles.group)}>
        <Heading level={3} id="sandbox-observation">
          Live provider observation
        </Heading>
        {observation.ok ? (
          <>
            <dl {...stylex.props(executionStyles.facts)}>
              <Fact label="Provider state">{observation.value.state || "Not reported"}</Fact>
              {observation.value.expiresAt && (
                <Fact label="Effective expiry">
                  <Time value={observation.value.expiresAt} />
                </Fact>
              )}
            </dl>
            <p {...stylex.props(styles.note)}>
              Observed when these details were loaded. Effective expiry is the earlier of the
              recorded and provider expiry.
            </p>
          </>
        ) : (
          <p {...stylex.props(styles.note)}>
            {observation.reason === "not-found"
              ? "No live observation was returned. This does not confirm that the sandbox stopped."
              : `Provider state could not be observed. ${sandboxFailures[observation.reason]}`}
          </p>
        )}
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
      <section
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
        {!deleted &&
          (!references.complete ? (
            <p {...stylex.props(styles.marginless)}>
              Delete is blocked until the Task reference scan completes. Refresh details to try
              again.
            </p>
          ) : !known && !uncertain ? (
            <p {...stylex.props(styles.marginless)}>
              Delete is unavailable without a recorded binding or provider observation for this ID.
            </p>
          ) : null)}
        <label {...stylex.props(styles.check)}>
          <input
            type="checkbox"
            checked={reviewConfirmed}
            disabled={!canReview || pending}
            onChange={(event) =>
              setReviewed(
                event.currentTarget.checked && references.complete ? references.review : undefined,
              )
            }
          />
          I reviewed the Task references above.
        </label>
        <p {...stylex.props(styles.marginless)}>
          <Button
            label={uncertain ? "Retry delete" : "Delete sandbox"}
            variant="destructive"
            isDisabled={!reviewConfirmed}
            isLoading={pending}
            onClick={remove}
          />
        </p>
        <p role="alert" {...stylex.props(styles.marginless)}>
          {uncertain && "Delete outcome is unknown. Retry delete for this same Workspace ID. "}
          {message}
        </p>
        <output>
          {deleted &&
            `Delete acknowledged for ${workspace}. This does not confirm provider termination or cleanup.`}
        </output>
      </section>
    </section>
  );
}
