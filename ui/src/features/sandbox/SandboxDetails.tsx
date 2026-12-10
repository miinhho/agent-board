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
    <section aria-labelledby="sandbox-detail" {...stylex.props(styles.stack)}>
      <header {...stylex.props(styles.row, styles.toolbar)}>
        <Heading level={2} id="sandbox-detail">
          Sandbox details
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
      <dl {...stylex.props(executionStyles.facts)}>
        <Fact label="Workspace ID">
          <code>{workspace}</code>
        </Fact>
        <Fact label="Image">
          {(binding.ok && binding.value?.image) ||
            (observation.ok && observation.value.image) ||
            "Not observed"}
        </Fact>
        <Fact label="Recorded expiry">
          {binding.ok ? <Time value={binding.value?.recordedExpiresAt} /> : "Unavailable"}
        </Fact>
        <Fact label="Provider state">
          {observation.ok ? observation.value.state || "Not reported" : "Not observed"}
        </Fact>
        {observation.ok && observation.value.expiresAt && (
          <Fact label="Expiry at provider observation">
            <Time value={observation.value.expiresAt} />
          </Fact>
        )}
      </dl>
      {!binding.ok && (
        <p role="alert">Recorded binding could not be read. {sandboxFailures[binding.reason]}</p>
      )}
      {!observation.ok && (
        <p {...stylex.props(styles.note)}>
          {observation.reason === "not-found"
            ? "The service did not find an observable sandbox. This does not confirm that it stopped."
            : `Provider state could not be observed. ${sandboxFailures[observation.reason]}`}
        </p>
      )}
      <section aria-labelledby="sandbox-task-references" {...stylex.props(styles.group)}>
        <Heading level={3} id="sandbox-task-references">
          Configured Task references
        </Heading>
        <p {...stylex.props(styles.note)}>
          Tasks visible to this account that specify this Workspace ID. These references do not show
          whether a Run is active.
        </p>
        {!references.complete && (
          <p role="alert">
            Task reference scan incomplete. Delete is blocked. {sandboxFailures[references.reason]}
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
          <p>No configured Task references found for this sandbox.</p>
        ) : null}
      </section>
      <section aria-labelledby="sandbox-delete" {...stylex.props(styles.group)}>
        <Heading level={3} id="sandbox-delete">
          Delete sandbox
        </Heading>
        <p {...stylex.props(styles.note)}>
          Delete does not update Task configuration. References are checked again before delete, but
          can change afterward.
        </p>
        {!known && !uncertain && references.complete && !deleted && (
          <p>
            Delete is unavailable without a recorded binding or provider observation for this ID.
          </p>
        )}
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
          {deleted && "Delete acknowledged. This does not confirm process exit or cleanup."}
        </output>
      </section>
    </section>
  );
}
