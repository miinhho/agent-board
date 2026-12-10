import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { TextArea } from "@astryxdesign/core/TextArea";
import { TextInput } from "@astryxdesign/core/TextInput";
import * as stylex from "@stylexjs/stylex";
import { useEffect, useRef, useState } from "react";
import type { FormEvent } from "react";
import type { ApiFailure, ApiResult } from "../../server/session.server";
import { inboxChange, maxPublishTextLength } from "./inbox-input";
import type { InboxChange, InboxLocation } from "./inbox-input";
import type { InboxWriteReceipt } from "./inbox-receipt";
import { InboxLink, InboxProblem, inboxStyles as styles } from "./inbox-ui";

type ActionProps = {
  namespace: string;
  commit: (change: InboxChange) => Promise<ApiResult<InboxWriteReceipt> | undefined>;
};

type Registration = { openSubscription: (id: string) => InboxLocation; inspectionDenied?: never };
type Publishing = {
  subject: string;
  inspectionDenied: boolean;
  verify: (id: string) => Promise<ApiResult<InboxLocation | null> | undefined>;
};

type Verification =
  | { state: "checking" }
  | { state: "completed"; result: ApiResult<InboxLocation | null> };

type PublishReceipt = Extract<InboxWriteReceipt, { action: "publish" }>;

type Submission =
  | { state: "ready" | "sending" | "invalid" }
  | { state: "uncertain"; change: InboxChange }
  | { state: "rejected"; reason: ApiFailure }
  | { state: "registered"; subscriptionId: string; destination: InboxLocation }
  | { state: "published"; receipt: PublishReceipt; verification: Verification };

export function RegisterSubscription(props: ActionProps & Registration) {
  return <InboxAction {...props} action="register" />;
}

export function PublishMessage(props: ActionProps & Publishing) {
  return (
    <section aria-labelledby="inbox-publishing" {...stylex.props(styles.group, styles.separated)}>
      <Heading level={2} id="inbox-publishing" tabIndex={-1}>
        Publishing
      </Heading>
      <InboxAction {...props} action="publish" />
    </section>
  );
}

function InboxAction({
  namespace,
  commit,
  ...props
}: ActionProps & (({ action: "register" } & Registration) | ({ action: "publish" } & Publishing))) {
  const publish = props.action === "publish";
  const [topic, setTopic] = useState("");
  const [id, setId] = useState("");
  const [workloadId, setWorkloadId] = useState("");
  const [payload, setPayload] = useState("");
  const [submission, setSubmission] = useState<Submission>({ state: "ready" });
  const pending = submission.state === "sending";
  const uncertain = submission.state === "uncertain";
  const busy = useRef(false);

  async function verifyReceipt(receipt: PublishReceipt) {
    if (props.action !== "publish") return;
    setSubmission({ state: "published", receipt, verification: { state: "checking" } });
    const result = await props.verify(receipt.messageId);
    setSubmission((current) =>
      current.state === "published" && current.receipt === receipt
        ? {
            ...current,
            verification: {
              state: "completed",
              result: result ?? { ok: false, reason: "unavailable" },
            },
          }
        : current,
    );
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (busy.current) return;
    const next = uncertain
      ? { success: true as const, data: submission.change }
      : inboxChange.safeParse(
          publish
            ? { action: "publish", namespace, topic, payload, messageId: id }
            : { action: "register", namespace, topic, workloadId, subscriptionId: id },
        );
    if (!next.success) {
      setSubmission({ state: "invalid" });
      return;
    }
    busy.current = true;
    setSubmission({ state: "sending" });
    try {
      const result = await commit(next.data);
      if (!result) {
        setSubmission({ state: "ready" });
      } else if (!result.ok) {
        setSubmission(
          result.reason === "unavailable"
            ? { state: "uncertain", change: next.data }
            : { state: "rejected", reason: result.reason },
        );
      } else if (result.value.action === "register" && props.action === "register") {
        const { subscriptionId } = result.value;
        setSubmission({
          state: "registered",
          subscriptionId,
          destination: props.openSubscription(subscriptionId),
        });
      } else if (result.value.action === "publish" && props.action === "publish") {
        void verifyReceipt(result.value);
      }
    } finally {
      busy.current = false;
    }
  }

  return (
    <details>
      <summary {...stylex.props(styles.summary)}>
        {publish ? "Compose a message" : "Assign a subscription"}
      </summary>
      <form
        aria-label={publish ? "Publish message" : "Register subscription"}
        {...stylex.props(styles.form)}
        onSubmit={submit}
      >
        {publish ? (
          <p {...stylex.props(styles.note, styles.wrap)}>
            Publishing as <code>{props.subject}</code>.
          </p>
        ) : (
          <p {...stylex.props(styles.note)}>
            Assign an admitted workload in this namespace. An existing assignment cannot be changed
            here.
          </p>
        )}
        <TextInput
          label="Topic"
          value={topic}
          onChange={setTopic}
          isRequired
          isDisabled={pending || uncertain}
        />
        <TextInput
          label={publish ? "Message ID" : "Subscription ID"}
          value={id}
          onChange={setId}
          isRequired
          isDisabled={pending || uncertain}
        />
        {publish ? (
          <TextArea
            label="Payload (UTF-8)"
            value={payload}
            onChange={setPayload}
            htmlMaxLength={maxPublishTextLength}
            rows={5}
            isDisabled={pending || uncertain}
            hasSpellCheck={false}
          />
        ) : (
          <TextInput
            label="Workload ID"
            value={workloadId}
            onChange={setWorkloadId}
            isRequired
            isDisabled={pending || uncertain}
          />
        )}
        <p {...stylex.props(styles.row)}>
          <Button
            type="submit"
            variant="primary"
            label={
              uncertain
                ? publish
                  ? "Retry same publication"
                  : "Retry same registration"
                : publish
                  ? "Publish message"
                  : "Register subscription"
            }
            isLoading={pending}
          />
          {uncertain && (
            <Button
              type="button"
              label="Edit submission"
              onClick={() => setSubmission({ state: "ready" })}
            />
          )}
        </p>
        <SubmissionFeedback
          submission={submission}
          verifyReceipt={verifyReceipt}
          inspectionDenied={props.inspectionDenied}
        />
      </form>
    </details>
  );
}

function SubmissionFeedback({
  submission,
  verifyReceipt,
  inspectionDenied,
}: {
  submission: Submission;
  verifyReceipt: (receipt: PublishReceipt) => Promise<void>;
  inspectionDenied?: boolean;
}) {
  const output = useRef<HTMLOutputElement>(null);
  const accepted =
    submission.state === "registered"
      ? submission.subscriptionId
      : submission.state === "published"
        ? submission.receipt.messageId
        : undefined;
  const verification = submission.state === "published" ? submission.verification.state : undefined;

  useEffect(() => {
    if (accepted) output.current?.focus({ preventScroll: true });
  }, [accepted]);

  useEffect(() => {
    if (!accepted) return;
    // Inspection can finish after the write's route refresh and settle a different layout.
    const frame = requestAnimationFrame(() => {
      const receipt = output.current;
      if (!receipt || document.activeElement !== receipt) return;
      const { top, bottom } = receipt.getBoundingClientRect();
      const { outlineWidth, outlineOffset } = getComputedStyle(receipt);
      const ring = Math.max(0, parseFloat(outlineWidth) + parseFloat(outlineOffset));
      if (top < ring || bottom + ring > window.innerHeight) {
        receipt.scrollIntoView({ block: "center", inline: "nearest" });
      }
    });
    return () => cancelAnimationFrame(frame);
  }, [accepted, verification]);

  return (
    <>
      {submission.state === "rejected" && <InboxProblem reason={submission.reason} />}
      {submission.state === "uncertain" && (
        <p role="alert">
          The write may have completed. Retry this same submission to recover its receipt.
        </p>
      )}
      {submission.state === "invalid" && (
        <p role="alert">
          Fill in the topic and IDs. Each can contain up to 1,024 characters; a subscription ID must
          also fit in 1,024 UTF-8 bytes.
        </p>
      )}
      <output ref={output} tabIndex={-1} {...stylex.props(styles.wrap)}>
        {submission.state === "registered" && (
          <>
            Registered subscription <code>{submission.subscriptionId}</code>.
          </>
        )}
        {submission.state === "published" && (
          <>
            Publication accepted: <code>{submission.receipt.messageId}</code>.
          </>
        )}
      </output>
      {submission.state === "registered" && (
        <InboxLink search={submission.destination}>Open saved subscription</InboxLink>
      )}
      {submission.state === "published" && !inspectionDenied && (
        <PublicationVerification
          verification={submission.verification}
          retry={() => {
            output.current?.focus({ preventScroll: true });
            void verifyReceipt(submission.receipt);
          }}
        />
      )}
    </>
  );
}

function PublicationVerification({
  verification,
  retry,
}: {
  verification: Verification;
  retry: () => void;
}) {
  if (verification.state === "checking") return <output>Checking observed deliveries…</output>;
  const { result } = verification;
  if (result.ok) {
    return result.value ? (
      <InboxLink search={result.value} itemId={result.value.publicationQuery}>
        Inspect observed deliveries
      </InboxLink>
    ) : (
      <output>No recipients for this publication.</output>
    );
  }
  if (result.reason === "denied") return null;
  return (
    <section {...stylex.props(styles.group)}>
      <output>
        {result.reason === "not-found"
          ? "Publication not found by delivery verification."
          : "Could not verify observed deliveries."}
      </output>
      <Button type="button" label="Retry delivery verification" onClick={retry} />
    </section>
  );
}
