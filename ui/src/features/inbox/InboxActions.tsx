import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { TextArea } from "@astryxdesign/core/TextArea";
import { TextInput } from "@astryxdesign/core/TextInput";
import * as stylex from "@stylexjs/stylex";
import { useRef, useState } from "react";
import type { FormEvent } from "react";
import type { ApiFailure, ApiResult } from "../../server/session.server";
import { inboxChange, maxPublishTextLength } from "./inbox-input";
import type { InboxChange } from "./inbox-input";
import { InboxProblem, inboxStyles as styles } from "./inbox-ui";

type ActionProps = {
  namespace: string;
  commit: (change: InboxChange) => Promise<ApiResult<null> | undefined>;
};

export function RegisterSubscription(props: ActionProps) {
  return <InboxAction {...props} action="register" />;
}

export function PublishMessage(props: ActionProps & { subject: string }) {
  return (
    <section aria-labelledby="inbox-publishing" {...stylex.props(styles.group, styles.separated)}>
      <Heading level={2} id="inbox-publishing">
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
}: ActionProps & ({ action: "register" } | { action: "publish"; subject: string })) {
  const publish = props.action === "publish";
  const [topic, setTopic] = useState("");
  const [id, setId] = useState("");
  const [workloadId, setWorkloadId] = useState("");
  const [payload, setPayload] = useState("");
  const [pending, setPending] = useState(false);
  const [problem, setProblem] = useState<ApiFailure>();
  const [invalid, setInvalid] = useState(false);
  const [announcement, setAnnouncement] = useState("");
  const busy = useRef(false);

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (busy.current) return;
    setProblem(undefined);
    setInvalid(false);
    setAnnouncement("");
    const change = inboxChange.safeParse(
      publish
        ? { action: "publish", namespace, topic, payload, messageId: id }
        : { action: "register", namespace, topic, workloadId, subscriptionId: id },
    );
    if (!change.success) {
      setInvalid(true);
      return;
    }
    busy.current = true;
    setPending(true);
    try {
      const result = await commit(change.data);
      if (!result) return;
      if (!result.ok) {
        setProblem(result.reason);
        return;
      }
      setAnnouncement(publish ? `Published message ${id}.` : `Registered subscription ${id}.`);
    } finally {
      busy.current = false;
      setPending(false);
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
          isDisabled={pending}
        />
        <TextInput
          label={publish ? "Message ID" : "Subscription ID"}
          value={id}
          onChange={setId}
          isRequired
          isDisabled={pending}
        />
        {publish ? (
          <TextArea
            label="Payload (UTF-8)"
            value={payload}
            onChange={setPayload}
            htmlMaxLength={maxPublishTextLength}
            rows={5}
            isDisabled={pending}
            hasSpellCheck={false}
          />
        ) : (
          <TextInput
            label="Workload ID"
            value={workloadId}
            onChange={setWorkloadId}
            isRequired
            isDisabled={pending}
          />
        )}
        <p {...stylex.props(styles.row)}>
          <Button
            type="submit"
            variant="primary"
            label={publish ? "Publish message" : "Register subscription"}
            isLoading={pending}
          />
        </p>
        {problem && <InboxProblem reason={problem} />}
        {invalid && (
          <p role="alert">
            Fill in the topic and IDs. Each can contain up to 1,024 characters; a subscription ID
            must also fit in 1,024 UTF-8 bytes.
          </p>
        )}
        <output {...stylex.props(styles.wrap)}>{announcement}</output>
      </form>
    </details>
  );
}
