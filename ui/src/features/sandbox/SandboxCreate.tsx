import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { TextInput } from "@astryxdesign/core/TextInput";
import * as stylex from "@stylexjs/stylex";
import { useRef, useState, useSyncExternalStore } from "react";
import type { FormEvent } from "react";
import { createAttempt, createValues } from "./sandbox-input";
import type { CreateAttempt } from "./sandbox-input";
import { submitSandbox } from "./sandbox.functions";
import { sandboxFailures, sandboxStyles as styles } from "./sandbox-ui";

const changed = "agent-board:sandbox-create-changed";
const noServerSnapshot = () => undefined;

function subscribe(listener: () => void) {
  window.addEventListener(changed, listener);
  window.addEventListener("storage", listener);
  return () => {
    window.removeEventListener(changed, listener);
    window.removeEventListener("storage", listener);
  };
}

function rawAttempt(key: string) {
  try {
    return sessionStorage.getItem(key);
  } catch {
    return false;
  }
}

function parseAttempt(raw: string, subject: string, namespace: string) {
  try {
    const result = createAttempt.safeParse(JSON.parse(raw));
    if (result.success && result.data.subject === subject && result.data.namespace === namespace) {
      return result.data;
    }
  } catch {
    // An unreadable receipt must not turn into permission to start another create.
  }
  return null;
}

function settle(key: string, raw: string) {
  try {
    if (sessionStorage.getItem(key) === raw) sessionStorage.removeItem(key);
    window.dispatchEvent(new Event(changed));
    return true;
  } catch {
    return false;
  }
}

export function SandboxCreate({
  namespace,
  subject,
  onCreated,
}: {
  namespace: string;
  subject: string;
  onCreated: (id: string) => void;
}) {
  const key = `agent-board:sandbox-create:${JSON.stringify([namespace, subject])}`;
  const raw = useSyncExternalStore(subscribe, () => rawAttempt(key), noServerSnapshot);
  const saved = typeof raw === "string" ? parseAttempt(raw, subject, namespace) : null;
  const blocked = raw === false || (typeof raw === "string" && saved === null);
  const [image, setImage] = useState("");
  const [ttl, setTtl] = useState("");
  const [problem, setProblem] = useState("");
  const [fieldError, setFieldError] = useState<"image" | "ttlSeconds">();
  const [pending, setPending] = useState(false);
  const [completed, setCompleted] = useState(false);
  const busy = useRef(false);
  const locked = !!saved || blocked || pending || completed || raw === undefined;

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (busy.current || completed) return;
    setProblem("");
    setFieldError(undefined);
    const existing = rawAttempt(key);
    let attempt: CreateAttempt;
    let receipt: string;
    if (typeof existing === "string") {
      const previous = parseAttempt(existing, subject, namespace);
      if (!previous) return;
      attempt = previous;
      receipt = existing;
    } else {
      if (existing === false) return;
      const seconds = ttl.trim();
      const values = createValues.safeParse({
        image: image.trim(),
        ttlSeconds: seconds === "" ? undefined : /^\d+$/.test(seconds) ? Number(seconds) : NaN,
      });
      if (!values.success) {
        const field = values.error.issues[0]?.path[0] === "image" ? "image" : "ttlSeconds";
        setFieldError(field);
        setProblem(
          field === "image"
            ? "Enter a valid image name."
            : "Enter a whole number of seconds, at least 60, or leave TTL blank.",
        );
        return;
      }
      attempt = { ...values.data, namespace, subject, operationId: crypto.randomUUID() };
      receipt = JSON.stringify(attempt);
      try {
        sessionStorage.setItem(key, receipt);
        window.dispatchEvent(new Event(changed));
      } catch {
        setProblem("The request could not be saved in this browser tab. Create was not sent.");
        return;
      }
    }
    busy.current = true;
    setPending(true);
    try {
      const result = await submitSandbox({ data: attempt });
      if (result.ok) {
        settle(key, receipt);
        setCompleted(true);
        onCreated(result.value.id);
      } else if (result.reason === "unknown" || result.reason === "unavailable") {
        setProblem("Create outcome is unknown. Retry this same request to check it.");
      } else {
        // A rejected retry cannot resolve an earlier lost reply. A conflict identifies a different request.
        const terminal = result.reason === "conflict" || existing === null;
        const feedback =
          result.reason === "conflict"
            ? "Create ID conflict: an existing request used this operation ID with different values."
            : sandboxFailures[result.reason];
        const detail = terminal
          ? settle(key, receipt)
            ? ""
            : " This browser tab could not clear the saved request."
          : " The earlier create outcome is still unknown.";
        setProblem(`${feedback}${detail}`);
      }
    } catch {
      setProblem("Create outcome is unknown. Retry this same request to check it.");
    } finally {
      busy.current = false;
      setPending(false);
    }
  }

  return (
    <section aria-labelledby="sandbox-create" {...stylex.props(styles.stack)}>
      <Heading level={2} id="sandbox-create">
        Create sandbox
      </Heading>
      <form
        aria-label="Create sandbox"
        aria-busy={pending}
        onSubmit={submit}
        {...stylex.props(styles.form, styles.stack)}
      >
        {blocked && (
          <p role="alert">
            This tab cannot read the saved create request. A new request will not be sent.
          </p>
        )}
        {saved && !completed && !pending && (
          <p {...stylex.props(styles.note, styles.wrap)}>
            This tab has a create request without a confirmed result. Retry the saved image and TTL
            before starting another create. Operation ID: <code>{saved.operationId}</code>.
          </p>
        )}
        <TextInput
          label="Image"
          value={saved?.image ?? image}
          onChange={(value) => {
            setImage(value);
            setFieldError(undefined);
          }}
          isReadOnly={locked}
          isOptional
          description="Use an allowed image, or leave blank for the service default."
          hasSpellCheck={false}
          status={
            fieldError === "image"
              ? { type: "error", message: "Enter a valid image name." }
              : undefined
          }
        />
        <TextInput
          label="TTL (seconds)"
          value={saved ? (saved.ttlSeconds?.toString() ?? "") : ttl}
          onChange={(value) => {
            setTtl(value);
            setFieldError(undefined);
          }}
          inputMode="numeric"
          isOptional
          isReadOnly={locked}
          description="A whole number from 60 seconds through the configured limit. Leave blank for the service default."
          status={
            fieldError === "ttlSeconds"
              ? { type: "error", message: "Enter a valid whole number of seconds." }
              : undefined
          }
        />
        <p {...stylex.props(styles.marginless)}>
          <Button
            type="submit"
            variant="primary"
            label={saved && !pending ? "Retry same create" : "Create sandbox"}
            isLoading={pending}
            isDisabled={blocked || completed || raw === undefined}
          />
        </p>
        <p role="alert" {...stylex.props(styles.marginless)}>
          {problem}
        </p>
      </form>
    </section>
  );
}
