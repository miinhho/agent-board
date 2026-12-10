import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { TextInput } from "@astryxdesign/core/TextInput";
import * as stylex from "@stylexjs/stylex";
import { useRef, useState, useSyncExternalStore } from "react";
import type { FormEvent } from "react";
import { createAttempt, createValues, workspaceId } from "./sandbox-input";
import type { CreateAttempt } from "./sandbox-input";
import { submitSandbox } from "./sandbox.functions";
import { sandboxFailures, sandboxStyles as styles } from "./sandbox-ui";

const changed = "agent-board:sandbox-create-changed";
const noServerSnapshot = () => undefined;
const savedCreate = createAttempt
  .pick({ namespace: true, subject: true })
  .extend({ workspace: workspaceId })
  .strict()
  .or(createAttempt.strict());

function subscribe(listener: () => void) {
  window.addEventListener(changed, listener);
  window.addEventListener("storage", listener);
  return () => {
    window.removeEventListener(changed, listener);
    window.removeEventListener("storage", listener);
  };
}

function readSavedCreate(key: string) {
  try {
    return sessionStorage.getItem(key);
  } catch {
    return false;
  }
}

function parseSavedCreate(raw: string, subject: string, namespace: string) {
  try {
    const result = savedCreate.safeParse(JSON.parse(raw));
    if (result.success && result.data.subject === subject && result.data.namespace === namespace) {
      return result.data;
    }
  } catch {
    // An unreadable receipt must not turn into permission to start another create.
  }
  return null;
}

function updateSavedCreate(key: string, raw: string, next?: string) {
  try {
    if (sessionStorage.getItem(key) === raw) {
      if (next === undefined) sessionStorage.removeItem(key);
      else sessionStorage.setItem(key, next);
      window.dispatchEvent(new Event(changed));
    }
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
  const raw = useSyncExternalStore(subscribe, () => readSavedCreate(key), noServerSnapshot);
  const saved = typeof raw === "string" ? parseSavedCreate(raw, subject, namespace) : null;
  const savedAttempt = saved && "operationId" in saved ? saved : null;
  const savedConfirmation = saved && "workspace" in saved ? saved : null;
  const blocked = raw === false || (typeof raw === "string" && saved === null);
  const [image, setImage] = useState("");
  const [ttl, setTtl] = useState("");
  const [problem, setProblem] = useState("");
  const [fieldError, setFieldError] = useState<"image" | "ttlSeconds">();
  const [pending, setPending] = useState(false);
  const [unsavedConfirmation, setUnsavedConfirmation] = useState<string>();
  const busy = useRef(false);
  const locked = !!savedAttempt || blocked || pending || raw === undefined;
  const confirmedWorkspace = savedConfirmation?.workspace ?? unsavedConfirmation;

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (busy.current || unsavedConfirmation !== undefined) return;
    setProblem("");
    setFieldError(undefined);
    const existing = readSavedCreate(key);
    let attempt: CreateAttempt;
    let receipt: string;
    if (typeof existing === "string") {
      const previous = parseSavedCreate(existing, subject, namespace);
      if (!previous || !("operationId" in previous)) return;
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
        const workspace = result.value.id;
        if (updateSavedCreate(key, receipt, JSON.stringify({ namespace, subject, workspace }))) {
          onCreated(workspace);
        } else {
          setUnsavedConfirmation(workspace);
        }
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
          ? updateSavedCreate(key, receipt)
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

  if (confirmedWorkspace !== undefined) {
    return (
      <section aria-labelledby="sandbox-create" {...stylex.props(styles.form, styles.stack)}>
        <Heading level={2} id="sandbox-create">
          Create sandbox
        </Heading>
        <output {...stylex.props(styles.wrap)}>
          Create confirmed for sandbox <code>{confirmedWorkspace}</code>.
        </output>
        <footer {...stylex.props(styles.row)}>
          <Button
            label="Open sandbox"
            variant="primary"
            onClick={() => onCreated(confirmedWorkspace)}
          />
          {savedConfirmation && typeof raw === "string" && (
            <Button
              label="Start another create"
              isDisabled={pending}
              onClick={() => {
                if (updateSavedCreate(key, raw)) {
                  setImage("");
                  setTtl("");
                  setFieldError(undefined);
                  setProblem("");
                } else {
                  setProblem("This tab could not clear the saved confirmation.");
                }
              }}
            />
          )}
        </footer>
        {!(savedConfirmation && typeof raw === "string") && (
          <p role="alert">This tab could not save the confirmation. Note the sandbox ID.</p>
        )}
        {problem && <p role="alert">{problem}</p>}
      </section>
    );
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
        {savedAttempt && !pending && (
          <p {...stylex.props(styles.note, styles.wrap)}>
            This tab has a create request without a confirmed result. Retry the saved image and TTL
            before starting another create. Operation ID: <code>{savedAttempt.operationId}</code>.
          </p>
        )}
        <TextInput
          label="Image"
          value={savedAttempt?.image ?? image}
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
          value={savedAttempt ? (savedAttempt.ttlSeconds?.toString() ?? "") : ttl}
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
            label={savedAttempt && !pending ? "Retry same create" : "Create sandbox"}
            isLoading={pending}
            isDisabled={blocked || raw === undefined}
          />
        </p>
        <p role="alert" {...stylex.props(styles.marginless)}>
          {problem}
        </p>
      </form>
    </section>
  );
}
