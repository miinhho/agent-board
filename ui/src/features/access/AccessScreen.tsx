import { useImperativeAlertDialog } from "@astryxdesign/core/AlertDialog";
import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { Selector } from "@astryxdesign/core/Selector";
import { HStack, VStack } from "@astryxdesign/core/Stack";
import { Text } from "@astryxdesign/core/Text";
import { TextInput } from "@astryxdesign/core/TextInput";
import { borderVars, colorVars, spacingVars } from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import { Link, useNavigate } from "@tanstack/react-router";
import {
  useEffect,
  useLayoutEffect,
  useRef,
  useState,
  type FormEvent,
  type ReactNode,
} from "react";
import { AccessSignIn, AccessSignOut } from "./AccessSession";
import { CredentialIssuer } from "./CredentialIssuer";
import { changeAccess, getAccessOutcome } from "./access.functions";
import type { AccessSearch, ChangeIntent, PrincipalKey, ReceiptIntent } from "./access-input";
import type { AccessLoadResult, AccessOutcome, AccessTask } from "./access-types";

const styles = stylex.create({
  page: {
    marginInline: "auto",
    maxInlineSize: "76rem",
    padding: spacingVars["--spacing-5"],
    minInlineSize: 0,
  },
  list: { listStyle: "none", margin: 0, padding: 0, minInlineSize: 0 },
  row: {
    paddingBlock: spacingVars["--spacing-3"],
    borderBlockEndColor: colorVars["--color-border"],
    borderBlockEndWidth: borderVars["--border-width"],
    borderBlockEndStyle: "solid",
    overflowWrap: "anywhere",
  },
  link: { color: colorVars["--color-text-accent"], overflowWrap: "anywhere" },
  wrap: { overflowWrap: "anywhere", minInlineSize: 0 },
  audit: { marginBlock: spacingVars["--spacing-2"], marginInline: 0 },
  auditLabel: { color: colorVars["--color-text-secondary"] },
  auditValue: {
    marginInline: 0,
    marginBlockEnd: spacingVars["--spacing-2"],
    overflowWrap: "anywhere",
    userSelect: "text",
  },
});

const failures = {
  "signed-out": "Sign in to view Access.",
  unavailable: "Access is unavailable. Retry without signing in again.",
  denied: "This account cannot administer Access.",
  "not-configured": "Access administration is not configured.",
  "not-found": "Access could not find the requested record.",
  invalid: "Access rejected the request.",
  conflict:
    "The assignment changed. Review the current membership before deciding what to do next.",
  "namespace-required": "Access could not load the request.",
  unknown: "Outcome unknown. Check this request before making another change.",
  "safe-downgrade-unavailable":
    "This Access authority cannot safely downgrade an existing membership. No change was made.",
};

function label({ kind, subject }: PrincipalKey) {
  return `${kind === "user" ? "Person" : "Workload"}: ${subject}`;
}

function rowId({ kind, subject }: PrincipalKey) {
  return `access-${kind}-${encodeURIComponent(subject)}`;
}

function PrincipalFinder({
  afterKind,
  afterSubject,
}: Pick<AccessSearch, "afterKind" | "afterSubject">) {
  const navigate = useNavigate();
  const [kind, setKind] = useState<PrincipalKey["kind"]>("user");
  const [subject, setSubject] = useState("");
  const exactId = subject.trim();

  function open(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!exactId || exactId.length > 256) return;
    void navigate({
      to: "/admin/access",
      search: { kind, subject: exactId, afterKind, afterSubject },
    });
  }

  return (
    <form onSubmit={open} aria-label="Find an exact principal">
      <HStack align="end" gap={3} wrap="wrap">
        <Selector
          label="Principal kind"
          value={kind}
          onChange={(next) => setKind(next === "workload" ? next : "user")}
          options={[
            { value: "user", label: "Person" },
            { value: "workload", label: "Workload" },
          ]}
        />
        <TextInput
          label="Exact subject ID"
          value={subject}
          onChange={setSubject}
          hasSpellCheck={false}
          width="min(22rem, 100%)"
          status={
            exactId.length > 256
              ? { type: "error", message: "Use an ID no longer than 256 characters." }
              : undefined
          }
        />
        <Button
          type="submit"
          label="Open principal"
          isDisabled={!exactId || exactId.length > 256}
        />
      </HStack>
    </form>
  );
}

function AuditField({ name, children }: { name: string; children: ReactNode }) {
  return (
    <>
      <dt {...stylex.props(styles.auditLabel)}>{name}</dt>
      <dd {...stylex.props(styles.auditValue)}>{children}</dd>
    </>
  );
}

function ChangeResult({
  task,
  check,
  pending,
}: {
  task: AccessTask;
  check: () => void;
  pending: boolean;
}) {
  const { intent, outcome } = task;
  if (!outcome.ok) {
    return (
      <VStack gap={2}>
        <Text as="p" role="alert">
          {outcome.reason === "conflict" && !("namespace" in intent)
            ? "Access did not apply this credential change. Review the credentials before trying again."
            : failures[outcome.reason]}
        </Text>
        {task.awaitingReceipt && (
          <>
            <Text as="p">
              Target: {label(intent.principal)}
              {"namespace" in intent
                ? ` in ${intent.namespace}`
                : intent.operation === "revoke-credential"
                  ? `, credential ${intent.credentialId}`
                  : ""}
            </Text>
            <Text as="p">Request ID: {intent.requestId}</Text>
            <Button label="Check outcome" isLoading={pending} onClick={check} />
          </>
        )}
      </VStack>
    );
  }
  const receipt = outcome.value;
  const title =
    intent.operation === "set-member"
      ? `Role downgraded to member in ${intent.namespace}.`
      : intent.operation === "remove-membership"
        ? `Membership removed in ${intent.namespace}.`
        : intent.operation === "issue-credential"
          ? "Credential issued."
          : "Credential revoked.";
  return (
    <VStack gap={2}>
      <output>{title}</output>
      {task.orphanedIssue && (
        <Text as="p" role="alert">
          The credential value was not received. Revoke {receipt.credentialId} before issuing a
          replacement.
        </Text>
      )}
      <details {...stylex.props(styles.wrap)}>
        <summary>Audit record</summary>
        <dl {...stylex.props(styles.audit)}>
          <AuditField name="Actor">{label(receipt.actor)}</AuditField>
          {receipt.actorCredentialId && (
            <AuditField name="Actor credential ID">{receipt.actorCredentialId}</AuditField>
          )}
          <AuditField name="Target">
            {label(intent.principal)}
            {"namespace" in intent && ` in ${intent.namespace}`}
          </AuditField>
          {receipt.credentialId && (
            <AuditField name="Target credential ID">{receipt.credentialId}</AuditField>
          )}
          {receipt.previousAssignment && (
            <AuditField name="Previous assignment">{receipt.previousAssignment}</AuditField>
          )}
          {receipt.resultingAssignment && (
            <AuditField name="Resulting assignment">{receipt.resultingAssignment}</AuditField>
          )}
          <AuditField name="Request ID">{receipt.requestId}</AuditField>
          <AuditField name="Recorded at">
            <time dateTime={receipt.occurredAt}>{receipt.occurredAt}</time>
          </AuditField>
        </dl>
      </details>
    </VStack>
  );
}

export function AccessScreen({
  result,
  search,
  location,
  refreshing,
  returnLink,
  refresh,
  isCurrent,
}: {
  result: AccessLoadResult;
  search: AccessSearch;
  location: string;
  refreshing: boolean;
  returnLink: ReactNode;
  refresh: () => Promise<void>;
  isCurrent: () => boolean;
}) {
  const heading = useRef<HTMLHeadingElement>(null);
  const confirmation = useImperativeAlertDialog();
  const confirmationDialog = useRef<HTMLDialogElement>(null);
  const pendingRequest = useRef(false);
  const lastPrincipal = useRef<PrincipalKey | undefined>(undefined);
  const [pending, setPending] = useState(false);
  const [task, setTask] = useState<AccessTask>();
  const [masked, setMasked] = useState(false);
  const { kind, subject, afterKind, afterSubject } = search;
  const sessionState = result.ok ? "admin" : result.reason;
  const confirmationAllowed = result.ok && !refreshing && !masked;
  const { hide: dismissConfirmation, isOpen: confirmationOpen } = confirmation;

  useLayoutEffect(() => {
    if (confirmationAllowed || !confirmationOpen) return;
    dismissConfirmation();
    heading.current?.focus();
  }, [confirmationAllowed, confirmationOpen, dismissConfirmation]);

  useEffect(() => {
    if (kind && subject) {
      lastPrincipal.current = { kind, subject };
      heading.current?.focus();
    } else if (lastPrincipal.current) {
      const row = document.getElementById(rowId(lastPrincipal.current));
      (row ?? heading.current)?.focus();
      lastPrincipal.current = undefined;
    } else {
      heading.current?.focus();
    }
  }, [kind, sessionState, subject]);

  async function run(intent: ReceiptIntent, send: () => Promise<AccessOutcome>, checking: boolean) {
    if (pendingRequest.current) return;
    pendingRequest.current = true;
    setPending(true);
    try {
      const outcome: AccessOutcome = await send().catch(() => ({
        ok: false,
        reason: checking ? "unavailable" : "unknown",
      }));
      if (!isCurrent()) return;
      if (
        !outcome.ok &&
        ["denied", "signed-out", "unavailable", "not-configured", "unknown"].includes(
          outcome.reason,
        )
      ) {
        setMasked(true);
      }
      const handoff = outcome.ok ? outcome.bearer : undefined;
      if (!handoff) {
        await refresh();
        if (!isCurrent()) return;
      }
      setTask({
        intent,
        outcome: outcome.ok ? { ok: true, value: outcome.value } : outcome,
        awaitingReceipt:
          !outcome.ok &&
          (outcome.reason === "unknown" || (checking && outcome.reason === "unavailable")),
        orphanedIssue: outcome.ok && intent.operation === "issue-credential" && !handoff,
      });
      if (!handoff) heading.current?.focus({ preventScroll: true });
      return handoff;
    } finally {
      pendingRequest.current = false;
      setPending(false);
      setMasked(false);
    }
  }

  function submit(intent: ChangeIntent) {
    const receipt =
      intent.operation === "issue-credential"
        ? {
            operation: intent.operation,
            actor: intent.actor,
            principal: intent.principal,
            requestId: intent.requestId,
          }
        : intent;
    return run(receipt, () => changeAccess({ data: intent }), false);
  }

  function confirm(
    data: Exclude<ChangeIntent, { operation: "issue-credential" }>,
    credentialLabel?: string,
  ) {
    const principal = label(data.principal);
    let title: string;
    let description: string;
    let actionLabel: string;
    switch (data.operation) {
      case "set-member":
        title = `Downgrade to member in ${data.namespace}?`;
        description = `${principal} will remain a member of ${data.namespace} but lose the operator role there. Other assignments and credentials do not change.`;
        actionLabel = "Downgrade to member";
        break;
      case "remove-membership":
        title = `Remove membership in ${data.namespace}?`;
        description = `${principal} will lose admission to ${data.namespace}. Other namespaces and credentials do not change. Already admitted work may continue.`;
        actionLabel = "Remove membership";
        break;
      case "revoke-credential":
        title = `Revoke ${credentialLabel ?? data.credentialId}?`;
        description = `Revoke credential ${data.credentialId} for ${principal} across all namespaces. Other credentials are unchanged. Already admitted work may continue.`;
        actionLabel = "Revoke credential";
        break;
    }
    confirmation.show({
      ref: confirmationDialog,
      title,
      description,
      actionLabel,
      width: "min(25rem, calc(100vw - 2rem))",
      xstyle: styles.wrap,
      onAction: () => {
        confirmation.hide();
        void submit(data);
      },
    });
  }

  const page = result.ok && !masked ? result.value : undefined;
  const signOutGeneration = refreshing
    ? undefined
    : (page?.actor.generation ?? ("generation" in result ? result.generation : undefined));
  const detail = page?.view === "principal" ? page : undefined;
  const currentTask =
    detail &&
    task &&
    task.intent.principal.kind === detail.principal.kind &&
    task.intent.principal.subject === detail.principal.subject &&
    task.intent.actor.subject === detail.actor.subject &&
    task.intent.actor.authorityId === detail.actor.authorityId &&
    task.intent.actor.generation === detail.actor.generation
      ? task
      : undefined;
  const blocked = pending || Boolean(currentTask?.awaitingReceipt);
  const changeResult = currentTask && (
    <ChangeResult
      task={currentTask}
      pending={pending}
      check={() =>
        void run(currentTask.intent, () => getAccessOutcome({ data: currentTask.intent }), true)
      }
    />
  );

  return (
    <section {...stylex.props(styles.page)}>
      <VStack gap={5}>
        <nav aria-label="Access location">
          <HStack gap={3} wrap="wrap">
            {returnLink}
            <Text>Admin / Access</Text>
            {detail && !refreshing && (
              <Link
                to="/admin/access"
                search={{ afterKind, afterSubject }}
                activeOptions={{ exact: true, includeSearch: true }}
                preload={false}
                {...stylex.props(styles.link)}
              >
                Back to people and workloads
              </Link>
            )}
            {signOutGeneration && (
              <AccessSignOut generation={signOutGeneration} refresh={refresh} />
            )}
          </HStack>
        </nav>
        <Heading level={1} ref={heading} tabIndex={-1} xstyle={styles.wrap}>
          {detail && !refreshing ? label(detail.principal) : "Access"}
        </Heading>
        {!result.ok ? (
          <VStack gap={3}>
            <Text as="p" role="alert">
              {failures[result.reason]}
            </Text>
            {result.reason === "signed-out" && <AccessSignIn refresh={refresh} />}
            {result.reason === "unavailable" && (
              <Button label="Try again" onClick={() => void refresh()} />
            )}
            {result.reason === "not-found" && (
              <Link
                to="/admin/access"
                search={{ afterKind, afterSubject }}
                activeOptions={{ exact: true, includeSearch: true }}
                preload={false}
                {...stylex.props(styles.link)}
              >
                Back to people and workloads
              </Link>
            )}
          </VStack>
        ) : masked || refreshing ? (
          <output>Refreshing Access…</output>
        ) : null}
        {page?.view === "principals" && (
          <section aria-labelledby="access-principals" hidden={refreshing}>
            <Heading id="access-principals" level={2}>
              People and workloads
            </Heading>
            <PrincipalFinder afterKind={afterKind} afterSubject={afterSubject} />
            {page.principals.length === 0 && <Text as="p">No principals on this page.</Text>}
            <ul {...stylex.props(styles.list)}>
              {page.principals.map((p) => (
                <li key={rowId(p)} {...stylex.props(styles.row)}>
                  <HStack align="center" justify="between" gap={3} wrap="wrap">
                    <Link
                      id={rowId(p)}
                      to="/admin/access"
                      search={{ afterKind, afterSubject, kind: p.kind, subject: p.subject }}
                      preload={false}
                      {...stylex.props(styles.link)}
                    >
                      {label(p)}
                    </Link>
                    <Text color="secondary">
                      {p.enabled ? "Enabled" : "Disabled"}
                      {p.accessAdmin ? " · Access administrator" : ""}
                    </Text>
                  </HStack>
                </li>
              ))}
            </ul>
            <HStack gap={3} wrap="wrap">
              {afterKind && (
                <Link to="/admin/access" search={{}} preload={false} {...stylex.props(styles.link)}>
                  First page
                </Link>
              )}
              {page.nextPrincipal && (
                <Link
                  to="/admin/access"
                  search={{
                    afterKind: page.nextPrincipal.kind,
                    afterSubject: page.nextPrincipal.subject,
                  }}
                  preload={false}
                  {...stylex.props(styles.link)}
                >
                  More principals
                </Link>
              )}
            </HStack>
          </section>
        )}
        {detail && (
          <>
            {!refreshing && (
              <Text as="p" color="secondary">
                {detail.principal.enabled ? "Enabled" : "Disabled"}
                {detail.principal.accessAdmin ? " · Access administrator" : ""}
              </Text>
            )}
            <section aria-labelledby="access-memberships" hidden={refreshing}>
              <VStack gap={3}>
                <Heading id="access-memberships" level={2}>
                  Namespace memberships
                </Heading>
                {currentTask && "namespace" in currentTask.intent && changeResult}
                {detail.assignments.length === 0 && (
                  <Text as="p">No memberships on this page.</Text>
                )}
                <ul {...stylex.props(styles.list)}>
                  {detail.assignments.map(({ namespace, role }) => {
                    const selection = {
                      actor: detail.actor,
                      principal: detail.principal,
                      namespace,
                    };
                    return (
                      <li key={namespace} {...stylex.props(styles.row)}>
                        <HStack justify="between" align="center" gap={3} wrap="wrap">
                          <VStack gap={1}>
                            <Heading level={3}>{namespace}</Heading>
                            <Text color="secondary">
                              {role === "operator" ? "Operator" : "Member"}
                            </Text>
                          </VStack>
                          <HStack gap={2} wrap="wrap">
                            {role === "operator" && (
                              <Button
                                label="Downgrade to member"
                                aria-label={`Downgrade to member in ${namespace}`}
                                aria-haspopup="dialog"
                                isDisabled={blocked}
                                onClick={() =>
                                  confirm({
                                    ...selection,
                                    operation: "set-member",
                                    requestId: crypto.randomUUID(),
                                  })
                                }
                              />
                            )}
                            <Button
                              label="Remove membership"
                              aria-label={`Remove membership in ${namespace}`}
                              aria-haspopup="dialog"
                              isDisabled={blocked}
                              onClick={() =>
                                confirm({
                                  ...selection,
                                  operation: "remove-membership",
                                  requestId: crypto.randomUUID(),
                                })
                              }
                            />
                          </HStack>
                        </HStack>
                      </li>
                    );
                  })}
                </ul>
                <HStack gap={3} wrap="wrap">
                  {search.afterNamespace && (
                    <Link
                      to="/admin/access"
                      search={{ ...search, afterNamespace: undefined }}
                      preload={false}
                      {...stylex.props(styles.link)}
                    >
                      First memberships
                    </Link>
                  )}
                  {detail.nextNamespace && (
                    <Link
                      to="/admin/access"
                      search={{ ...search, afterNamespace: detail.nextNamespace }}
                      preload={false}
                      {...stylex.props(styles.link)}
                    >
                      More memberships
                    </Link>
                  )}
                </HStack>
              </VStack>
            </section>
            <section aria-labelledby="access-credentials" hidden={refreshing}>
              <Heading id="access-credentials" level={2}>
                Credentials
              </Heading>
              {currentTask && !("namespace" in currentTask.intent) && changeResult}
              {currentTask?.orphanedIssue &&
                currentTask.outcome.ok &&
                currentTask.outcome.value.credentialId && (
                  <Button
                    label="Revoke credential whose value was lost"
                    isDisabled={blocked}
                    aria-haspopup="dialog"
                    onClick={() => {
                      if (!currentTask.outcome.ok || !currentTask.outcome.value.credentialId)
                        return;
                      confirm({
                        operation: "revoke-credential",
                        requestId: crypto.randomUUID(),
                        actor: detail.actor,
                        principal: detail.principal,
                        credentialId: currentTask.outcome.value.credentialId,
                      });
                    }}
                  />
                )}
              {detail.credentials.length === 0 && <Text as="p">No credentials on this page.</Text>}
              <ul {...stylex.props(styles.list)}>
                {detail.credentials.map((credential) => (
                  <li key={credential.id} {...stylex.props(styles.row)}>
                    <VStack gap={1}>
                      <Heading level={3}>{credential.label}</Heading>
                      <Text color="secondary">Credential ID: {credential.id}</Text>
                      <Text>
                        Issued <time dateTime={credential.issuedAt}>{credential.issuedAt}</time>
                      </Text>
                      {credential.expiresAt ? (
                        <Text>
                          Expires{" "}
                          <time dateTime={credential.expiresAt}>{credential.expiresAt}</time>
                        </Text>
                      ) : (
                        <Text>No expiration</Text>
                      )}
                      {credential.revokedAt ? (
                        <Text>
                          Revoked{" "}
                          <time dateTime={credential.revokedAt}>{credential.revokedAt}</time>
                        </Text>
                      ) : (
                        <Text>Not revoked</Text>
                      )}
                      {!credential.revokedAt && (
                        <HStack>
                          <Button
                            label="Revoke credential"
                            aria-label={`Revoke credential ${credential.label} (${credential.id})`}
                            isDisabled={blocked}
                            aria-haspopup="dialog"
                            onClick={() =>
                              confirm(
                                {
                                  operation: "revoke-credential",
                                  actor: detail.actor,
                                  principal: detail.principal,
                                  credentialId: credential.id,
                                  requestId: crypto.randomUUID(),
                                },
                                credential.label,
                              )
                            }
                          />
                        </HStack>
                      )}
                    </VStack>
                  </li>
                ))}
              </ul>
              <HStack gap={3} wrap="wrap">
                {search.afterCredential && (
                  <Link
                    to="/admin/access"
                    search={{ ...search, afterCredential: undefined }}
                    preload={false}
                    {...stylex.props(styles.link)}
                  >
                    First credentials
                  </Link>
                )}
                {detail.nextCredential && (
                  <Link
                    to="/admin/access"
                    search={{ ...search, afterCredential: detail.nextCredential }}
                    preload={false}
                    {...stylex.props(styles.link)}
                  >
                    More credentials
                  </Link>
                )}
              </HStack>
              <CredentialIssuer
                key={JSON.stringify([location, detail.actor.generation])}
                disabled={blocked || Boolean(currentTask?.orphanedIssue)}
                onClose={() => void refresh()}
                issue={(label, expiresAt) =>
                  submit({
                    operation: "issue-credential",
                    actor: detail.actor,
                    principal: detail.principal,
                    requestId: crypto.randomUUID(),
                    label,
                    expiresAt,
                  })
                }
              />
            </section>
          </>
        )}
        {confirmationAllowed && confirmation.element}
      </VStack>
    </section>
  );
}
