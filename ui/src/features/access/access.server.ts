import { RpcError, RpcStatus } from "@agent-board/sdk";
import {
  AssignmentState,
  ManagementOperation,
  NamespaceRole,
  PrincipalKind,
  type AuditEvent,
  type ManagementReceipt,
  type ManagementReceiptKey,
  type ManagementTarget,
  type PrincipalKey as WirePrincipal,
  type PrincipalMetadata,
} from "@agent-board/sdk/access/v1";
import { rpcResult, withAccessAdmin } from "../../server/session.server";
import type { AccessSearch, ChangeIntent, PrincipalKey, ReceiptIntent } from "./access-input";
import type { AccessLoadResult, AccessOutcome, AccessPage, AccessReceipt } from "./access-types";

const pageSize = 25;
const person = PrincipalKind.PRINCIPAL_KIND_USER;
const workload = PrincipalKind.PRINCIPAL_KIND_WORKLOAD;
const member = NamespaceRole.NAMESPACE_ROLE_MEMBER;
const operator = NamespaceRole.NAMESPACE_ROLE_OPERATOR;

function key({ kind, subject }: PrincipalKey): WirePrincipal {
  return { kind: kind === "user" ? person : workload, subjectId: subject };
}

function principal(value: WirePrincipal | undefined): PrincipalKey {
  if (!value?.subjectId || (value.kind !== person && value.kind !== workload)) {
    throw new Error("Access returned an invalid principal key");
  }
  return { kind: value.kind === person ? "user" : "workload", subject: value.subjectId };
}

function principalRow({ principal: id, enabled, accessAdmin }: PrincipalMetadata) {
  return { ...principal(id), enabled, accessAdmin };
}

function isoTime(value: AuditEvent["occurredAt"]) {
  return value && new Date(Number(value.seconds) * 1000 + value.nanos / 1_000_000).toISOString();
}

export function loadAccess(search: AccessSearch): Promise<AccessLoadResult> {
  return withAccessAdmin(async (access, actor) => {
    const result = await rpcResult(async (): Promise<AccessPage> => {
      const { kind, subject, afterKind, afterSubject } = search;
      if (kind && subject) {
        const detail = await access.getPrincipal({
          principal: key({ kind, subject }),
          afterNamespace: search.afterNamespace ?? "",
          afterCredentialId: search.afterCredential ?? "",
          assignmentPageSize: pageSize,
          credentialPageSize: pageSize,
        });
        if (!detail.principal) throw new Error("Access returned no principal metadata");
        return {
          view: "principal",
          actor,
          principal: principalRow(detail.principal),
          assignments: detail.assignments.map(({ namespace, role }) => {
            if (role !== member && role !== operator) throw new Error("Invalid assignment role");
            return { namespace, role: role === member ? "member" : "operator" };
          }),
          nextNamespace: detail.nextNamespace || undefined,
          credentials: detail.credentials.map(({ id, label, issuedAt, expiresAt, revokedAt }) => {
            const issued = isoTime(issuedAt);
            if (!issued) throw new Error("Access returned no issuance time");
            return {
              id,
              label,
              issuedAt: issued,
              expiresAt: isoTime(expiresAt),
              revokedAt: isoTime(revokedAt),
            };
          }),
          nextCredential: detail.nextCredentialId || undefined,
        };
      }
      const list = await access.listPrincipals({
        namespace: "",
        afterPrincipal:
          afterKind && afterSubject ? key({ kind: afterKind, subject: afterSubject }) : undefined,
        pageSize,
      });
      return {
        view: "principals",
        actor,
        principals: list.principals.map(principalRow),
        nextPrincipal: list.nextPrincipal && principal(list.nextPrincipal),
      };
    });
    if (!result.ok && (result.reason === "denied" || result.reason === "not-found")) {
      return { ...result, generation: actor.generation };
    }
    return result;
  });
}

const operations = {
  "set-member": ManagementOperation.MANAGEMENT_OPERATION_SET_ASSIGNMENT,
  "remove-membership": ManagementOperation.MANAGEMENT_OPERATION_REMOVE_ASSIGNMENT,
  "issue-credential": ManagementOperation.MANAGEMENT_OPERATION_ISSUE_CREDENTIAL,
  "revoke-credential": ManagementOperation.MANAGEMENT_OPERATION_REVOKE_CREDENTIAL,
};

function receiptKey(intent: ReceiptIntent): ManagementReceiptKey {
  const principal = key(intent.principal);
  let target: ManagementTarget["target"];
  if ("namespace" in intent) {
    target = { $case: "assignment", value: { principal, namespace: intent.namespace } };
  } else if (intent.operation === "revoke-credential") {
    target = { $case: "credential", value: { principal, credentialId: intent.credentialId } };
  } else {
    target = { $case: "principal", value: principal };
  }
  return {
    requestId: intent.requestId,
    operation: operations[intent.operation],
    target: { target },
  };
}

function sameTarget(intent: ReceiptIntent, target: ManagementTarget["target"]) {
  const expected = key(intent.principal);
  if ("namespace" in intent) {
    return (
      target?.$case === "assignment" &&
      target.value.namespace === intent.namespace &&
      target.value.principal?.kind === expected.kind &&
      target.value.principal.subjectId === expected.subjectId
    );
  }
  if (intent.operation === "revoke-credential") {
    return (
      target?.$case === "credential" &&
      target.value.credentialId === intent.credentialId &&
      target.value.principal?.kind === expected.kind &&
      target.value.principal.subjectId === expected.subjectId
    );
  }
  return (
    target?.$case === "principal" &&
    target.value.kind === expected.kind &&
    target.value.subjectId === expected.subjectId
  );
}

const assignmentLabels = {
  [AssignmentState.ASSIGNMENT_STATE_UNSPECIFIED]: undefined,
  [AssignmentState.ASSIGNMENT_STATE_UNASSIGNED]: "unassigned",
  [AssignmentState.ASSIGNMENT_STATE_MEMBER]: "member",
  [AssignmentState.ASSIGNMENT_STATE_OPERATOR]: "operator",
  [AssignmentState.UNRECOGNIZED]: undefined,
} as const;

function settled(intent: ReceiptIntent, receipt: ManagementReceipt | undefined): AccessReceipt {
  const event = receipt?.event;
  const result = event?.result;
  const occurredAt = isoTime(event?.occurredAt);
  if (
    receipt?.authorityId !== intent.actor.authorityId ||
    event?.key?.requestId !== intent.requestId ||
    event.actor?.kind !== person ||
    event.actor.subjectId !== intent.actor.subject ||
    event.key.operation !== operations[intent.operation] ||
    !sameTarget(intent, event.key.target?.target) ||
    (intent.operation === "set-member" && result?.assignmentRole !== member) ||
    (intent.operation === "issue-credential" && !result?.credential?.id) ||
    (intent.operation === "revoke-credential" &&
      (result?.credential?.id !== intent.credentialId || !result.credential.revokedAt)) ||
    !occurredAt
  ) {
    throw new Error("Access returned a different receipt");
  }
  return {
    requestId: intent.requestId,
    actor: principal(event.actor),
    occurredAt,
    credentialId: result?.credential?.id,
    actorCredentialId: event.actorCredentialId || undefined,
    previousAssignment:
      result?.previousAssignment === undefined
        ? undefined
        : assignmentLabels[result.previousAssignment],
    resultingAssignment:
      result?.resultingAssignment === undefined
        ? undefined
        : assignmentLabels[result.resultingAssignment],
  };
}

export function writeAccess(intent: ChangeIntent): Promise<AccessOutcome> {
  return withAccessAdmin(async (access) => {
    const result = await rpcResult(async () => {
      const request = { requestId: intent.requestId, principal: key(intent.principal) };
      switch (intent.operation) {
        case "remove-membership": {
          const reply = await access.removeAssignment({ ...request, namespace: intent.namespace });
          return { receipt: settled(intent, reply.receipt) };
        }
        case "set-member": {
          try {
            const reply = await access.setAssignmentIfCurrent({
              ...request,
              namespace: intent.namespace,
              role: member,
              expectedCurrentRole: AssignmentState.ASSIGNMENT_STATE_OPERATOR,
            });
            return { receipt: settled(intent, reply.receipt) };
          } catch (error) {
            if (error instanceof RpcError && error.code === RpcStatus.UNIMPLEMENTED) {
              return { unsupported: true } as const;
            }
            throw error;
          }
        }
        case "revoke-credential": {
          const reply = await access.revokeCredential({
            ...request,
            credentialId: intent.credentialId,
          });
          return { receipt: settled(intent, reply.receipt) };
        }
        case "issue-credential": {
          const ms = intent.expiresAt ? Date.parse(intent.expiresAt) : undefined;
          const reply = await access.issueCredential({
            ...request,
            label: intent.label,
            expiresAt:
              ms === undefined
                ? undefined
                : {
                    seconds: BigInt(Math.floor(ms / 1000)),
                    nanos: (ms % 1000) * 1_000_000,
                  },
          });
          return { receipt: settled(intent, reply.receipt), bearer: reply.bearer };
        }
      }
    });
    if (!result.ok)
      return result.reason === "unavailable" ? { ok: false, reason: "unknown" } : result;
    if (result.value.unsupported) return { ok: false, reason: "safe-downgrade-unavailable" };
    return { ok: true, value: result.value.receipt, bearer: result.value.bearer };
  }, intent.actor);
}

export function checkAccess(intent: ReceiptIntent): Promise<AccessOutcome> {
  return withAccessAdmin(async (access) => {
    const result = await rpcResult(async () =>
      settled(intent, (await access.getManagementReceipt({ key: receiptKey(intent) })).receipt),
    );
    return !result.ok && result.reason === "not-found" ? { ok: false, reason: "unknown" } : result;
  }, intent.actor);
}
