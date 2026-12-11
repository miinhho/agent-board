import type { AccessActor, AccessFailure, ApiResult } from "../../server/session.server";
import type { AssignmentRole, PrincipalKey, ReceiptIntent } from "./access-input";

type Principal = PrincipalKey & { enabled: boolean; accessAdmin: boolean };

type Credential = {
  id: string;
  label: string;
  issuedAt: string;
  expiresAt?: string;
  revokedAt?: string;
};

export type AccessPage = {
  actor: AccessActor;
} & (
  | { view: "principals"; principals: Principal[]; nextPrincipal?: PrincipalKey }
  | {
      view: "principal";
      principal: Principal;
      assignments: { namespace: string; role: AssignmentRole }[];
      nextNamespace?: string;
      credentials: Credential[];
      nextCredential?: string;
    }
);

export type AccessLoadResult =
  | ApiResult<AccessPage, AccessFailure>
  | { ok: false; reason: "denied" | "not-found"; generation: string };

export type AccessReceipt = {
  requestId: string;
  actor: PrincipalKey;
  occurredAt: string;
  credentialId?: string;
  actorCredentialId?: string;
  previousAssignment?: AssignmentRole | "unassigned";
  resultingAssignment?: AssignmentRole | "unassigned";
};

export type AccessOutcome =
  | { ok: true; value: AccessReceipt; bearer?: string }
  | { ok: false; reason: AccessFailure | "unknown" | "safe-downgrade-unavailable" };

export type AccessTask = {
  intent: ReceiptIntent;
  outcome:
    | Omit<Extract<AccessOutcome, { ok: true }>, "bearer">
    | Extract<AccessOutcome, { ok: false }>;
  awaitingReceipt: boolean;
  orphanedIssue: boolean;
};
