import type { Timestamp, Workspace } from "@agent-board/sdk";
import type { ApiFailure, ApiResult } from "../../server/session.server";

export type SandboxBinding = { id: string; image: string; recordedExpiresAt?: Timestamp };
export type SandboxPage = { workspaces: SandboxBinding[]; nextAfterWorkspaceId: string };

export type TaskReference = { id: string; executable: string };
export type ReferenceScan = { tasks: TaskReference[] } & (
  | { complete: true; review: string }
  | { complete: false; reason: ApiFailure }
);

export type SandboxDetail = {
  binding: ApiResult<SandboxBinding | null>;
  observation: ApiResult<Workspace>;
  references: ReferenceScan;
};

export type CreateResult =
  | { ok: true; value: { id: string } }
  | { ok: false; reason: ApiFailure | "unknown" };

export type DeleteResult =
  | { state: "deleted" }
  | { state: "blocked"; references: ReferenceScan }
  | { state: "failed"; reason: ApiFailure; dispatched: boolean };
