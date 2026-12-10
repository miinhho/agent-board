export type A2ARoute = {
  path: string;
  capabilityId: string;
  upstreamId?: string;
  version: "1.0";
  eligible: boolean;
  tag: string;
};

export type A2ARejected =
  | { kind: "stale" }
  | { kind: "http"; status: number }
  | { kind: "rpc"; code: number }
  | { kind: "indeterminate" };

export type A2AVerification =
  | A2ARejected
  | { kind: "inspection-denied" | "inspection-unavailable" | "unmapped" | "ineligible" }
  | { kind: "message"; correlationId: string; messageId: string; text?: string }
  | {
      kind: "task";
      correlationId: string;
      taskId: string;
      sendState: string;
      observed?: { kind: "state"; state: string } | A2ARejected;
    };
