import { describe, expect, it } from "vitest";
import { taskDefinition, toTaskSpec } from "./task-spec";

const command = { workspaceId: "workspace-01", argv: ["run-report"] };

describe("Task scheduling input", () => {
  it("requires a subscription and publisher for event scheduling", () => {
    const schedule = { kind: "event" };
    expect(taskDefinition.safeParse({ ...command, schedule }).success).toBe(false);
    const parsed = taskDefinition.parse({
      ...command,
      schedule,
      signal: { subscriptionId: "reports", subjectId: "scheduler", kind: "workload" },
    });
    expect(toTaskSpec(parsed)).toMatchObject({
      schedule,
      signalSubscriptionId: "reports",
      signalPublisher: { subjectId: "scheduler", kind: "workload" },
    });
  });

  it("preserves sub-millisecond precision in a schedule and its timeout", () => {
    const spec = toTaskSpec(
      taskDefinition.parse({
        ...command,
        schedule: { kind: "once", at: "2026-01-01T00:00:00.123456Z" },
        runTimeout: "1.000001",
      }),
    );
    expect(spec.schedule).toEqual({
      kind: "once",
      at: { seconds: 1_767_225_600n, nanos: 123_456_000 },
    });
    expect(spec.runTimeout).toEqual({ seconds: 1n, nanos: 1_000 });
  });
});
