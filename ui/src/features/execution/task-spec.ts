import type { TaskSpec } from "@agent-board/sdk";
import { z } from "zod";
import { resourceId } from "./execution-search";

export const scheduleLabels = {
  manual: "Manual",
  immediate: "Immediate",
  once: "Once",
  recurring: "Recurring",
  event: "Event",
};

const time = z.iso
  .datetime()
  .refine((value) => Number.isFinite(Date.parse(value)), "Enter a UTC date and time.");
const seconds = z
  .string()
  .regex(/^\d{1,10}(?:\.\d{1,6})?$/, "Enter seconds with up to six decimal places.")
  .refine(
    (value) => Number(value) <= 9_223_372_036,
    "Enter a duration no greater than 9,223,372,036 seconds.",
  );
const positiveSeconds = seconds.refine(
  (value) => Number(value) > 0,
  "Enter a duration greater than zero.",
);
const recurring = z.union([
  z.object({ at: time, every: positiveSeconds }),
  z.object({
    cron: z
      .string()
      .trim()
      .max(1024)
      .refine((value) => value.split(/\s+/).length === 5, "Enter five cron fields."),
  }),
]);
const signal = z.object({
  subscriptionId: resourceId,
  subjectId: resourceId,
  kind: z.enum(["user", "workload"]),
});

export const taskDefinition = z
  .object({
    workspaceId: resourceId,
    argv: z
      .array(
        z
          .string()
          .max(65_536)
          .refine((arg) => !arg.includes("\0"), "Arguments cannot contain a null byte."),
      )
      .min(1)
      .refine((argv) => Boolean(argv[0]), "Enter an executable as the first argument."),
    schedule: z.discriminatedUnion("kind", [
      z.object({ kind: z.literal("manual") }),
      z.object({ kind: z.literal("immediate") }),
      z.object({ kind: z.literal("once"), at: time }),
      z.object({ kind: z.literal("recurring"), recurrence: recurring }),
      z.object({ kind: z.literal("event") }),
    ]),
    signal: signal.optional(),
    runTimeout: seconds.optional(),
    attemptTimeout: seconds.optional(),
    retryDelay: seconds.optional(),
    maxFailures: z.number().int().min(0).max(2_147_483_647).optional(),
  })
  .refine((spec) => spec.schedule.kind !== "event" || spec.signal !== undefined, {
    path: ["signal"],
    message: "Event scheduling requires a signal subscription and publisher.",
  });

export type TaskDefinition = z.infer<typeof taskDefinition>;

function duration(value?: string) {
  if (value === undefined) return undefined;
  const [whole, decimals = ""] = value.split(".");
  return { seconds: BigInt(whole), nanos: Number(decimals.padEnd(9, "0")) };
}

function timestamp(value: string) {
  const milliseconds = Date.parse(value);
  const seconds = Math.floor(milliseconds / 1000);
  const fraction = value.split(".")[1]?.slice(0, -1) ?? "";
  return { seconds: BigInt(seconds), nanos: Number(fraction.slice(0, 9).padEnd(9, "0")) };
}

export function toTaskSpec(definition: TaskDefinition): TaskSpec {
  const { schedule, signal } = definition;
  let specSchedule: TaskSpec["schedule"];
  switch (schedule.kind) {
    case "once":
      specSchedule = { kind: schedule.kind, at: timestamp(schedule.at) };
      break;
    case "recurring": {
      const { recurrence } = schedule;
      specSchedule =
        "cron" in recurrence
          ? { kind: schedule.kind, cron: recurrence.cron }
          : {
              kind: schedule.kind,
              at: timestamp(recurrence.at),
              every: duration(recurrence.every),
            };
      break;
    }
    default:
      specSchedule = { kind: schedule.kind };
  }
  return {
    workspaceId: definition.workspaceId,
    argv: definition.argv,
    schedule: specSchedule,
    signalSubscriptionId: signal?.subscriptionId,
    signalPublisher: signal && { subjectId: signal.subjectId, kind: signal.kind },
    runTimeout: duration(definition.runTimeout),
    attemptTimeout: duration(definition.attemptTimeout),
    retryDelay: duration(definition.retryDelay),
    maxFailures: definition.maxFailures,
  };
}
