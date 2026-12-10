import { describe, expect, it, vi } from "vitest";
import type { ApiResult } from "../../server/session.server";
import { createStartIntents, type StartRequest } from "./start-intents";

const scope = { subject: "operator", namespace: "reports", taskId: "daily" };
type StartReply = ApiResult<{ id: string }>;

describe("Start recovery", () => {
  it("keeps receipts private to the router, subject, namespace, and Task until dismissed", async () => {
    const write = vi.fn<(request: StartRequest) => Promise<StartReply>>();
    write.mockResolvedValueOnce({ ok: true, value: { id: "first" } });
    write.mockResolvedValueOnce({ ok: true, value: { id: "second" } });
    const intents = createStartIntents(write);

    await intents.start(scope, "first input");
    expect(intents.get(scope)).toEqual({ state: "started", runId: "first" });
    expect(intents.get({ ...scope, subject: "another subject" })).toBeUndefined();
    expect(intents.get({ ...scope, namespace: "another namespace" })).toBeUndefined();
    expect(intents.get({ ...scope, taskId: "another Task" })).toBeUndefined();
    expect(createStartIntents(write).get(scope)).toBeUndefined();
    await intents.start(scope, "second input");
    expect(write).toHaveBeenCalledTimes(1);

    intents.clearReceipt(scope);
    await intents.start(scope, "second input");
    const [[first], [second]] = write.mock.calls;
    expect(second.input).toBe("second input");
    expect(second.operationId).not.toBe(first.operationId);
    expect(intents.get(scope)).toEqual({ state: "started", runId: "second" });
  });

  it("retains the exact request after a lost reply even if replay is rejected", async () => {
    const write = vi.fn<(request: StartRequest) => Promise<StartReply>>();
    write.mockRejectedValueOnce(new Error("reply lost"));
    write.mockResolvedValueOnce({ ok: false, reason: "denied" });
    write.mockResolvedValueOnce({ ok: true, value: { id: "original" } });
    const intents = createStartIntents(write);

    await intents.start(scope, "original input");
    await intents.start(scope, "replacement input");
    const [[request]] = write.mock.calls;
    expect(request.input).toBe("original input");
    expect(intents.get(scope)).toEqual({ state: "uncertain", intent: request, reason: "denied" });
    await intents.start(scope, "different again");
    expect(write.mock.calls).toEqual([[request], [request], [request]]);
    expect(intents.get(scope)).toEqual({ state: "started", runId: "original" });
  });

  it("does not let a late reply recreate or replace an intent after session reset", async () => {
    let finishOld!: (reply: StartReply) => void;
    const oldReply = new Promise<StartReply>((resolve) => {
      finishOld = resolve;
    });
    const anotherTask = { ...scope, taskId: "weekly" };
    const write = vi.fn<(request: StartRequest) => Promise<StartReply>>();
    write.mockReturnValueOnce(oldReply);
    write.mockReturnValueOnce(oldReply);
    write.mockResolvedValueOnce({ ok: true, value: { id: "current" } });
    const intents = createStartIntents(write);

    const oldStart = intents.start(scope, "old input");
    await intents.start(scope, "double submit");
    expect(write).toHaveBeenCalledTimes(1);
    const oldOtherStart = intents.start(anotherTask, "other input");
    intents.clear();
    expect(intents.get(scope)).toBeUndefined();
    await intents.start(scope, "current input");
    finishOld({ ok: true, value: { id: "old" } });
    await expect(oldStart).resolves.toBeUndefined();
    await expect(oldOtherStart).resolves.toBeUndefined();
    expect(intents.get(anotherTask)).toBeUndefined();
    expect(intents.get(scope)).toEqual({ state: "started", runId: "current" });
  });
});
