import { describe, expect, it } from "vitest";
import { readJsonObject } from "./gateway-input";

describe("tool arguments", () => {
  it("passes structured input without converting strings or discarding nested values", () => {
    expect(readJsonObject('{"items":[{"quantity":1.25,"largeId":"9007199254740993"}]}')).toEqual({
      items: [{ quantity: 1.25, largeId: "9007199254740993" }],
    });
  });

  it.each(['{"items":[9007199254740993]}', '{"items":[1e400]}', '[{"quantity":1}]', "{"])(
    "rejects values that cannot be sent as a lossless argument object: %s",
    (payload) => expect(readJsonObject(payload)).toBeUndefined(),
  );
});
