import { describe, expect, it } from "vitest";
import type { Schema } from "../src/api/workspace";
import { modelFailureMessage } from "../src/features/mfi-drafter/modelFailure";

describe("actionable model failure messages", () => {
  it.each([
    ["authorization", "credentials"],
    ["model_unavailable", "model access"],
    ["quota", "operation has stopped"],
    ["request_rejected", "recorded diagnosis"],
    ["timeout", "uncertain"],
    ["transport", "new attempt"],
    ["invalid_response", "unreadable response"],
    ["configuration", "restart"],
  ])("explains %s without raw provider data", (category, expected) => {
    const operation = {
      failure_diagnostic: { category },
    } as Schema["Operation"];
    expect(modelFailureMessage(operation)).toContain(expected);
  });
  it("preserves legacy failures and unrelated validation messages", () => {
    expect(
      modelFailureMessage({
        failure_class: "model_quota_exceeded",
      } as Schema["Operation"]),
    ).toContain("quota");
    expect(modelFailureMessage(null)).toBe("");
  });
});
