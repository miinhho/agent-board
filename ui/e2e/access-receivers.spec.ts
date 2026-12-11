import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { AccessAuthority, AgentBoard, RpcStatus } from "@agent-board/sdk";
import {
  AssignmentState,
  ManagementOperation,
  PrincipalKind,
  type ManagementTarget,
} from "@agent-board/sdk/access/v1";
import { expect } from "@playwright/test";
import { splitAccessTest as test } from "./access-fixture";

const alice = { kind: PrincipalKind.PRINCIPAL_KIND_USER, subjectId: "alice" };
const administrator = { kind: PrincipalKind.PRINCIPAL_KIND_USER, subjectId: "admin" };
const redMembership: ManagementTarget = {
  target: { $case: "assignment", value: { principal: alice, namespace: "red" } },
};
const topic = "events";

test.use({ viewport: { width: 390, height: 844 } });

test.afterEach(async ({ page }) => {
  // Playwright's failure snapshot can include a plaintext input even with tracing disabled.
  await page.close();
});

test("confirmed Access changes control fresh requests at split Gateway and Inbox receivers", async ({
  page,
  splitAccess: fixture,
}) => {
  const transport = { tls: await readFile(fixture.ca), timeoutMs: 5_000 };
  const admin = new AccessAuthority({
    ...transport,
    address: fixture.address,
    authorityId: fixture.authorityId,
    token: fixture.adminToken,
    expectedPrincipal: administrator,
  });
  const channels: AgentBoard[] = [];
  function connect(token: string) {
    const forNamespace = (namespace: "red" | "blue") => {
      const client = new AgentBoard({
        ...transport,
        namespace,
        token,
        roles: {
          gateway: { address: fixture.gatewayAddress },
          inbox: { address: fixture.inboxAddress },
        },
      });
      channels.push(client);
      return { client, namespace };
    };
    return { red: forNamespace("red"), blue: forNamespace("blue") };
  }
  type ScopedClient = ReturnType<typeof connect>["red"];
  const original = connect(fixture.affectedToken);
  const witness = connect(fixture.witnessToken);
  const invoke = ({ client }: ScopedClient, marker: string) =>
    client.gateway.tools.call("tools", "echo", { marker });
  const publish = ({ client }: ScopedClient, id: string) =>
    client.inbox.publishWithReceipt(topic, id, Buffer.from(`payload:${id}`));
  const inspect = ({ client }: ScopedClient, id: string) =>
    client.inbox.listPublicationDeliveries(id);

  async function ordinary(scope: ScopedClient, id: string) {
    const before = await fixture.provider();
    await expect(invoke(scope, id)).resolves.toMatchObject({
      isError: false,
      content: [{ type: "text", text: `${scope.namespace}:${id}` }],
    });
    const after = await fixture.provider();
    expect(after.calls).toBe(before.calls + 1);
    expect(after.contacts).toBeGreaterThan(before.contacts);
    await expect(publish(scope, id)).resolves.toEqual({ messageId: id });
    const observer = witness[scope.namespace];
    const page = await inspect(observer, id);
    const subscriptionId = `observe-${scope.namespace}`;
    expect(page).toEqual({
      deliveries: [
        {
          subscriptionId,
          deliveryId: expect.any(String),
          state: "pending",
          subscriptionIdOmitted: false,
        },
      ],
      nextAfterDeliveryId: "",
    });
    const detail = await observer.client.inbox.getDelivery(
      subscriptionId,
      page.deliveries[0].deliveryId,
    );
    expect(detail.delivery).toMatchObject({
      messageId: id,
      publisherSubjectId: "alice",
      publisherKind: "user",
      publisherSubjectIdOmitted: false,
    });
    expect(detail.payloadTruncated).toBe(false);
    expect(Buffer.from(detail.payloadPreview).toString()).toBe(`payload:${id}`);
  }

  async function operator(scope: ScopedClient, knownPublication: string, denial?: RpcStatus) {
    const upstreams = scope.client.gateway.admin.upstreams.list();
    if (denial !== undefined) {
      await expect(upstreams).rejects.toMatchObject({ code: denial });
      await expect(inspect(scope, knownPublication)).rejects.toMatchObject({ code: denial });
    } else {
      await expect(upstreams).resolves.toEqual([
        expect.objectContaining({ id: `mcp-${scope.namespace}` }),
      ]);
      const independent = await inspect(witness[scope.namespace], knownPublication);
      expect(independent.deliveries[0]?.subscriptionId).toBe(`observe-${scope.namespace}`);
      await expect(inspect(scope, knownPublication)).resolves.toEqual(independent);
    }
  }

  async function denied(scope: ScopedClient, id: string, code: RpcStatus) {
    const before = await fixture.provider();
    await expect(invoke(scope, id)).rejects.toMatchObject({ code });
    expect(await fixture.provider()).toEqual(before);
    await expect(publish(scope, id)).rejects.toMatchObject({ code });
    await expect(inspect(witness[scope.namespace], id)).rejects.toMatchObject({
      code: RpcStatus.NOT_FOUND,
    });
  }

  const button = (name: string) => page.getByRole("button", { name, exact: true });
  const dialog = page.getByRole("alertdialog");
  const protectedValues: string[] = [];
  function protect(bearer: string) {
    const digest = createHash("sha256").update(bearer).digest();
    const hex = digest.toString("hex");
    protectedValues.push(
      bearer,
      hex,
      hex.toUpperCase(),
      digest.toString("base64"),
      digest.toString("base64url"),
      JSON.stringify([...digest]),
    );
  }
  for (const bearer of [fixture.adminToken, fixture.affectedToken, fixture.witnessToken])
    protect(bearer);
  function assertSecretFree(name: string, value: unknown) {
    const text =
      typeof value === "string"
        ? value
        : JSON.stringify(value, (_, field: unknown) =>
            typeof field === "bigint" ? String(field) : field,
          );
    expect(
      protectedValues.some((secret) => text.includes(secret)),
      `${name} exposes no bearer or verifier`,
    ).toBe(false);
  }
  async function checkCredentialList() {
    const region = page.getByRole("region", { name: "Credentials", exact: true });
    assertSecretFree(
      "rendered credential list",
      await region.evaluate((element) => element.outerHTML),
    );
  }
  let sequence = 0n;
  async function audit(operation: ManagementOperation, target: ManagementTarget) {
    const record = page.getByText("Audit record", { exact: true });
    await record.press("Enter");
    const details = page.locator("details").filter({ has: record });
    assertSecretFree("rendered audit", await details.evaluate((element) => element.outerHTML));
    const field = (name: string) =>
      details.getByText(name, { exact: true }).locator("xpath=following-sibling::*[1][self::dd]");
    await expect(field("Actor")).toHaveText("Person: admin");
    await expect(field("Actor credential ID")).toHaveText("bootstrap-token");
    await expect(field("Target")).toHaveText(
      target.target?.$case === "assignment" ? "Person: alice in red" : "Person: alice",
    );
    await expect(field("Request ID")).toBeVisible();
    const requestId = await field("Request ID").innerText();
    expect(requestId).toMatch(/^[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}$/i);
    const key = { requestId, operation, target };
    const receipt = await admin.getManagementReceipt({ key });
    const { events } = await admin.listAudit({ afterSequence: sequence, pageSize: 10 });
    assertSecretFree("audit list", events);
    assertSecretFree("audit receipt", receipt);
    expect(events).toHaveLength(1);
    expect(receipt.receipt?.authorityId).toBe(fixture.authorityId);
    const event = events[0];
    expect(event).toMatchObject({
      key,
      actor: administrator,
      actorCredentialId: "bootstrap-token",
    });
    expect(receipt.receipt?.event).toEqual(event);
    expect(event.sequence > sequence).toBe(true);
    sequence = event.sequence;
    const { width, content, scroll } = await page.evaluate(() => ({
      width: window.innerWidth,
      content: document.documentElement.clientWidth,
      scroll: document.documentElement.scrollWidth,
    }));
    expect(width).toBe(390);
    expect(scroll).toBeLessThanOrEqual(content);
    await record.press("Enter");
    await expect(field("Request ID")).toBeHidden();
    return event.result;
  }

  try {
    await expect(admin.getCaller()).resolves.toMatchObject({
      subjectId: administrator.subjectId,
      accessAdmin: true,
      namespaces: [],
    });
    const seedAudit = await admin.listAudit({ afterSequence: 0n, pageSize: 50 });
    assertSecretFree("seed audit list", seedAudit);
    sequence = seedAudit.events.at(-1)!.sequence;
    await test.step("prove both receivers serve the original before any Access edit", async () => {
      await ordinary(original.red, "before-original-red");
      await operator(original.red, "before-original-red");
    });
    const replacement =
      await test.step("issue a replacement by keyboard and confirm it has the original's access", async () => {
        await page.goto(`${fixture.url}/admin/access`);
        await page.getByLabel("Access user token").fill(fixture.adminToken);
        await button("Sign in to Access").press("Enter");
        await expect(page.getByRole("link", { name: "Person: alice", exact: true })).toBeVisible();
        await page.getByRole("textbox", { name: "Exact subject ID", exact: true }).fill("alice");
        await button("Open principal").press("Enter");
        await expect(page.getByRole("heading", { name: "Person: alice" })).toBeFocused();
        await checkCredentialList();
        await page.getByRole("textbox", { name: /^Credential label\b/ }).fill("handover-cli");
        const reveal = page.getByLabel("New bearer credential");
        let replacementToken: string;
        let focused: boolean;
        try {
          try {
            await button("Issue credential").press("Enter");
            replacementToken = await reveal.evaluate((input: HTMLInputElement) => input.value);
            focused = await expect
              .poll(() => reveal.evaluate((input) => document.activeElement === input), {
                timeout: 3_000,
              })
              .toBe(true)
              .then(
                () => true,
                () => false,
              );
          } finally {
            const close = button("Close credential reveal");
            if (await close.count()) await close.press("Enter");
          }
        } catch {
          throw new Error("Could not capture and dismiss the one-time credential reveal");
        }
        await expect.poll(() => reveal.count(), { message: "one-time reveal dismissed" }).toBe(0);
        expect(focused, "one-time reveal receives focus").toBe(true);
        expect(replacementToken.length > 0 && !protectedValues.includes(replacementToken)).toBe(
          true,
        );
        protect(replacementToken);
        await checkCredentialList();
        await expect(page.getByText("Credential issued.", { exact: true })).toBeVisible();
        const issued = await audit(ManagementOperation.MANAGEMENT_OPERATION_ISSUE_CREDENTIAL, {
          target: { $case: "principal", value: alice },
        });
        expect(issued?.credential).toMatchObject({ id: expect.any(String), label: "handover-cli" });
        const scopes = connect(replacementToken);
        await ordinary(scopes.red, "before-replacement-red");
        await operator(scopes.red, "before-replacement-red");
        return { id: issued!.credential!.id, ...scopes };
      });

    await test.step("downgrade red: operator requests stop, ordinary requests still reach each receiver", async () => {
      await button("Downgrade to member in red").press("Enter");
      await dialog.getByRole("button", { name: "Downgrade to member", exact: true }).press("Enter");
      await expect(
        page.getByText("Role downgraded to member in red.", { exact: true }),
      ).toBeVisible();
      await operator(original.red, "before-original-red", RpcStatus.PERMISSION_DENIED);
      await operator(replacement.red, "before-replacement-red", RpcStatus.PERMISSION_DENIED);
      await ordinary(original.red, "member-original-red");
      await ordinary(replacement.red, "member-replacement-red");
      expect(
        await audit(ManagementOperation.MANAGEMENT_OPERATION_SET_ASSIGNMENT, redMembership),
      ).toMatchObject({
        previousAssignment: AssignmentState.ASSIGNMENT_STATE_OPERATOR,
        resultingAssignment: AssignmentState.ASSIGNMENT_STATE_MEMBER,
      });
    });

    await test.step("remove only red: no provider contact or publication; blue still works", async () => {
      await button("Remove membership in red").press("Enter");
      await expect(dialog).toHaveAccessibleDescription(/Person: alice will lose admission to red/);
      await dialog.getByRole("button", { name: "Remove membership", exact: true }).press("Enter");
      await expect(page.getByText("Membership removed in red.", { exact: true })).toBeVisible();
      await denied(original.red, "removed-original-red", RpcStatus.PERMISSION_DENIED);
      await denied(replacement.red, "removed-replacement-red", RpcStatus.PERMISSION_DENIED);
      await ordinary(original.blue, "before-revoke-original-blue");
      await ordinary(replacement.blue, "before-revoke-replacement-blue");
      await operator(original.blue, "before-revoke-original-blue");
      await operator(replacement.blue, "before-revoke-replacement-blue");
      expect(
        await audit(ManagementOperation.MANAGEMENT_OPERATION_REMOVE_ASSIGNMENT, redMembership),
      ).toMatchObject({
        previousAssignment: AssignmentState.ASSIGNMENT_STATE_MEMBER,
        resultingAssignment: AssignmentState.ASSIGNMENT_STATE_UNASSIGNED,
      });
    });

    await test.step("revoke the named original only: it stops dispatching while the replacement still works", async () => {
      await button(`Revoke credential incident-cli (${fixture.affectedId})`).press("Enter");
      await expect(dialog).toHaveAccessibleDescription(
        `Revoke credential ${fixture.affectedId} for Person: alice across all namespaces. Other credentials are unchanged. Already admitted work may continue.`,
      );
      await dialog.getByRole("button", { name: "Revoke credential", exact: true }).press("Enter");
      await expect(page.getByText("Credential revoked.", { exact: true })).toBeVisible();
      await denied(original.blue, "revoked-original-blue", RpcStatus.UNAUTHENTICATED);
      await operator(original.blue, "before-revoke-original-blue", RpcStatus.UNAUTHENTICATED);
      await ordinary(replacement.blue, "after-revoke-replacement-blue");
      await operator(replacement.blue, "after-revoke-replacement-blue");
      expect(
        await audit(ManagementOperation.MANAGEMENT_OPERATION_REVOKE_CREDENTIAL, {
          target: {
            $case: "credential",
            value: { principal: alice, credentialId: fixture.affectedId },
          },
        }),
      ).toMatchObject({ credential: { id: fixture.affectedId, revokedAt: expect.any(Object) } });
      const { credentials } = await admin.getPrincipal({
        principal: alice,
        afterNamespace: "",
        afterCredentialId: "",
        assignmentPageSize: 10,
        credentialPageSize: 10,
      });
      assertSecretFree("listed credential metadata", credentials);
      await checkCredentialList();
      expect(credentials).toHaveLength(2);
      expect(credentials.find(({ id }) => id === fixture.affectedId)).toMatchObject({
        label: "incident-cli",
        revokedAt: expect.any(Object),
      });
      expect(credentials.find(({ id }) => id === replacement.id)).toMatchObject({
        label: "handover-cli",
        revokedAt: undefined,
      });
    });

    await test.step("only Access exits: healthy receivers fail closed and the directory reports unavailable", async () => {
      await page.getByRole("link", { name: "Back to people and workloads" }).press("Enter");
      const directoryEntry = page.getByRole("link", { name: "Person: alice", exact: true });
      await expect(directoryEntry).toBeVisible();
      const before = await fixture.provider();
      await fixture.stopAccess();
      await expect(invoke(replacement.blue, "access-outage-blue")).rejects.toMatchObject({
        code: RpcStatus.UNAVAILABLE,
        details: "Access admission unavailable",
      });
      await expect(publish(replacement.blue, "access-outage-blue")).rejects.toMatchObject({
        code: RpcStatus.UNAVAILABLE,
        details: "Inbox Access authority unavailable",
      });
      expect(await fixture.provider()).toEqual(before);
      await page.reload();
      await expect(page.getByRole("alert")).toHaveText(
        "Access is unavailable. Retry without signing in again.",
      );
      await expect(directoryEntry).toHaveCount(0);
      await expect(page.getByText("No principals on this page.", { exact: true })).toHaveCount(0);
      await expect(page.getByRole("form", { name: "Sign in to Access" })).toHaveCount(0);
    });
  } finally {
    for (const channel of channels) channel.close();
    admin.close();
  }
});
