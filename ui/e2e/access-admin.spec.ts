import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { AccessAuthority, RpcStatus } from "@agent-board/sdk";
import { ManagementOperation, NamespaceRole, PrincipalKind } from "@agent-board/sdk/access/v1";
import { expect, type BrowserContext, type Page, type Request, type Route } from "@playwright/test";
import { accessBrowser, test } from "./access-fixture";
import { consolePath, expectAccount, owner, signIn as signInWorkbench } from "./console";

async function forwardWithCurrentCookies(route: Route, context: BrowserContext) {
  const request = route.request();
  const currentCookies = await context.cookies(request.url());
  const response = await context.request.post(request.url(), {
    headers: {
      ...request.headers(),
      cookie: currentCookies.map(({ name, value }) => `${name}=${value}`).join("; "),
    },
    data: request.postData() ?? undefined,
  });
  await route.fulfill({ response });
}

const alice = { kind: PrincipalKind.PRINCIPAL_KIND_USER, subjectId: "alice" };
const reviewer = { kind: PrincipalKind.PRINCIPAL_KIND_USER, subjectId: "access-reviewer" };
const member = NamespaceRole.NAMESPACE_ROLE_MEMBER;
const operator = NamespaceRole.NAMESPACE_ROLE_OPERATOR;
const person = "/admin/access?kind=user&subject=alice";
const workload = "/admin/access?kind=workload&subject=alice";
const aliceDetail = {
  principal: alice,
  afterNamespace: "",
  afterCredentialId: "",
  assignmentPageSize: 25,
  credentialPageSize: 25,
};

test.use({
  viewport: { width: 390, height: 844 },
  launchOptions: { ignoreDefaultArgs: ["--hide-scrollbars"] },
});

async function signInAccess(page: Page, url: string, token: string) {
  await page.goto(url);
  await page.getByLabel("Access user token").fill(token);
  await page.getByRole("button", { name: "Sign in to Access", exact: true }).press("Enter");
  await expect(page.getByLabel("Access user token")).toHaveCount(0);
}

function signOutAccess(page: Page) {
  return page.getByRole("button", { name: "Sign out of Access", exact: true }).click();
}

async function expectNarrowViewport(page: Page) {
  const { width, contentWidth, scrollWidth } = await page.evaluate(() => ({
    width: window.innerWidth,
    contentWidth: document.documentElement.clientWidth,
    scrollWidth: document.documentElement.scrollWidth,
  }));
  expect(width).toBe(390);
  expect(scrollWidth).toBeLessThanOrEqual(contentWidth);
  return contentWidth;
}

test("namespace-free admin settles exact membership and credential changes", async ({
  page,
  browser,
  accessFixture: fixture,
}) => {
  const endpoint = {
    address: fixture.address,
    authorityId: fixture.authorityId,
    tls: readFileSync(fixture.ca),
    timeoutMs: 3000,
  };
  const admin = new AccessAuthority({
    ...endpoint,
    token: fixture.adminToken,
    expectedPrincipal: reviewer,
  });
  const affected = new AccessAuthority({ ...endpoint, token: fixture.affectedToken });
  try {
    expect(await admin.getCaller()).toMatchObject({
      subjectId: "access-reviewer",
      accessAdmin: true,
      namespaces: [],
    });
    expect((await affected.getCaller()).admissions).toEqual([
      { namespace: "blue", role: operator },
      { namespace: "red", role: operator },
    ]);
    await signInWorkbench(page, fixture.url);
    const workbenchURL = consolePath(fixture.url, "/");
    await signInAccess(page, fixture.url + workload, fixture.adminToken);
    await page.goBack();
    await expect(page).toHaveURL(workbenchURL);
    await expectAccount(page, owner);
    await page.goForward();
    await expect(page.getByRole("heading", { name: "Workload: alice" })).toBeVisible();
    await expect(page.getByText("No credentials on this page.")).toBeVisible();
    await page.getByRole("link", { name: "Back to people and workloads" }).press("Enter");
    await expect(page.getByRole("link", { name: "Workload: alice" })).toBeFocused();
    await expectNarrowViewport(page);
    await page.getByRole("textbox", { name: "Exact subject ID", exact: true }).fill("alice");
    await page.getByRole("button", { name: "Open principal", exact: true }).press("Enter");
    await expect(page.getByRole("heading", { name: "Person: alice" })).toBeFocused();
    await expect(page.getByRole("heading", { name: "incident-cli" })).toBeVisible();

    const downgrade = page.getByRole("button", { name: "Downgrade to member in red", exact: true });
    const dialog = page.getByRole("alertdialog");
    await downgrade.press("Enter");
    await expect(dialog.getByRole("button", { name: "Cancel" })).toBeFocused();
    await expect(dialog).toHaveAccessibleDescription(/Person: alice will remain a member of red/);
    await page.keyboard.press("Escape");
    await expect(downgrade).toBeFocused();

    const hold = new AbortController();
    const isDowngrade = (request: Request) =>
      request.method() === "POST" && !!request.postData()?.includes('"set-member"');
    async function forwardStaleMutation(route: Route) {
      if (!isDowngrade(route.request())) return route.fallback();
      if (!hold.signal.aborted) await once(hold.signal, "abort");
      await forwardWithCurrentCookies(route, page.context());
    }
    await page.route("**/_serverFn/**", forwardStaleMutation);
    const sibling = await page.context().newPage();
    try {
      const auditQuery = { afterSequence: 0n, pageSize: 50 };
      const beforeStale = await admin.listAudit(auditQuery);
      const posted = page.waitForRequest(isDowngrade);
      await downgrade.press("Enter");
      await dialog.getByRole("button", { name: "Downgrade to member", exact: true }).press("Enter");
      const request = await posted;
      await sibling.goto(fixture.url + person);
      const leaveAccess = sibling.getByRole("button", { name: "Sign out of Access", exact: true });
      await expect(leaveAccess).toBeEnabled();
      await Promise.all([
        sibling.waitForResponse(
          (reply) => reply.request().method() === "POST" && reply.url().includes("/_serverFn/"),
        ),
        leaveAccess.press("Enter"),
      ]);
      await expect(sibling.getByRole("form", { name: "Sign in to Access" })).toBeVisible();
      await sibling.goto(workbenchURL);
      await expectAccount(sibling, owner);
      await signInAccess(sibling, fixture.url + person, fixture.adminToken);
      await expect(sibling.getByRole("heading", { name: "Person: alice" })).toBeVisible();

      const completed = request.response();
      hold.abort();
      expect((await completed)?.ok()).toBe(true);
      await expect(downgrade).toBeEnabled();
      expect((await affected.getCaller()).admissions).toContainEqual({
        namespace: "red",
        role: operator,
      });
      expect(await admin.listAudit(auditQuery)).toEqual(beforeStale);
    } finally {
      hold.abort();
      await page.unroute("**/_serverFn/**", forwardStaleMutation);
      await sibling.close();
    }

    // Another request removes the assignment after this page loaded. Downgrading
    // the stale row must not recreate membership.
    await admin.removeAssignment({ requestId: randomUUID(), principal: alice, namespace: "red" });
    await downgrade.press("Enter");
    await dialog.getByRole("button", { name: "Downgrade to member", exact: true }).press("Enter");
    await expect(page.getByRole("alert")).toContainText("The assignment changed");
    await expect(page.getByRole("heading", { name: "red", exact: true })).toHaveCount(0);
    expect((await affected.getCaller()).admissions).toEqual([
      { namespace: "blue", role: operator },
    ]);

    await admin.setAssignment({
      requestId: randomUUID(),
      principal: alice,
      namespace: "red",
      role: operator,
    });
    await page.reload();
    let writes = 0;
    await page.route("**/_serverFn/**", async (route) => {
      const request = route.request();
      if (request.method() !== "POST" || !request.postData()?.includes('"set-member"'))
        return route.continue();
      writes++;
      if (writes > 1) return route.continue();
      // The browser loses only its response; the production server sent a real RPC.
      await route.fetch();
      await route.abort("failed");
    });
    await downgrade.press("Enter");
    await dialog.getByRole("button", { name: "Downgrade to member", exact: true }).press("Enter");
    await expect(page.getByRole("alert")).toContainText("Outcome unknown");
    expect((await affected.getCaller()).admissions).toEqual([
      { namespace: "blue", role: operator },
      { namespace: "red", role: member },
    ]);
    const { events } = await admin.listAudit({ afterSequence: 0n, pageSize: 50 });
    const confirmed = events.filter(
      ({ key, result }) =>
        key?.operation === ManagementOperation.MANAGEMENT_OPERATION_SET_ASSIGNMENT &&
        key.target?.target?.$case === "assignment" &&
        key.target.target.value.namespace === "red" &&
        result?.assignmentRole === member,
    );
    expect(confirmed).toHaveLength(1);
    const incidentId = confirmed[0].key!.requestId;
    await page.getByRole("button", { name: "Check outcome", exact: true }).press("Enter");
    await expect(page.getByText("Role downgraded to member in red.")).toBeVisible();
    await page.getByText("Audit record", { exact: true }).press("Enter");
    await expect(page.getByText(incidentId, { exact: true })).toBeVisible();
    expect(writes).toBe(1);

    const removeRed = page.getByRole("button", { name: "Remove membership in red", exact: true });
    await expect(removeRed).toBeEnabled();
    await removeRed.press("Enter");
    await expect(dialog).toHaveAccessibleDescription(/Person: alice will lose admission to red/);
    await dialog.getByRole("button", { name: "Remove membership", exact: true }).press("Enter");
    await expect(page.getByText("Membership removed in red.")).toBeVisible();
    expect((await affected.getCaller()).admissions).toEqual([
      { namespace: "blue", role: operator },
    ]);
    const removal = (await admin.listAudit({ afterSequence: confirmed[0].sequence, pageSize: 10 }))
      .events;
    expect(removal).toHaveLength(1);
    expect(removal[0].key).toMatchObject({
      operation: ManagementOperation.MANAGEMENT_OPERATION_REMOVE_ASSIGNMENT,
      target: { target: { $case: "assignment", value: { principal: alice, namespace: "red" } } },
    });
    await expect(page.getByRole("heading", { name: "Person: alice" })).toBeFocused();

    await page.getByRole("textbox", { name: /^Credential label\b/ }).fill("handover-cli");
    await page.getByRole("button", { name: "Issue credential", exact: true }).press("Enter");
    const reveal = page.getByLabel("New bearer credential");
    await expect(reveal).toBeFocused();
    const issuedToken = await reveal.inputValue();
    const issued = new AccessAuthority({ ...endpoint, token: issuedToken });
    const issuedSession = await browser.newPage();
    try {
      expect((await issued.getCaller()).admissions).toEqual([
        { namespace: "blue", role: operator },
      ]);
      await signInAccess(issuedSession, fixture.url + person, issuedToken);
      await expect(issuedSession.getByRole("alert")).toHaveText(
        "This account cannot administer Access.",
      );
      await page
        .getByRole("button", { name: "Close credential reveal", exact: true })
        .press("Enter");
      await expect(reveal).toHaveCount(0);
      const { credentials } = await admin.getPrincipal(aliceDetail);
      const credential = credentials.find(({ label }) => label === "handover-cli");
      if (!credential) throw new Error("Access did not return the newly issued credential");
      await page
        .getByRole("button", {
          name: `Revoke credential handover-cli (${credential.id})`,
          exact: true,
        })
        .press("Enter");
      await expect(dialog).toHaveAccessibleDescription(
        `Revoke credential ${credential.id} for Person: alice across all namespaces. Other credentials are unchanged. Already admitted work may continue.`,
      );
      await dialog.getByRole("button", { name: "Revoke credential", exact: true }).press("Enter");
      await expect(page.getByText("Credential revoked.", { exact: true })).toBeVisible();
      await expect(issued.getCaller()).rejects.toMatchObject({ code: RpcStatus.UNAUTHENTICATED });
      await issuedSession.reload();
      await expect(issuedSession.getByRole("form", { name: "Sign in to Access" })).toBeVisible();
      expect((await affected.getCaller()).admissions).toEqual([
        { namespace: "blue", role: operator },
      ]);
      const later = (await admin.listAudit({ afterSequence: removal[0].sequence, pageSize: 10 }))
        .events;
      expect(later.map(({ key }) => key?.operation)).toEqual([
        ManagementOperation.MANAGEMENT_OPERATION_ISSUE_CREDENTIAL,
        ManagementOperation.MANAGEMENT_OPERATION_REVOKE_CREDENTIAL,
      ]);
      const revoked = await admin.getManagementReceipt({ key: later[1].key });
      const event = revoked.receipt?.event;
      expect(event).toMatchObject({
        actorCredentialId: "fixture-admin-token",
        key: {
          target: {
            target: {
              $case: "credential",
              value: { principal: alice, credentialId: credential.id },
            },
          },
        },
        result: { credential: { id: credential.id, revokedAt: expect.any(Object) } },
      });
      if (!event?.key || !event.occurredAt)
        throw new Error("Access did not return the audit timestamp");
      const recordedAt = new Date(
        Number(event.occurredAt.seconds) * 1000 + event.occurredAt.nanos / 1_000_000,
      ).toISOString();
      const audit = page
        .locator("details")
        .filter({ has: page.getByText("Audit record", { exact: true }) });
      await audit.locator("summary").press("Enter");
      const contentWidth = await expectNarrowViewport(page);
      let previousBottom = -Infinity;
      for (const [name, exactValue] of [
        ["Actor credential ID", "fixture-admin-token"],
        ["Target credential ID", credential.id],
        ["Request ID", event.key.requestId],
        ["Recorded at", recordedAt],
      ]) {
        const label = audit.getByText(name, { exact: true });
        const value = label.locator("xpath=following-sibling::*[1][self::dd]");
        await expect(label).toBeVisible();
        await expect(value).toBeVisible();
        await expect(value).toHaveText(exactValue);
        const labelBox = await label.boundingBox();
        const valueBox = await value.boundingBox();
        if (!labelBox || !valueBox) throw new Error(`Missing rendered audit field: ${name}`);
        expect(labelBox.y).toBeGreaterThanOrEqual(previousBottom);
        expect(valueBox.y).toBeGreaterThanOrEqual(labelBox.y + labelBox.height);
        expect(valueBox.x + valueBox.width).toBeLessThanOrEqual(contentWidth);
        previousBottom = valueBox.y + valueBox.height;
      }
    } finally {
      issued.close();
      await issuedSession.close();
    }

    await page.route("**/_serverFn/**", async (route) => {
      const request = route.request();
      if (request.method() !== "POST" || !request.postData()?.includes('"lost-handoff"'))
        return route.fallback();
      await route.fetch();
      await route.abort("failed");
    });
    await page.getByRole("textbox", { name: /^Credential label\b/ }).fill("lost-handoff");
    await page.getByRole("button", { name: "Issue credential", exact: true }).press("Enter");
    await expect(page.getByRole("alert")).toContainText("Outcome unknown");
    await page.getByRole("button", { name: "Check outcome", exact: true }).press("Enter");
    await expect(page.getByRole("alert")).toContainText("The credential value was not received");
    await expect(reveal).toHaveCount(0);
    const orphan = (await admin.getPrincipal(aliceDetail)).credentials.find(
      ({ label }) => label === "lost-handoff",
    );
    if (!orphan) throw new Error("Access did not preserve the orphaned issuance metadata");
    const revokeOrphan = page.getByRole("button", {
      name: "Revoke credential whose value was lost",
      exact: true,
    });
    await expect(revokeOrphan).toBeEnabled();
    await revokeOrphan.press("Enter");
    await expect(dialog).toHaveAccessibleDescription(new RegExp(orphan.id));
    await dialog.getByRole("button", { name: "Revoke credential", exact: true }).press("Enter");
    await expect(page.getByText("Credential revoked.", { exact: true })).toBeVisible();
    const updated = (await admin.getPrincipal(aliceDetail)).credentials.find(
      ({ id }) => id === orphan.id,
    );
    expect(updated?.revokedAt).toBeDefined();
    await expectNarrowViewport(page);

    await fixture.control("stop");
    try {
      await expect(admin.getCaller()).rejects.toMatchObject({ code: RpcStatus.UNAVAILABLE });
      await page.reload();
      await expect(page.getByRole("alert")).toContainText("Access is unavailable");
      await expect(page.getByRole("heading", { name: "incident-cli" })).toHaveCount(0);
      await expect(page.getByRole("form", { name: "Sign in to Access" })).toHaveCount(0);
    } finally {
      await fixture.control("start");
    }
    await page.getByRole("button", { name: "Try again", exact: true }).press("Enter");
    await expect(page.getByRole("heading", { name: "Person: alice" })).toBeVisible();
  } finally {
    admin.close();
    affected.close();
  }
});

test("direct Access distinguishes a denied operator from unconfigured administration", async ({
  page,
  accessFixture: fixture,
  unconfiguredURL,
}) => {
  const operatorClient = new AccessAuthority({
    address: fixture.address,
    authorityId: fixture.authorityId,
    token: fixture.affectedToken,
    tls: readFileSync(fixture.ca),
    expectedPrincipal: alice,
    timeoutMs: 3000,
  });
  try {
    expect((await operatorClient.getCaller()).admissions).toContainEqual({
      namespace: "blue",
      role: operator,
    });
    await expect(operatorClient.getPrincipal(aliceDetail)).rejects.toMatchObject({
      code: RpcStatus.PERMISSION_DENIED,
    });
  } finally {
    operatorClient.close();
  }
  await signInAccess(page, fixture.url + person, fixture.affectedToken);
  await expect(page.getByRole("alert")).toHaveText("This account cannot administer Access.");
  await expect(page.getByRole("heading", { name: "Person: alice" })).toHaveCount(0);
  await expect(page.getByRole("heading", { name: "incident-cli" })).toHaveCount(0);
  await expect(page.getByRole("button", { name: /Remove membership/ })).toHaveCount(0);
  await signOutAccess(page);
  await expect(page.getByLabel("Access user token")).toBeVisible();

  await signInWorkbench(page, unconfiguredURL);
  await page.goto(unconfiguredURL + person);
  await expect(page.getByRole("alert")).toHaveText("Access administration is not configured.");
  await expect(page.getByRole("form", { name: "Sign in to Access" })).toHaveCount(0);
  await expect(page.getByRole("heading", { name: "Person: alice" })).toHaveCount(0);
  await page.goBack();
  await expect(page).toHaveURL(consolePath(unconfiguredURL, "/"));
  await expectAccount(page, owner);
});

test("a held Access sign-out request cannot revoke a replacement session", async ({
  page,
  context,
  accessFixture: fixture,
}) => {
  const url = fixture.url + person;
  await signInWorkbench(page, fixture.url);
  await signInAccess(page, url, fixture.adminToken);
  const hold = new AbortController();
  const posted = page.waitForRequest(
    (request) => request.method() === "POST" && request.url().includes("/_serverFn/"),
  );
  await page.route("**/_serverFn/**", async (route) => {
    const request = route.request();
    if (request.method() !== "POST") return route.fallback();
    if (!hold.signal.aborted) await once(hold.signal, "abort");
    await forwardWithCurrentCookies(route, context);
  });
  const replacement = await context.newPage();
  try {
    await signOutAccess(page);
    const request = await posted;
    await replacement.goto(url);
    await signOutAccess(replacement);
    await expect(replacement.getByLabel("Access user token")).toBeVisible();
    await signInAccess(replacement, url, fixture.adminToken);
    await expect(
      replacement.getByRole("heading", { name: "Person: alice", exact: true }),
    ).toBeVisible();

    const completed = request.response();
    hold.abort();
    expect((await completed)?.ok()).toBe(true);
    await replacement.reload();
    await expect(
      replacement.getByRole("heading", { name: "Person: alice", exact: true }),
    ).toBeVisible();
    await replacement.goto(consolePath(fixture.url, "/"));
    await expectAccount(replacement, owner);
  } finally {
    hold.abort();
    await replacement.close();
  }
});

test("a late Access sign-out reply leaves the replacement signed in and the old session revoked", async ({
  page,
  browser,
  context,
  accessFixture: fixture,
}) => {
  const url = fixture.url + person;
  await signInWorkbench(page, fixture.url);
  await signInAccess(page, url, fixture.adminToken);
  const replay = await browser.newContext({ storageState: await context.storageState() });
  const hold = new AbortController();
  const replied = new AbortController();
  const serverReply = once(replied.signal, "abort");
  const posted = page.waitForRequest(
    (request) => request.method() === "POST" && request.url().includes("/_serverFn/"),
  );
  const replacement = await context.newPage();
  try {
    const oldSession = await replay.newPage();
    const protectedHeading = (tab: Page) =>
      tab.getByRole("heading", { name: "Person: alice", exact: true });
    await oldSession.goto(url);
    await expect(protectedHeading(oldSession)).toBeVisible();
    await page.route("**/_serverFn/**", async (route) => {
      if (route.request().method() !== "POST") return route.fallback();
      const response = await route.fetch();
      replied.abort(response.ok());
      if (!hold.signal.aborted) await once(hold.signal, "abort");
      await route.fulfill({ response });
    });
    await signOutAccess(page);
    const request = await posted;
    await serverReply;
    expect(replied.signal.reason).toBe(true);
    await oldSession.reload();
    await expect(oldSession.getByLabel("Access user token")).toBeVisible();
    await expect(protectedHeading(oldSession)).toHaveCount(0);
    await signInAccess(replacement, url, fixture.adminToken);
    await expect(protectedHeading(replacement)).toBeVisible();

    const completed = request.response();
    hold.abort();
    expect((await completed)?.ok()).toBe(true);
    await replacement.reload();
    await expect(protectedHeading(replacement)).toBeVisible();
    await replacement.goto(consolePath(fixture.url, "/"));
    await expectAccount(replacement, owner);
  } finally {
    hold.abort();
    await replacement.close();
    await replay.close();
  }
});

// Supply the same fixture command built with the original #176 receiver and Go
// bindings. The fixture starts its real TLS management service and SQLite store.
const priorReceiver = process.env.AGENT_BOARD_TEST_LEGACY_ACCESS_RECEIVER;
if (priorReceiver) {
  accessBrowser(priorReceiver)(
    "older Access authority cannot downgrade with an unconditional fallback",
    async ({ page, accessFixture: fixture }) => {
      const endpoint = {
        address: fixture.address,
        authorityId: fixture.authorityId,
        tls: readFileSync(fixture.ca),
        timeoutMs: 3000,
      };
      const admin = new AccessAuthority({
        ...endpoint,
        token: fixture.adminToken,
        expectedPrincipal: reviewer,
      });
      const affected = new AccessAuthority({ ...endpoint, token: fixture.affectedToken });
      try {
        const auditQuery = { afterSequence: 0n, pageSize: 50 };
        const before = await admin.listAudit(auditQuery);
        await signInAccess(page, fixture.url + person, fixture.adminToken);
        await page
          .getByRole("button", { name: "Downgrade to member in red", exact: true })
          .press("Enter");
        await page
          .getByRole("alertdialog")
          .getByRole("button", { name: "Downgrade to member", exact: true })
          .press("Enter");
        await expect(page.getByRole("alert")).toContainText(
          "This Access authority cannot safely downgrade",
        );
        expect((await affected.getCaller()).admissions).toEqual([
          { namespace: "blue", role: operator },
          { namespace: "red", role: operator },
        ]);
        expect(await admin.listAudit(auditQuery)).toEqual(before);
      } finally {
        admin.close();
        affected.close();
      }
    },
  );
}
