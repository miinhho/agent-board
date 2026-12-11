import { EventEmitter, once } from "node:events";
import type { Page, Request } from "@playwright/test";
import {
  button,
  consolePath,
  expect,
  fixtureValue,
  heading,
  link,
  namespace,
  signIn,
  text,
} from "./console";
import { test, withSelectedInbox } from "./selected-inbox-fixture";
import type { InboxEvent } from "./selected-inbox-fixture";

const serverFunctions = "**/_serverFn/**";
const scope = { namespace: "selected" };

async function enterToken(page: Page, url: string, token: string) {
  await page.goto(new URL("/", url).href);
  await page.getByLabel("User token").fill(token);
  await button(page, "Sign in").press("Enter");
}

async function registration(page: Page, url: string) {
  await page.goto(consolePath(url, "/inbox", scope));
  const subscriptions = page.getByRole("region", { name: "Subscriptions", exact: true });
  await text(subscriptions, "Assign a subscription").press("Enter");
  const form = subscriptions.getByRole("form", { name: "Register subscription" });
  const workload = form.getByRole("combobox", { name: "Workload", exact: true });
  await expect(workload.getByRole("option")).toHaveCount(51);
  await expect(workload).toHaveValue("");
  return { form, workload, subscriptions };
}

function isMethod(event: InboxEvent, method: string, credential = "operator-first") {
  return event.method.endsWith(`/${method}`) && event.credential === credential;
}

function firstContinuation(events: InboxEvent[]) {
  const next = events.find(
    (event) =>
      event.ok && isMethod(event, "ListSubscriptionWorkloads") && event.detail === undefined,
  )?.next;
  if (!next) throw new Error("the first selected Inbox page did not return a continuation");
  return next;
}

function knownSignIn(request: Request, token: string) {
  return (
    request.method() === "POST" &&
    request.url().includes("/_serverFn/") &&
    Boolean(request.postData()?.includes(JSON.stringify(token)))
  );
}

async function holdSelectedReply(page: Page, matches: (body: string) => boolean, wanted: string) {
  const barrier = new EventEmitter();
  const reached = once(barrier, "fetched");
  const released = once(barrier, "release");
  let captured = false;
  await page.route(serverFunctions, async (route) => {
    const body = route.request().postData();
    if (captured || !body || !matches(body)) return route.continue();
    captured = true;
    const response = await route.fetch();
    const reply = await response.text();
    const received = response.ok() && reply.includes(wanted);
    barrier.emit("fetched", received);
    if (received) await released;
    return route.fulfill({ response });
  });
  return { reached, release: () => barrier.emit("release") };
}

async function replaceCredential(page: Page, original: Request, before: string, after: string) {
  const headers = original.headers();
  delete headers["content-length"];
  delete headers.cookie;
  // Use the real sign-in handler with the shared cookie jar, without a tab notification.
  const replacement = await page.context().request.post(original.url(), {
    headers,
    data: original.postData()!.replace(JSON.stringify(before), JSON.stringify(after)),
  });
  expect(replacement.ok()).toBe(true);
}

for (const topology of ["joined", "split"] as const) {
  test(`${topology} TLS Inbox: choose an exact workload, open its receipt, and refuse admission after Access stops`, async ({
    page,
    selectedInboxBinary,
  }) => {
    await withSelectedInbox(selectedInboxBinary, topology, (fixture) =>
      fixture.withApp({ selected: true }, async (url) => {
        await page.setViewportSize({ width: 390, height: 844 });
        await enterToken(page, url, fixture.receiver.operator);
        await expect(button(page, "Account")).toBeVisible();
        const { form, workload, subscriptions } = await registration(page, url);
        const origin = page.url();
        const register = button(form, "Register subscription");
        const next = button(form, "Next page");
        const continuation = firstContinuation(await fixture.events());
        await expect(register).toBeDisabled();
        await expect(form.getByRole("textbox", { name: /Workload ID/ })).toHaveCount(0);
        await form.getByRole("textbox", { name: /^Topic/ }).fill("inbox.fixture");
        await form.getByRole("textbox", { name: /^Subscription ID/ }).fill("saved-selected");
        await next.press("Enter");
        await expect(workload.getByRole("option")).toHaveCount(5);
        await expect(next).toBeFocused();
        await expect(page).toHaveURL(origin);
        await expect(workload.locator('option[value="workload-disabled"]')).toHaveCount(0);
        await expect(workload.locator('option[value="workload-foreign"]')).toHaveCount(0);
        const fullIds = text(form, "Show full workload IDs on this page");
        await fullIds.press("Enter");
        await expect(text(form, fixture.receiver.workload)).toBeVisible();
        await fullIds.press("Enter");
        await workload.press("End");
        await expect(workload).toHaveValue(fixture.receiver.workload);
        const exactChoice = form.getByText(/^Selected workload:/);
        await expect(exactChoice).toBeVisible();
        await expect(exactChoice).toContainText(fixture.receiver.workload);
        await page.setViewportSize({ width: 920, height: 750 });
        await expect(workload).toHaveValue(fixture.receiver.workload);
        await expect(workload).toBeFocused();
        await page.setViewportSize({ width: 390, height: 844 });
        expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(
          390,
        );
        const attempts: string[] = [];
        const savedId = "saved-selected";
        let committedReply = false;
        await page.route(serverFunctions, async (route) => {
          const body = route.request().postData();
          if (!body?.includes('"register"') || !body.includes(JSON.stringify(savedId))) {
            return route.continue();
          }
          attempts.push(body);
          if (attempts.length !== 1) return route.continue();
          const response = await route.fetch();
          committedReply = response.ok() && (await response.text()).includes(savedId);
          return route.abort("failed");
        });
        await register.press("Enter");
        const retry = button(form, "Retry same registration");
        await expect(retry).toBeEnabled();
        expect(committedReply).toBe(true);
        expect(attempts).toHaveLength(1);
        expect(await fixture.subscriptions()).toEqual({ [savedId]: fixture.receiver.workload });
        const readsBeforeFocus = (await fixture.events()).filter(
          (event) => event.ok && isMethod(event, "GetCaller"),
        ).length;
        await page.evaluate(() => window.dispatchEvent(new Event("focus")));
        await expect
          .poll(
            async () =>
              (await fixture.events()).filter((event) => event.ok && isMethod(event, "GetCaller"))
                .length,
          )
          .toBeGreaterThan(readsBeforeFocus);
        await expect(retry).toBeEnabled();
        await fixture.changeAssignment("revoke");
        await retry.press("Enter");
        await expect(form.getByRole("alert")).toHaveText("Registration is no longer allowed.");
        await expect(link(form, "Open saved subscription")).toHaveCount(0);
        expect(await fixture.subscriptions()).toEqual({ [savedId]: fixture.receiver.workload });
        await fixture.changeAssignment("restore");
        await button(form, "Reload workloads").press("Enter");
        await expect(workload.getByRole("option")).toHaveCount(51);
        await next.press("Enter");
        await expect(workload.getByRole("option")).toHaveCount(5);
        await workload.press("End");
        await expect(workload).toHaveValue(fixture.receiver.workload);
        await register.press("Enter");
        const receipt = link(form, "Open saved subscription");
        await expect(receipt).toBeVisible();
        expect(attempts).toEqual([attempts[0], attempts[0], attempts[0]]);
        await page.unrouteAll({ behavior: "wait" });
        await receipt.press("Enter");
        await expect(
          subscriptions
            .getByRole("form", { name: "Filter subscriptions" })
            .getByRole("textbox", { name: /^Subscription ID/ }),
        ).toHaveValue(savedId);
        await expect
          .poll(async () =>
            (await fixture.events()).some(
              (event) => event.ok && isMethod(event, "SearchSubscriptions"),
            ),
          )
          .toBe(true);
        const table = subscriptions.getByRole("table", { name: "Inbox subscriptions" });
        const saved = link(table, "saved-selected");
        await expect(table.getByRole("row")).toHaveCount(2);
        await expect(saved).toBeVisible();
        await saved.press("Enter");
        await expect(heading(page, "Deliveries")).toBeVisible();
        expect(await fixture.subscriptions()).toEqual({
          "saved-selected": fixture.receiver.workload,
        });
        const journey = await fixture.events();
        for (const method of [
          "GetCaller",
          "ListSubscriptions",
          "RegisterSubscription",
          "SearchSubscriptions",
          "ListDeliveries",
        ])
          expect(
            journey.some((event) => event.ok && isMethod(event, method)),
            method,
          ).toBe(true);
        expect(
          journey
            .filter((event) => isMethod(event, "ListSubscriptionWorkloads"))
            .map((event) => event.detail),
        ).toEqual([undefined, continuation, undefined, continuation]);
        expect(
          journey.find((event) => event.ok && isMethod(event, "RegisterSubscription"))?.detail,
        ).toBe(fixture.receiver.workload);
        expect(
          journey
            .filter((event) => isMethod(event, "RegisterSubscription"))
            .map((event) => event.ok),
        ).toEqual([true, false, true]);

        const blocked = await registration(page, url);
        await blocked.form.getByRole("textbox", { name: /^Topic/ }).fill("inbox.fixture");
        await blocked.form.getByRole("textbox", { name: /^Subscription ID/ }).fill("not-committed");
        await blocked.workload.press("ArrowDown");
        const start = (await fixture.events()).length;
        await fixture.holdRegistration();
        await button(blocked.form, "Register subscription").press("Enter");
        await expect
          .poll(async () =>
            (await fixture.events())
              .slice(start)
              .some(
                (event) =>
                  event.phase === "register-admission" && isMethod(event, "RegisterSubscription"),
              ),
          )
          .toBe(true);
        await fixture.accessOutage();
        await expect(button(blocked.form, "Retry same registration")).toBeVisible();
        const outage = (await fixture.events()).slice(start);
        const admittedCaller = outage.findIndex(
          (event) => event.ok && isMethod(event, "GetCaller"),
        );
        const reached = outage.findIndex(
          (event) =>
            event.phase === "register-admission" && isMethod(event, "RegisterSubscription"),
        );
        expect(admittedCaller).toBeGreaterThanOrEqual(0);
        expect(reached).toBeGreaterThan(admittedCaller);
        expect(
          outage
            .slice(reached + 1)
            .some((event) => !event.ok && isMethod(event, "RegisterSubscription")),
        ).toBe(true);
        expect(await fixture.subscriptions()).toEqual({
          "saved-selected": fixture.receiver.workload,
        });
        expect(fixture.legacyConnections()).toEqual({ rpc: 0, mcp: 0, a2a: 0 });
      }),
    );
  });

  test(`${topology} TLS Inbox: discard a held page on cookie replacement and reauthorize cached options on return`, async ({
    page,
    selectedInboxBinary,
  }) => {
    await withSelectedInbox(selectedInboxBinary, topology, (fixture) =>
      fixture.withApp({ selected: true }, async (url) => {
        await page.setViewportSize({ width: 390, height: 844 });
        const sent = page.waitForRequest((request) =>
          knownSignIn(request, fixture.receiver.operator),
        );
        await enterToken(page, url, fixture.receiver.operator);
        const original = await sent;
        await expect(button(page, "Account")).toBeVisible();
        const { form, workload } = await registration(page, url);
        const continuation = firstContinuation(await fixture.events());
        const held = await holdSelectedReply(
          page,
          (body) => body.includes(JSON.stringify(continuation)),
          fixture.receiver.workload,
        );
        await button(form, "Next page").press("Enter");
        try {
          expect(await held.reached).toEqual([true]);
          await replaceCredential(
            page,
            original,
            fixture.receiver.operator,
            fixture.receiver.replacement,
          );
          const before = (await fixture.events()).filter(
            (event) => event.ok && isMethod(event, "GetCaller", "operator-replacement"),
          ).length;
          expect(before).toBe(1);
          held.release();
          await expect
            .poll(
              async () =>
                (await fixture.events()).filter(
                  (event) => event.ok && isMethod(event, "GetCaller", "operator-replacement"),
                ).length,
            )
            .toBeGreaterThan(before);
          await expect(workload).toHaveCount(0);
          await expect(button(page, "Retry same registration")).toHaveCount(0);
          expect(await fixture.subscriptions()).toEqual({});
          const replacement = await registration(page, url);
          expect(
            (await fixture.events()).some(
              (event) =>
                event.ok && isMethod(event, "ListSubscriptionWorkloads", "operator-replacement"),
            ),
          ).toBe(true);
          const register = button(replacement.form, "Register subscription");
          await replacement.form.getByRole("textbox", { name: /^Topic/ }).fill("downgrade.topic");
          await replacement.form
            .getByRole("textbox", { name: /^Subscription ID/ })
            .fill("downgrade-subscription");
          await replacement.workload.press("ArrowDown");
          await expect(replacement.workload).toHaveValue("workload-000");
          await expect(register).toBeEnabled();
          const beforeDowngrade = (await fixture.events()).length;
          await fixture.downgradeOperator();
          await page.evaluate(() => window.dispatchEvent(new Event("focus")));
          await expect(replacement.form.getByRole("alert")).toHaveText(
            "This account cannot choose workloads in this namespace.",
          );
          await expect(register).toBeDisabled();
          await expect(replacement.workload).toHaveValue("");
          await expect(replacement.workload.getByRole("option")).toHaveCount(1);
          const downgrade = (await fixture.events()).slice(beforeDowngrade);
          expect(
            downgrade.some(
              (event) => event.ok && isMethod(event, "GetCaller", "operator-replacement"),
            ),
          ).toBe(true);
          expect(
            downgrade.some(
              (event) =>
                !event.ok &&
                event.scope === scope.namespace &&
                isMethod(event, "ListSubscriptionWorkloads", "operator-replacement"),
            ),
          ).toBe(true);
          expect(
            downgrade.some((event) =>
              isMethod(event, "RegisterSubscription", "operator-replacement"),
            ),
          ).toBe(false);
          expect(await fixture.subscriptions()).toEqual({});
        } finally {
          held.release();
          await page.unrouteAll({ behavior: "wait" });
        }
      }),
    );
  });
}

test("selected Inbox does not adopt publication writes or verification replies after cookie replacement", async ({
  page,
  selectedInboxBinary,
}) => {
  await withSelectedInbox(selectedInboxBinary, "joined", (fixture) =>
    fixture.withApp({ selected: true }, async (url) => {
      const sent = page.waitForRequest((request) =>
        knownSignIn(request, fixture.receiver.operator),
      );
      await enterToken(page, url, fixture.receiver.operator);
      const original = await sent;
      await expect(button(page, "Account")).toBeVisible();
      const phases = [
        {
          marker: '"publish"',
          credential: "operator-first",
          nextCredential: "operator-replacement",
          next: fixture.receiver.replacement,
        },
        {
          marker: '"publicationId"',
          credential: "operator-replacement",
          nextCredential: "operator-first",
          next: fixture.receiver.operator,
        },
      ] as const;
      for (const [index, phase] of phases.entries()) {
        await page.goto(consolePath(url, "/inbox", scope));
        const publishing = page.getByRole("region", { name: "Publishing", exact: true });
        await text(publishing, "Compose a message").press("Enter");
        const form = publishing.getByRole("form", { name: "Publish message" });
        const messageId = `held-publication-${index}`;
        await form.getByRole("textbox", { name: /^Topic/ }).fill("held.topic");
        await form.getByRole("textbox", { name: /^Message ID/ }).fill(messageId);
        await form.getByRole("textbox", { name: /^Payload/ }).fill("held payload");
        const accepted = text(publishing, `Publication accepted: ${messageId}.`);
        const held = await holdSelectedReply(
          page,
          (body) => body.includes(phase.marker) && body.includes(JSON.stringify(messageId)),
          messageId,
        );
        try {
          await button(form, "Publish message").press("Enter");
          expect(await held.reached).toEqual([true]);
          if (index === 0) await expect(accepted).toHaveCount(0);
          else await expect(accepted).toBeVisible();
          await replaceCredential(page, original, fixture.receiver.operator, phase.next);
          const count = (events: InboxEvent[]) =>
            events.filter((event) => event.ok && isMethod(event, "GetCaller", phase.nextCredential))
              .length;
          const before = count(await fixture.events());
          held.release();
          await expect.poll(async () => count(await fixture.events())).toBeGreaterThan(before);
          await expect(form).toHaveCount(0);
          await expect(accepted).toHaveCount(0);
          const events = await fixture.events();
          expect(
            events.filter((event) => event.ok && isMethod(event, "Publish", phase.credential)),
          ).toHaveLength(1);
          expect(
            events.filter(
              (event) => event.ok && isMethod(event, "ListPublicationDeliveries", phase.credential),
            ),
          ).toHaveLength(index);
        } finally {
          held.release();
          await page.unrouteAll({ behavior: "wait" });
        }
      }
    }),
  );
});

for (const topology of ["joined", "split"] as const) {
  test(`${topology} TLS Inbox: denies neighboring gRPC and direct HTTP actions before credential dispatch`, async ({
    page,
    selectedInboxBinary,
  }) => {
    await withSelectedInbox(selectedInboxBinary, topology, async (fixture) => {
      const publication = "console-mcp-legacy";
      const mcp = { area: "mcp", publication };
      const a2a = { area: "a2a" };
      const grants = {
        area: "grants",
        grantSource: JSON.stringify({
          kind: "a2a",
          path: "/__verify/grants-route",
          capability: "console-a2a",
        }),
      };
      const argumentsText = "positive transport control";
      const invocation = await fixture.withApp({ selected: false }, async (url) => {
        await signIn(page, url);
        await page.goto(consolePath(url, "/gateway", a2a));
        await expect(link(page, "/__verify/agent")).toBeVisible();
        await page.goto(consolePath(url, "/gateway", grants));
        await expect(text(page, "fixture-live-a2a")).toBeVisible();
        await page.goto(consolePath(url, "/gateway", mcp));
        await link(page, "replaceable-echo").click();
        await page
          .getByRole("textbox", { name: /^Arguments/ })
          .fill(JSON.stringify({ text: argumentsText }));
        const sent = page.waitForRequest(
          (request) =>
            request.method() === "POST" &&
            request.url().includes("/_serverFn/") &&
            Boolean(request.postData()?.includes(argumentsText)),
        );
        await button(page, "Invoke tool").press("Enter");
        await expect(page.getByRole("region", { name: "Invocation result" })).toContainText(
          "Tool completed",
        );
        return sent;
      });
      const positive = fixture.legacyConnections();
      expect(positive.rpc).toBeGreaterThan(0);
      expect(positive.mcp).toBeGreaterThan(0);
      expect(positive.a2a).toBeGreaterThan(0);
      await fixture.withApp({ selected: true }, async (url) => {
        const legacyToken = fixtureValue("AGENT_BOARD_SDK_TOKEN");
        await enterToken(page, url, legacyToken);
        await expect(text(page, "Enter a valid user token.")).toBeVisible();
        await enterToken(page, url, fixture.receiver.operator);
        await expect(button(page, "Account")).toBeVisible();
        for (const path of ["/", "/sandbox", "/gateway"] as const) {
          await page.goto(consolePath(url, path, scope));
          await expect(
            page
              .getByRole("alert")
              .filter({ hasText: /not have permission|not allowed|denied/i })
              .first(),
          ).toBeVisible();
        }
        await page.goto(consolePath(url, "/gateway", { ...scope, ...a2a }));
        await expect(page.getByRole("alert")).toHaveText("Route inspection denied.");
        await page.goto(consolePath(url, "/gateway", { ...scope, ...grants }));
        await expect(page.getByRole("alert")).toHaveText(
          "This account does not have permission for this request.",
        );
        // Invoke through the actual built handler even though the gRPC guard hides the live tool form.
        const request = new URL(invocation.url());
        const response = await page.evaluate(
          async ({ path, body, contentType }) => {
            const reply = await fetch(path, {
              method: "POST",
              headers: { "content-type": contentType, "x-tsr-serverfn": "true" },
              body,
            });
            return { status: reply.status, body: await reply.text() };
          },
          {
            path: request.pathname,
            body: invocation
              .postData()!
              .replace(JSON.stringify(namespace), JSON.stringify(scope.namespace)),
            contentType: invocation.headers()["content-type"],
          },
        );
        expect(response.status).toBe(200);
        expect(response.body).toContain('"denied"');
        expect(fixture.legacyConnections()).toEqual(positive);
      });
      for (const incorrect of [
        { authorityId: "wrong-authority" },
        { trustReceiver: false },
      ] as const) {
        await fixture.withApp({ selected: true, ...incorrect }, async (url) => {
          await enterToken(page, url, fixture.receiver.operator);
          await expect(text(page, "Sign-in is unavailable. Try again.")).toBeVisible();
          expect(fixture.legacyConnections()).toEqual(positive);
        });
      }
    });
  });
}
