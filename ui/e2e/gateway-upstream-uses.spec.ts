import type { AgentBoard, ToolBinding } from "@agent-board/sdk";
import { once } from "node:events";
import { createServer, type AddressInfo } from "node:net";
import {
  consolePath,
  expect,
  guest,
  heading,
  link,
  namespace,
  signIn,
  test,
  withConsole,
} from "./console";

const upstream = "trace-peer";
const sibling = "trace-peer-other";
const unused = "trace-unused";
const capability = "trace-echo";
const firstPublication = "trace-publication-a";
const secondPublication = "trace-publication-b";
const legacyPublication = "trace-publication-legacy";
const numberedAliases = Array.from(
  { length: 48 },
  (_, i) => `alias-${String(i + 1).padStart(2, "0")}`,
);
const tailAliases = ["same", "z-01", "z-02", "z-03", "z-04"];

function binding(alias: string, revision: string): ToolBinding {
  return { alias, capabilityId: capability, revision };
}

async function seedTrace(operator: AgentBoard, endpoint: string) {
  const admin = operator.gateway.admin;
  for (const id of [upstream, sibling, unused]) {
    await admin.upstreams.put({ id, endpoint, protocol: "mcp" });
  }
  for (const [revision, upstreamId] of [
    ["", upstream],
    ["r1", upstream],
    ["r2", sibling],
  ]) {
    await admin.capabilities.put({
      id: capability,
      revision,
      permission: "trace-no-invocation-grant",
      protocol: "mcp",
      upstreamId,
      upstreamTool: "same-provider-tool",
      ...(revision
        ? {
            inputSchema: { type: "object" },
            outputSchema: { type: "object" },
          }
        : {}),
    });
  }
  await admin.capabilities.put({
    id: "trace-unpublished",
    revision: "r1",
    permission: "trace-no-invocation-grant",
    protocol: "mcp",
    upstreamId: upstream,
    upstreamTool: "unpublished-provider-tool",
    inputSchema: { type: "object" },
    outputSchema: { type: "object" },
  });
  await admin.virtualServers.create({ id: legacyPublication, tools: [binding("legacy", "")] });
  await admin.virtualServers.create({
    id: firstPublication,
    tools: [...numberedAliases, "same"].map((alias) => binding(alias, "r1")),
  });
  await admin.virtualServers.create({
    id: secondPublication,
    tools: tailAliases.map((alias) => binding(alias, "r1")),
  });
  expect((await admin.capabilities.list()).some(({ id }) => id === capability)).toBe(false);
}

// Observe attempted connections before TLS as well as any request that would
// have completed it. The real SQLite-backed Gateway and its gRPC TLS stay in use.
async function observeUnexpectedConnections<T>(
  exercise: (address: string, count: () => number) => Promise<T>,
) {
  let connections = 0;
  const server = createServer((socket) => {
    connections++;
    socket.destroy();
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    return await exercise(`127.0.0.1:${(server.address() as AddressInfo).port}`, () => connections);
  } finally {
    const closed = once(server, "close");
    server.close();
    await closed;
  }
}

function upstreamURL(base: string, id = upstream) {
  return consolePath(base, "/gateway", { area: "upstreams", upstream: id });
}

test("trace 56 saved Gateway uses across pages and recover exact stale alias links", async ({
  page,
  guestPage,
  operator,
}) => {
  await observeUnexpectedConnections(async (address, count) => {
    const origin = `https://${address}`;
    await seedTrace(operator, origin);
    const snapshot = await operator.gateway.admin.virtualServers.getManaged(secondPublication);
    const paths = {
      [namespace]: {
        [firstPublication]: "/trace/a",
        [secondPublication]: "/trace/b",
        [legacyPublication]: "/trace/legacy",
      },
    };
    await withConsole(
      "execution",
      async (base) => {
        await page.setViewportSize({ width: 1440, height: 900 });
        await signIn(page, base);
        await page.goto(consolePath(base, "/gateway", { area: "upstreams" }));
        await link(page, upstream).click();
        await expect(link(page, "Upstreams")).toBeVisible();
        const uses = page.getByRole("list", { name: "Configured uses" });
        const rows = uses.getByRole("listitem");
        await expect(rows).toHaveCount(50);
        await expect(rows.first()).toContainText("Unversioned");
        await expect(uses.getByRole("link")).toHaveText([
          `${legacyPublication} / legacy`,
          ...[...numberedAliases, "same"].map((alias) => `${firstPublication} / ${alias}`),
        ]);

        const firstSame = link(uses, `${firstPublication} / same`);
        await firstSame.press("Enter");
        await expect(heading(page, firstPublication)).toBeVisible();
        await expect(page.getByRole("textbox", { name: /^Alias\b/ })).toHaveValue("same");
        await page.goBack();
        await expect(firstSame).toBeFocused();

        await link(page, "Next page").click();
        await expect(rows).toHaveCount(6);
        await expect(uses.getByRole("link")).toHaveText(
          tailAliases.map((alias) => `${secondPublication} / ${alias}`),
        );
        await expect(rows.last()).toContainText("trace-unpublished");
        await expect(rows.last()).toContainText("Unpublished");
        await expect(link(page, "Next page")).toHaveCount(0);
        const secondPage = page.url();
        expect(new URL(secondPage).searchParams.get("usesPageToken")).toBeTruthy();
        const secondSame = link(uses, `${secondPublication} / same`);
        const changedURL = new URL((await secondSame.getAttribute("href"))!, base).href;
        const removedURL = new URL(
          (await link(uses, `${secondPublication} / z-01`).getAttribute("href"))!,
          base,
        ).href;
        await secondSame.press("Enter");
        await expect(heading(page, secondPublication)).toBeVisible();
        await expect(page.getByRole("textbox", { name: /^Alias\b/ })).toHaveValue("same");
        await link(page, `Return to uses for ${upstream}`).click();
        await expect(secondSame).toBeFocused();
        expect(new URL(page.url()).searchParams.get("usesPageToken")).toBe(
          new URL(secondPage).searchParams.get("usesPageToken"),
        );
        await page.setViewportSize({ width: 390, height: 844 });
        await expect(secondSame).toBeFocused();
        await expect(secondSame).toBeInViewport();
        const returnedPage = page.url();
        const secondAlias = link(uses, `${secondPublication} / z-02`);
        await secondAlias.press("Enter");
        await expect(heading(page, secondPublication)).toBeVisible();
        await expect(page.getByRole("textbox", { name: /^Alias\b/ })).toHaveValue("z-02");
        await page.goBack();
        await expect(page).toHaveURL(returnedPage);
        await expect(secondAlias).toBeFocused();
        await expect(secondAlias).toBeInViewport();
        await page.reload();
        await expect(secondSame).toBeFocused();
        await expect(rows).toHaveCount(6);
        expect(await operator.gateway.admin.virtualServers.getManaged(secondPublication)).toEqual(
          snapshot,
        );
        expect(count()).toBe(0);

        await operator.gateway.admin.virtualServers.replace(
          {
            ...snapshot.virtualServer,
            tools: snapshot.virtualServer.tools
              .filter(({ alias }) => alias !== "z-01")
              .map((row) => (row.alias === "same" ? binding("same", "r2") : row)),
          },
          snapshot.contentTag,
        );

        const removed = await page.context().newPage();
        await removed.goto(removedURL);
        await expect(heading(removed, "Saved binding no longer exists")).toBeVisible();
        await expect(removed.getByRole("textbox", { name: /^Alias\b/ })).toHaveCount(0);
        await link(removed, `Return to uses for ${upstream}`).click();
        await expect(heading(removed, upstream)).toBeFocused();
        await expect(link(removed, `${secondPublication} / z-01`)).toHaveCount(0);
        await removed.close();

        const changed = await page.context().newPage();
        await changed.goto(changedURL);
        await expect(heading(changed, secondPublication)).toBeVisible();
        await expect(
          changed.getByRole("status").filter({ hasText: "This saved binding changed" }),
        ).toContainText(`${capability} / r2`);
        await expect(changed.getByRole("textbox", { name: /^Alias\b/ })).toHaveValue("same");
        await link(changed, `Return to uses for ${upstream}`).click();
        await expect(heading(changed, upstream)).toBeFocused();
        await expect(link(changed, `${secondPublication} / same`)).toHaveCount(0);
        await changed.goto(upstreamURL(base, sibling));
        await expect(
          changed.getByRole("listitem").filter({ hasText: secondPublication }),
        ).toContainText("r2");
        await expect(link(changed, `${secondPublication} / same`)).toBeVisible();
        await changed.close();

        await page.goto(upstreamURL(base, unused));
        await expect(page.getByText("No configured uses for this upstream.")).toBeVisible();
        await signIn(guestPage, base, guest);
        await guestPage.goto(secondPage);
        await expect(guestPage.getByRole("alert")).toContainText("does not have permission");
        await expect(guestPage.getByRole("list", { name: "Configured uses" })).toHaveCount(0);
        await expect(guestPage.locator('a[data-board-nav="upstreams"]')).toHaveCount(0);
        await guestPage.goto(changedURL);
        await expect(guestPage.getByRole("alert")).toContainText("does not have permission");
        await expect(link(guestPage, `Return to uses for ${upstream}`)).toHaveCount(0);
        expect(count()).toBe(0);
      },
      undefined,
      undefined,
      { mcp: { origin, paths } },
    );
  });
});

test("an unavailable Gateway read does not appear as an unused upstream", async ({ page }) => {
  await observeUnexpectedConnections(async (address, count) => {
    await withConsole(
      "execution",
      async (base) => {
        await signIn(page, base);
        await page.goto(upstreamURL(base));
        await expect(page.getByRole("alert")).toContainText("Gateway did not return a response.");
        await expect(page.getByText("No configured uses for this upstream.")).toHaveCount(0);
        await expect(page.locator('a[data-board-nav="upstreams"]')).toHaveCount(0);
        const beforeRetry = count();
        expect(beforeRetry).toBeGreaterThan(0);
        await page.getByRole("button", { name: "Try again" }).click();
        await expect.poll(count).toBeGreaterThan(beforeRetry);
        await expect(page.getByRole("alert")).toContainText("Gateway did not return a response.");
      },
      undefined,
      undefined,
      { address },
    );
  });
});
