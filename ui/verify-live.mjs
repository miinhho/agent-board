import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { createServer } from "node:net";
import { AgentBoard } from "@agent-board/sdk";
import { chromium } from "playwright";

const env = process.env;
const namespace = "sdk-smoke";
const endpoint = env.AGENT_BOARD_SDK_ENDPOINT;
const inboxEndpoint = env.AGENT_BOARD_SDK_INBOX_ENDPOINT;
const executionEndpoint = env.AGENT_BOARD_SDK_EXECUTION_ENDPOINT ?? endpoint;
const tls = readFileSync(env.AGENT_BOARD_SDK_CA);
const ownerToken = env.AGENT_BOARD_SDK_TOKEN;
const guestToken = env.AGENT_BOARD_VERIFY_GUEST_TOKEN;
const workspace = env.AGENT_BOARD_SDK_WORKSPACE;
const origin = `?namespace=${namespace}`;
const lostImage = "sdk:lost-create-reply";

async function withConsole(executionAddress, exercise) {
  const reservation = createServer().listen(0, "127.0.0.1");
  await once(reservation, "listening");
  const { port } = reservation.address();
  await new Promise((resolve, reject) =>
    reservation.close((err) => (err ? reject(err) : resolve())),
  );
  const server = spawn(process.execPath, [".output/server/index.mjs"], {
    env: {
      ...Object.fromEntries(Object.entries(env).filter(([key]) => !key.startsWith("AGENT_BOARD_"))),
      AGENT_BOARD_ADDRESS: endpoint,
      AGENT_BOARD_EXECUTION_ADDRESS: executionAddress,
      AGENT_BOARD_INBOX_ADDRESS: inboxEndpoint,
      NODE_EXTRA_CA_CERTS: env.AGENT_BOARD_SDK_CA,
      NITRO_HOST: "127.0.0.1",
      NITRO_PORT: String(port),
    },
    stdio: ["ignore", "pipe", "inherit"],
  });
  const stopped = once(server, "exit");
  const url = `http://127.0.0.1:${port}`;
  try {
    const startup = await Promise.race([once(server.stdout, "data"), stopped]);
    assert.match(String(startup[0]), /Listening/);
    return await exercise(url);
  } finally {
    server.kill();
    await stopped;
  }
}

function button(page, name) {
  return page.getByRole("button", { name, exact: true });
}

function link(page, name) {
  return page.getByRole("link", { name, exact: true });
}

function text(page, value) {
  return page.getByText(value, { exact: true });
}

async function login(page, base, token, subject) {
  await page.goto(`${base}/${origin}`);
  await page.getByLabel("User token").fill(token);
  await button(page, "Sign in").press("Enter");
  await text(page, subject).waitFor();
}

async function exerciseExecution(page, client) {
  const task = await client.execution.tasks.create("browser-run-task", {
    workspaceId: workspace,
    argv: ["sdk-cancel"],
    schedule: { kind: "manual" },
  });
  await button(page, "Refresh lists").click();
  await link(page, "sdk-cancel").click();
  const taskURL = page.url();
  assert.equal(new URL(taskURL).searchParams.get("task"), task.id);
  await button(page, "Start Run").press("Enter");
  await button(page, "Cancel Run").waitFor();
  const runURL = page.url();
  const runId = new URL(runURL).searchParams.get("run");
  assert.ok(runId);
  const startWitness = new URL(env.AGENT_BOARD_SDK_COMMAND_STARTED_URL);
  startWitness.searchParams.set("run_id", runId);
  const started = await fetch(startWitness, {
    signal: AbortSignal.timeout(5500),
  });
  assert.equal(started.status, 204, "the browser-started Run must reach the Workspace stream");
  await button(page, "Cancel Run").click();
  await text(
    page,
    "Cancel this Run? Cancellation does not confirm that its remote command stopped.",
  ).waitFor();
  await button(page, "Confirm cancellation").click();
  await text(page, "Cancel response: Canceled.").waitFor();
  const stopWitness = new URL("/__verify/run-stopped", startWitness);
  stopWitness.searchParams.set("run_id", runId);
  const stopped = await fetch(stopWitness, { signal: AbortSignal.timeout(5500) });
  assert.equal(
    stopped.status,
    204,
    "the provider fixture must observe the same command's interrupt and stream disconnection",
  );
  await page.reload();
  await page
    .getByRole("definition")
    .filter({ hasText: /^Canceled$/ })
    .waitFor();
  await page
    .getByRole("definition")
    .filter({ hasText: /^Confirmation pending$/ })
    .waitFor();
  assert.equal(page.url(), runURL);
  await link(page, "Back to Task").click();
  await page.waitForURL(taskURL);
  return task.id;
}

async function exerciseGateway(page, base, client) {
  await link(page, "Gateway").click();
  for (const [tool, outcome, payload] of [
    ["echo", "Tool completed", "console-echo-value"],
    ["fail", "Tool failed", "fixture tool failure"],
  ]) {
    await page.goto(`${base}/gateway${origin}&capability=${tool}&revision=r1`);
    await page.getByRole("heading", { name: tool, exact: true }).waitFor();
    await page.getByRole("textbox", { name: /^Arguments/ }).fill('{"text":"console-echo-value"}');
    await button(page, "Invoke tool").click();
    await text(page, outcome).waitFor();
    await text(page, "Raw result").click();
    assert.match(
      await page.locator('pre[aria-label="Raw result"]').innerText(),
      new RegExp(payload),
    );
  }
  await client.gateway.admin.grants.revoke({
    principalKind: "user",
    subjectId: "sdk-consumer",
    permission: "echo",
  });
  await button(page, "Invoke tool").click();
  await page.getByRole("heading", { name: "Gateway rejected the invocation" }).waitFor();
  assert.equal(await text(page, "Raw result").count(), 0);
  await link(page, "All tool revisions").click();
  assert.equal(new URL(page.url()).searchParams.get("capability"), null);
  await link(page, "Back to Execution").click();
}

async function exerciseInbox(owner, guest, base, operator, consumer) {
  await link(owner, "Inbox").click();
  await text(owner, "Assign a subscription").click();
  const register = owner.getByRole("form", { name: "Register subscription" });
  await register.getByRole("textbox", { name: /^Topic/ }).fill("console-events");
  await register.getByRole("textbox", { name: /^Subscription ID/ }).fill("console-subscription");
  await register.getByRole("textbox", { name: /^Workload ID/ }).fill("sdk-worker");
  await button(register, "Register subscription").click();
  await link(owner, "console-subscription").waitFor();
  await guest.goto(`${base}/inbox${origin}`);
  await guest
    .getByRole("alert")
    .filter({ hasText: "Inbox inspection requires operator access in this namespace." })
    .waitFor();
  await text(guest, "Compose a message").click();
  const publish = guest.getByRole("form", { name: "Publish message" });
  await publish.getByRole("textbox", { name: /^Topic/ }).fill("console-events");
  await publish.getByRole("textbox", { name: /^Message ID/ }).fill("console-message");
  await publish.getByRole("textbox", { name: /^Payload/ }).fill("console inbox payload");
  await button(publish, "Publish message").click();
  await text(guest, "Published message console-message.").waitFor();
  await link(owner, "console-subscription").click();
  const { deliveries } = await operator.inbox.listDeliveries("console-subscription");
  assert.equal(deliveries.length, 1);
  const [{ deliveryId, publisherSubjectId, state }] = deliveries;
  assert.equal(state, "pending");
  assert.equal(publisherSubjectId, "console-guest");
  await link(owner, deliveryId).click();
  const detail = owner.url();
  await owner.reload();
  await text(owner, "console inbox payload").waitFor();
  await link(owner, "Back to deliveries").click();
  await link(owner, deliveryId).click();
  await owner.waitForURL(detail);
  const lease = await consumer.inbox.claim("console-subscription");
  assert.equal(
    lease?.deliveryId,
    deliveryId,
    "browser inspection must not consume the workload delivery",
  );
  await lease.ack();
  await owner.reload();
  await text(owner, "acked").waitFor();
  await link(owner, "Back to Execution").click();
}

async function exerciseSandbox(page, base, client, taskId) {
  await link(page, "Sandbox").click();
  await page.getByRole("heading", { name: "Sandbox inventory" }).waitFor();
  await link(page, workspace).click();
  await link(page, taskId).click();
  await page.waitForURL((url) => url.searchParams.get("task") === taskId);
  await page.goBack();
  await page.getByRole("heading", { name: "Sandbox details" }).waitFor();
  await link(page, taskId).waitFor();
  const known = page.url();
  assert.equal(new URL(known).searchParams.get("workspace"), workspace);
  await page.goto(`${base}/sandbox${origin}&create=true`);
  await page.getByRole("textbox", { name: /^Image/ }).fill(lostImage);
  await page.getByRole("textbox", { name: /^TTL/ }).fill("120");
  await button(page, "Create sandbox").click();
  await button(page, "Retry same create").waitFor();
  await page.reload();
  await button(page, "Retry same create").waitFor();
  assert.equal(await page.getByRole("textbox", { name: /^Image/ }).inputValue(), lostImage);
  assert.equal(await page.getByRole("textbox", { name: /^TTL/ }).inputValue(), "120");
  await button(page, "Retry same create").click();
  await page.getByRole("heading", { name: "Sandbox details" }).waitFor();
  const id = new URL(page.url()).searchParams.get("workspace");
  assert.ok(id && id !== workspace);
  await text(page, "No configured Task references found for this sandbox.").waitFor();
  assert.deepEqual(
    (await client.workspaces.list()).workspaces
      .filter(({ image }) => image === lostImage)
      .map(({ id }) => id),
    [id],
  );
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false);
  const reviewed = page.getByRole("checkbox", { name: "I reviewed the Task references above." });
  await reviewed.check();
  const reference = await client.execution.tasks.create("browser-sandbox-reference", {
    workspaceId: id,
    argv: ["sdk-finish"],
    schedule: { kind: "manual" },
  });
  await button(page, "Delete sandbox").click();
  await text(page, "Task references changed. Review the updated list before deleting.").waitFor();
  await link(page, reference.id).waitFor();
  assert.equal(await reviewed.isChecked(), false);
  assert.equal((await client.workspaces.get(id)).id, id);
  await reviewed.check();
  await button(page, "Delete sandbox").click();
  await text(page, "Delete acknowledged. This does not confirm process exit or cleanup.").waitFor();
  assert.ok(!(await client.workspaces.list()).workspaces.some((item) => item.id === id));
  assert.equal((await client.execution.tasks.get(reference.id)).spec.workspaceId, id);
  return new URL(known).search;
}

const client = new AgentBoard({
  address: endpoint,
  tls,
  token: ownerToken,
  namespace,
  roles: {
    inbox: { address: inboxEndpoint },
    execution: { address: executionEndpoint },
  },
});
const consumer = new AgentBoard({
  address: inboxEndpoint,
  tls,
  namespace,
  token: env.AGENT_BOARD_SDK_WORKLOAD_TOKEN,
});
const browser = await chromium.launch();
try {
  const detail = await withConsole(executionEndpoint, async (base) => {
    const owner = await browser.newPage({ viewport: { width: 390, height: 844 } });
    const guest = await browser.newPage();
    owner.setDefaultTimeout(8000);
    guest.setDefaultTimeout(8000);
    await login(owner, base, ownerToken, "sdk-consumer");
    const taskId = await exerciseExecution(owner, client);
    await exerciseGateway(owner, base, client);
    await login(guest, base, guestToken, "console-guest");
    await exerciseInbox(owner, guest, base, client, consumer);
    const selected = await exerciseSandbox(owner, base, client, taskId);
    const denied = new URL(`${base}/sandbox${selected}`);
    denied.searchParams.set("namespace", "sdk-other");
    await guest.goto(denied.href);
    await guest
      .getByRole("alert")
      .filter({ hasText: /permission|access/ })
      .waitFor();
    assert.equal(await text(guest, workspace).count(), 0);
    await owner.goto(`${base}/${origin}`);
    await button(owner, "Sign out").click();
    await owner.getByLabel("User token").waitFor();
    await owner.goto(`${base}/sandbox${selected}`);
    await link(owner, "Sign in to Agent Board").waitFor();
    await owner.close();
    await guest.close();
    return selected;
  });
  await withConsole(inboxEndpoint, async (base) => {
    const page = await browser.newPage();
    page.setDefaultTimeout(8000);
    await login(page, base, ownerToken, "sdk-consumer");
    await page.goto(`${base}/sandbox${detail}`);
    await page.getByRole("heading", { name: "Sandbox details" }).waitFor();
    await page.getByText(/Task reference scan incomplete\. Delete is blocked\./).waitFor();
    assert.equal(await button(page, "Delete sandbox").isDisabled(), true);
    assert.equal((await client.workspaces.get(workspace)).id, workspace);
    await page.close();
  });
  console.log(
    "Verified Execution cancellation, Gateway tool results, Inbox lease-safe inspection, Sandbox recovery and deletion, namespace denial, and partial Execution failure.",
  );
} finally {
  client.close();
  consumer.close();
  await browser.close();
}
