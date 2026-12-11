/* oxlint-disable eslint/no-empty-pattern -- Playwright requires object destructuring for fixture dependencies. */
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import type { IncomingMessage } from "node:http";
import { request } from "node:https";
import { readFileSync } from "node:fs";
import { connect, createServer, type AddressInfo, type Socket } from "node:net";
import { createInterface } from "node:readline";
import { setTimeout } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { AgentBoard, getCaller } from "@agent-board/sdk";
import { expect, test as base, type Locator, type Page } from "@playwright/test";

export { expect };
export const namespace = "sdk-smoke";
export const foreignNamespace = "sdk-other";
export const signOutOriginNamespace = "sdk-signout-origin";
export const owner = "sdk-consumer";
export const guest = "console-guest";
export const fixtureImage = "sdk:fixture";

export function fixtureValue(name: string) {
  const value = process.env[name];
  if (!value) throw new Error(`Missing ${name}; run the console tests with npm run test:e2e.`);
  return value;
}

function addresses() {
  const primary = fixtureValue("AGENT_BOARD_SDK_ENDPOINT");
  return {
    primary,
    inbox: fixtureValue("AGENT_BOARD_SDK_INBOX_ENDPOINT"),
    execution: process.env.AGENT_BOARD_SDK_EXECUTION_ENDPOINT ?? primary,
  };
}

function sdk(role: "operator" | "workload") {
  const { primary, inbox, execution } = addresses();
  return new AgentBoard({
    address: primary,
    roles: { inbox: { address: inbox }, execution: { address: execution } },
    tls: readFileSync(fixtureValue("AGENT_BOARD_SDK_CA")),
    token: fixtureValue(
      role === "operator" ? "AGENT_BOARD_SDK_TOKEN" : "AGENT_BOARD_SDK_WORKLOAD_TOKEN",
    ),
    namespace,
  });
}

type Use<T> = (value: T) => Promise<void>;

async function listeningURL(lines: AsyncIterable<string>) {
  for await (const line of lines) {
    const match = line.match(/Listening on:\s+(http:\/\/127\.0\.0\.1:\d+)/);
    if (match) return match[1];
  }
  throw new Error("Production console stopped writing before listening");
}

export async function withConsole(
  route: "execution" | "inbox" | "inbox-unavailable",
  provide: Use<string>,
  workspaceAddress?: string,
  authenticationAddress?: string,
  gateway?: {
    address?: string;
    mcp?: { origin: string; paths: Record<string, Record<string, string>> };
  },
) {
  const roles = addresses();
  const server = spawn(process.execPath, [".output/server/index.mjs"], {
    cwd: fileURLToPath(new URL("../", import.meta.url)),
    env: {
      ...Object.fromEntries(
        Object.entries(process.env).filter(
          ([key]) => !/^(?:AGENT_BOARD_|NITRO_SSL_)|^TEST$/.test(key),
        ),
      ),
      AGENT_BOARD_ADDRESS: authenticationAddress ?? roles.primary,
      AGENT_BOARD_GATEWAY_ADDRESS:
        gateway?.address ?? (authenticationAddress ? roles.primary : undefined),
      AGENT_BOARD_EXECUTION_ADDRESS: route === "inbox" ? roles.inbox : roles.execution,
      AGENT_BOARD_INBOX_ADDRESS:
        route === "inbox-unavailable"
          ? new URL(fixtureValue("AGENT_BOARD_SDK_COMMAND_STARTED_URL")).host
          : roles.inbox,
      AGENT_BOARD_WORKSPACE_ADDRESS: workspaceAddress,
      AGENT_BOARD_MCP_ORIGIN: gateway?.mcp?.origin ?? fixtureValue("AGENT_BOARD_VERIFY_MCP_ORIGIN"),
      AGENT_BOARD_MCP_PATHS: gateway?.mcp
        ? JSON.stringify(gateway.mcp.paths)
        : fixtureValue("AGENT_BOARD_VERIFY_MCP_PATHS"),
      AGENT_BOARD_A2A_ORIGIN: fixtureValue("AGENT_BOARD_VERIFY_A2A_ORIGIN"),
      AGENT_BOARD_A2A_INDEX_PATH: fixtureValue("AGENT_BOARD_VERIFY_A2A_INDEX_PATH"),
      NODE_EXTRA_CA_CERTS: fixtureValue("AGENT_BOARD_SDK_CA"),
      NITRO_HOST: "127.0.0.1",
      NITRO_PORT: "0",
    },
    stdio: ["ignore", "pipe", "inherit"],
  });
  const closed = once(server, "close");
  const lines = createInterface({ input: server.stdout });
  const startup = new AbortController();
  try {
    const url = await Promise.race([
      listeningURL(lines),
      closed.then(([code]) => {
        throw new Error(`Production console exited before listening (${code})`);
      }),
      setTimeout(10_000, undefined, { signal: startup.signal }).then(() => {
        throw new Error("Production console did not listen within 10 seconds");
      }),
    ]);
    startup.abort();
    server.stdout.resume();
    await provide(url);
  } finally {
    startup.abort();
    lines.close();
    if (server.exitCode === null && server.signalCode === null) server.kill();
    await closed.catch(() => undefined); // Spawn errors are reported by the startup race.
  }
}

type ChangingAdmissionConsole = {
  url: string;
  admittedCaller: () => Promise<{ subjectId: string; namespaces: string[] }>;
  removeOriginAdmission: () => void;
};

async function withChangingAdmission(provide: Use<ChangingAdmissionConsole>) {
  const { primary, inbox } = addresses();
  let endpoint = primary;
  const connections = new Set<Socket>();
  const relay = createServer((client) => {
    const target = new URL(`https://${endpoint}`);
    const upstream = connect(Number(target.port), "127.0.0.1");
    connections.add(client);
    client.on("error", () => upstream.destroy());
    upstream.on("error", () => client.destroy());
    client.on("close", () => {
      connections.delete(client);
      upstream.destroy();
    });
    upstream.on("close", () => client.destroy());
    client.pipe(upstream).pipe(client);
  });
  relay.listen(0, "127.0.0.1");
  await once(relay, "listening");
  const { port } = relay.address() as AddressInfo;
  const address = `localhost:${port}`;
  const credentials = {
    address,
    token: fixtureValue("AGENT_BOARD_SDK_TOKEN"),
    tls: readFileSync(fixtureValue("AGENT_BOARD_SDK_CA")),
  };
  try {
    await withConsole(
      "execution",
      (url) =>
        provide({
          url,
          admittedCaller: () => getCaller(credentials),
          removeOriginAdmission() {
            endpoint = inbox;
            for (const client of connections) client.destroy();
          },
        }),
      undefined,
      address,
    );
  } finally {
    for (const client of connections) client.destroy();
    const closed = once(relay, "close");
    relay.close();
    await closed;
  }
}

export const test = base.extend<
  {
    operator: AgentBoard;
    workload: AgentBoard;
    guestPage: Page;
    degradedURL: string;
    inboxUnavailableURL: string;
    changingAdmissionConsole: ChangingAdmissionConsole;
  },
  { consoleURL: string }
>({
  consoleURL: [
    async ({}, provide) => withConsole("execution", provide),
    { scope: "worker", timeout: 15_000 },
  ],
  degradedURL: async ({}, provide) => withConsole("inbox", provide),
  inboxUnavailableURL: async ({}, provide) => withConsole("inbox-unavailable", provide),
  changingAdmissionConsole: async ({}, provide) => withChangingAdmission(provide),
  operator: async ({}, provide) => {
    const client = sdk("operator");
    try {
      await provide(client);
    } finally {
      client.close();
    }
  },
  workload: async ({}, provide) => {
    const client = sdk("workload");
    try {
      await provide(client);
    } finally {
      client.close();
    }
  },
  guestPage: async ({ browser }, provide) => {
    const page = await browser.newPage();
    try {
      await provide(page);
    } finally {
      await page.close();
    }
  },
});

export function unique(prefix: string) {
  return `${prefix}-${randomUUID()}`;
}

export function consolePath(base: string, path: string, params?: Record<string, string>) {
  const url = new URL(path, base);
  url.search = new URLSearchParams({ namespace, ...params }).toString();
  return url.href;
}

export function button(scope: Page | Locator, name: string) {
  return scope.getByRole("button", { name, exact: true });
}

export function link(scope: Page | Locator, name: string) {
  return scope.getByRole("link", { name, exact: true });
}

export function heading(scope: Page | Locator, name: string) {
  return scope.getByRole("heading", { name, exact: true });
}

export function text(scope: Page | Locator, value: string) {
  return scope.getByText(value, { exact: true });
}

export async function expectAccount(page: Page, subject: string) {
  const trigger = button(page, "Account");
  const account = page.getByRole("dialog", { name: "Account", exact: true });
  await trigger.press("Enter");
  await expect(text(account, subject)).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(account).toBeHidden();
  await expect(trigger).toBeFocused();
}

export async function signOut(page: Page) {
  const account = page.getByRole("dialog", { name: "Account", exact: true });
  if (!(await account.isVisible())) await button(page, "Account").click();
  await button(account, "Sign out").click();
}

export async function gatewayWorkspace(page: Page, label: string) {
  const destination = link(page, label);
  if (!(await destination.isVisible())) await button(page, "Gateway").click();
  return destination;
}

export async function signIn(page: Page, base: string, subject = owner) {
  await page.goto(consolePath(base, "/"));
  await page
    .getByLabel("User token")
    .fill(
      fixtureValue(subject === guest ? "AGENT_BOARD_VERIFY_GUEST_TOKEN" : "AGENT_BOARD_SDK_TOKEN"),
    );
  await button(page, "Sign in").press("Enter");
  await expectAccount(page, subject);
}

export function providerWitness(path: string, query?: Record<string, string>, init?: RequestInit) {
  const url = new URL(`/__verify/${path}`, fixtureValue("AGENT_BOARD_SDK_COMMAND_STARTED_URL"));
  url.search = new URLSearchParams(query).toString();
  return fetch(url, { ...init, signal: AbortSignal.timeout(5_500) });
}

type A2AFixtureMode =
  | "initial"
  | "cross"
  | "cross-read"
  | "replacement"
  | "malformed-reply"
  | "unavailable";

export async function a2aFixture(mode?: A2AFixtureMode): Promise<Record<string, number>> {
  const origin = fixtureValue("AGENT_BOARD_VERIFY_A2A_ORIGIN");
  const path = mode ? "/__verify/a2a-mode" : "/__verify/a2a-counts";
  const body = mode ? JSON.stringify(mode) : undefined;
  const req = request(new URL(path, origin), {
    ca: readFileSync(fixtureValue("AGENT_BOARD_SDK_CA")),
    method: mode ? "POST" : "GET",
    headers: body
      ? { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(body) }
      : {},
    timeout: 4000,
  });
  const response = once(req, "response") as Promise<[IncomingMessage]>;
  req.on("timeout", () => req.destroy(new Error("A2A fixture did not answer")));
  req.end(body);
  const [res] = await response;
  expect(res.statusCode).toBe(200);
  const chunks: Buffer[] = [];
  for await (const chunk of res) chunks.push(Buffer.from(chunk));
  return JSON.parse(Buffer.concat(chunks).toString());
}
