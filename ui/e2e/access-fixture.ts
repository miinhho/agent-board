import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { connect, createServer, type AddressInfo, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { test as base } from "@playwright/test";
import { fixtureValue } from "./console";

const root = fileURLToPath(new URL("../../", import.meta.url));
const run = promisify(execFile);

async function readyWithin<T>(name: string, read: Promise<T>, exited: Promise<unknown>) {
  const timer = new AbortController();
  try {
    return await Promise.race([
      read,
      exited.then(() => {
        throw new Error(`${name} exited before reporting ready`);
      }),
      delay(10_000, undefined, { signal: timer.signal }).then(() => {
        throw new Error(`${name} did not report ready within 10 seconds`);
      }),
    ]);
  } finally {
    timer.abort();
  }
}

export type AccessFixture = {
  address: string;
  authorityId: string;
  adminToken: string;
  affectedToken: string;
  ca: string;
  url: string;
  control: (command: "stop" | "start") => Promise<void>;
  setWorkbenchAvailable: (available: boolean) => void;
};

async function withWorkbenchLink(
  provide: (address: string, setAvailable: (available: boolean) => void) => Promise<void>,
) {
  const target = new URL(`https://${fixtureValue("AGENT_BOARD_SDK_ENDPOINT")}`);
  let available = true;
  const clients = new Set<Socket>();
  const relay = createServer((client) => {
    if (!available) {
      client.destroy();
      return;
    }
    const upstream = connect(Number(target.port), target.hostname);
    clients.add(client);
    client.on("error", () => upstream.destroy());
    upstream.on("error", () => client.destroy());
    client.on("close", () => {
      clients.delete(client);
      upstream.destroy();
    });
    upstream.on("close", () => client.destroy());
    client.pipe(upstream).pipe(client);
  });
  relay.listen(0, "127.0.0.1");
  await once(relay, "listening");
  try {
    await provide(`localhost:${(relay.address() as AddressInfo).port}`, (next) => {
      available = next;
      if (!next) for (const client of clients) client.destroy();
    });
  } finally {
    for (const client of clients) client.destroy();
    const closed = once(relay, "close");
    relay.close();
    await closed;
  }
}

async function withWebApp(
  ca: string,
  provide: (url: string) => Promise<void>,
  access?: { address: string; authorityId?: string },
  authenticationAddress?: string,
) {
  const domain = fixtureValue("AGENT_BOARD_SDK_ENDPOINT");
  const app = spawn(process.execPath, [".output/server/index.mjs"], {
    cwd: join(root, "ui"),
    env: {
      ...Object.fromEntries(
        Object.entries(process.env).filter(
          ([name]) => !/^(?:AGENT_BOARD_|NITRO_SSL_)|^TEST$/.test(name),
        ),
      ),
      AGENT_BOARD_ADDRESS: authenticationAddress ?? domain,
      AGENT_BOARD_GATEWAY_ADDRESS: domain,
      AGENT_BOARD_EXECUTION_ADDRESS: process.env.AGENT_BOARD_SDK_EXECUTION_ENDPOINT ?? domain,
      AGENT_BOARD_INBOX_ADDRESS: fixtureValue("AGENT_BOARD_SDK_INBOX_ENDPOINT"),
      ...(access && {
        AGENT_BOARD_ACCESS_ADDRESS: `grpcs://${access.address}`,
        AGENT_BOARD_ACCESS_AUTHORITY_ID: access.authorityId,
      }),
      NODE_EXTRA_CA_CERTS: ca,
      NITRO_HOST: "127.0.0.1",
      NITRO_PORT: "0",
    },
    stdio: ["ignore", "pipe", "inherit"],
  });
  const appClosed = once(app, "close");
  const lines = createInterface({ input: app.stdout });
  try {
    const listening = (async () => {
      for await (const line of lines) {
        const url = /Listening on:\s+(http:\/\/127\.0\.0\.1:\d+)/.exec(line)?.[1];
        if (url) return url;
      }
      throw new Error("Agent Board Web UI stopped logging before it listened");
    })();
    const url = await readyWithin("Agent Board Web UI", listening, appClosed);
    app.stdout.resume();
    await provide(url);
  } finally {
    lines.close();
    if (app.exitCode === null && app.signalCode === null) app.kill();
    await appClosed.catch(() => undefined);
  }
}

export const accessBrowser = (receiverPath?: string) =>
  base.extend<
    object,
    {
      accessFixture: AccessFixture;
      unconfiguredURL: string;
      partialAccessURL: string;
    }
  >({
    unconfiguredURL: [
      // oxlint-disable-next-line eslint/no-empty-pattern -- Playwright parses the destructured fixture dependencies.
      async ({}, provide) => withWebApp(fixtureValue("AGENT_BOARD_SDK_CA"), provide),
      { scope: "worker", timeout: 15_000 },
    ],
    partialAccessURL: [
      // oxlint-disable-next-line eslint/no-empty-pattern -- Playwright parses the destructured fixture dependencies.
      async ({}, provide) =>
        withWebApp(fixtureValue("AGENT_BOARD_SDK_CA"), provide, { address: "localhost:1" }),
      { scope: "worker", timeout: 15_000 },
    ],
    accessFixture: [
      // oxlint-disable-next-line eslint/no-empty-pattern -- Playwright parses the destructured fixture dependencies.
      async ({}, provide) => {
        const dir = await mkdtemp(join(tmpdir(), "agent-board-access-ui-"));
        try {
          const executable =
            receiverPath ?? join(dir, process.platform === "win32" ? "access.exe" : "access");
          if (!receiverPath) {
            await run("go", ["build", "-o", executable, "./ui/e2e/accessfixture"], {
              cwd: root,
              timeout: 60_000,
            });
          }
          const authority = spawn(executable, [dir], { stdio: ["pipe", "pipe", "inherit"] });
          const authorityClosed = once(authority, "close");
          const authorityLines = createInterface({ input: authority.stdout });
          const messages = authorityLines[Symbol.asyncIterator]();
          try {
            const ready = await readyWithin("Access fixture", messages.next(), authorityClosed);
            if (!ready || ready.done) throw new Error("Access fixture did not start");
            const fixture: Omit<AccessFixture, "url" | "control" | "setWorkbenchAvailable"> =
              JSON.parse(ready.value);
            const ca = join(dir, "roots.pem");
            const domainRoot = await readFile(fixtureValue("AGENT_BOARD_SDK_CA"), "utf8");
            const accessRoot = await readFile(fixture.ca, "utf8");
            await writeFile(ca, `${domainRoot.trimEnd()}\n${accessRoot}`);
            await withWorkbenchLink((address, setWorkbenchAvailable) =>
              withWebApp(
                ca,
                (url) =>
                  provide({
                    ...fixture,
                    url,
                    setWorkbenchAvailable,
                    async control(command) {
                      authority.stdin.write(`${command}\n`);
                      const response = await messages.next();
                      if (
                        response.done ||
                        response.value !== (command === "stop" ? "stopped" : "started")
                      ) {
                        throw new Error("Access fixture did not acknowledge listener transition");
                      }
                    },
                  }),
                fixture,
                address,
              ),
            );
          } finally {
            authority.stdin.end();
            authorityLines.close();
            if (authority.exitCode === null && authority.signalCode === null) authority.kill();
            await authorityClosed.catch(() => undefined);
          }
        } finally {
          await rm(dir, { recursive: true, force: true });
        }
      },
      { scope: "worker", timeout: 75_000 },
    ],
  });

export const test = accessBrowser();
