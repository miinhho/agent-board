import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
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
  receivers?: { gateway: string; inbox: string },
) {
  const domain = receivers?.gateway ?? fixtureValue("AGENT_BOARD_SDK_ENDPOINT");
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
      AGENT_BOARD_EXECUTION_ADDRESS:
        (receivers ? undefined : process.env.AGENT_BOARD_SDK_EXECUTION_ENDPOINT) ?? domain,
      AGENT_BOARD_INBOX_ADDRESS: receivers?.inbox ?? fixtureValue("AGENT_BOARD_SDK_INBOX_ENDPOINT"),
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

type AccessReady = Pick<
  AccessFixture,
  "address" | "authorityId" | "adminToken" | "affectedToken" | "ca"
> & {
  affectedId: string;
  witnessToken: string;
  gatewayDecisionAddress: string;
  inboxDecisionAddress: string;
};

type ReceiverReady = { pid: number; address: string };
const receiverRoles = ["access", "gateway", "inbox", "provider"] as const;
type ReceiverRole = (typeof receiverRoles)[number];

type SplitReceiverInfo = Omit<AccessReady, "gatewayDecisionAddress" | "inboxDecisionAddress"> & {
  gatewayAddress: string;
  inboxAddress: string;
};

type ProviderCounts = { contacts: number; calls: number };
type SplitAccessFixture = SplitReceiverInfo & {
  url: string;
  provider: () => Promise<ProviderCounts>;
  stopAccess: () => Promise<void>;
};

function splitReceiver<T extends ReceiverReady>(
  executable: string,
  dir: string,
  role: ReceiverRole,
  setup?: Record<string, string>,
) {
  const child = spawn(executable, ["-test.run=^TestAccessBrowserReceivers$"], {
    env: {
      ...process.env,
      AGENT_BOARD_ACCESS_BROWSER_FIXTURE_ROLE: role,
      AGENT_BOARD_ACCESS_BROWSER_FIXTURE_DIR: dir,
    },
    stdio: ["pipe", "pipe", "inherit"],
  });
  const closed = once(child, "close");
  const inputError = () => new Error(`Split Access ${role} could not receive fixture input`);
  const pipeFailure = new Promise<never>((_, reject) => {
    child.stdin.on("error", () => reject(inputError()));
  });
  const unavailable = Promise.race([closed, pipeFailure]);
  const lines = createInterface({ input: child.stdout });
  const messages = lines[Symbol.asyncIterator]();
  async function send(payload: string) {
    const written = new Promise<void>((resolve, reject) => {
      child.stdin.write(`${payload}\n`, (error) => (error ? reject(inputError()) : resolve()));
    });
    await readyWithin(`Split Access ${role} input`, written, unavailable);
  }
  async function next() {
    const result = await readyWithin(`Split Access ${role}`, messages.next(), unavailable);
    if (result.done) throw new Error(`Split Access ${role} stopped reporting`);
    return result.value;
  }
  async function ready() {
    if (setup) await send(JSON.stringify(setup));
    if ((await next()) !== "ready") throw new Error(`Split Access ${role} did not start`);
    const handshake = join(dir, "ready.json");
    let info: T;
    try {
      info = JSON.parse(await readFile(handshake, "utf8"));
    } catch {
      throw new Error(`Invalid Split Access ${role} readiness data`);
    } finally {
      await rm(handshake, { force: true });
    }
    if (info.pid !== child.pid) throw new Error(`Split Access ${role} reported the wrong process`);
    return info;
  }
  let stopping: Promise<void> | undefined;
  async function finish() {
    child.stdin.end();
    lines.close();
    const timer = new AbortController();
    try {
      await Promise.race([
        closed,
        delay(4_000, undefined, { signal: timer.signal }).then(() => child.kill()),
      ]);
      const [code] = await closed;
      if (code !== 0) throw new Error(`Split Access ${role} did not exit cleanly`);
    } finally {
      timer.abort();
    }
  }
  return {
    ready,
    async command(command: "provider" | "health") {
      await send(command);
      return next();
    },
    stop: () => (stopping ??= finish()),
  };
}

export const splitAccessTest = base.extend<object, { splitAccess: SplitAccessFixture }>({
  splitAccess: [
    // oxlint-disable-next-line eslint/no-empty-pattern -- Playwright parses the destructured fixture dependencies.
    async ({}, provide) => {
      const executable = fixtureValue("AGENT_BOARD_VERIFY_APP_TEST_BINARY");
      const dir = await mkdtemp(join(tmpdir(), "agent-board-split-access-"));
      const stops: Array<() => Promise<void>> = [];
      const pids = new Set<number>();
      let cleanup: PromiseSettledResult<void>[];
      try {
        await Promise.all(receiverRoles.map((role) => mkdir(join(dir, role))));
        async function start<T extends ReceiverReady>(
          role: ReceiverRole,
          setup?: Record<string, string>,
        ) {
          const child = splitReceiver<T>(executable, join(dir, role), role, setup);
          stops.push(child.stop);
          const info = await child.ready();
          if (pids.has(info.pid)) throw new Error("Split Access fixture reused a process");
          pids.add(info.pid);
          return { ...child, info };
        }
        const access = await start<ReceiverReady & AccessReady>("access");
        const provider = await start<ReceiverReady>("provider");
        const { ca, authorityId, witnessToken, gatewayDecisionAddress, inboxDecisionAddress } =
          access.info;
        const authority = { ca, authorityId, witness: witnessToken };
        const gateway = await start<ReceiverReady>("gateway", {
          ...authority,
          decisionAddress: gatewayDecisionAddress,
          providerURL: provider.info.address,
        });
        const inbox = await start<ReceiverReady>("inbox", {
          ...authority,
          decisionAddress: inboxDecisionAddress,
        });
        const gatewayAddress = gateway.info.address;
        const inboxAddress = inbox.info.address;
        await withWebApp(
          ca,
          (url) =>
            provide({
              address: access.info.address,
              adminToken: access.info.adminToken,
              affectedToken: access.info.affectedToken,
              affectedId: access.info.affectedId,
              ca,
              authorityId,
              witnessToken,
              gatewayAddress,
              inboxAddress,
              url,
              async provider() {
                return JSON.parse(await provider.command("provider")) as ProviderCounts;
              },
              async stopAccess() {
                await access.stop();
                const health = await Promise.all([
                  gateway.command("health"),
                  inbox.command("health"),
                ]);
                if (health.some((status) => status !== "healthy")) {
                  throw new Error("A receiving role stopped serving during the Access outage");
                }
              },
            }),
          access.info,
          undefined,
          { gateway: `grpcs://${gatewayAddress}`, inbox: `grpcs://${inboxAddress}` },
        );
      } finally {
        cleanup = await Promise.allSettled(stops.map((stop) => stop()));
        await rm(dir, { recursive: true, force: true });
      }
      for (const result of cleanup) {
        if (result.status === "rejected") throw result.reason;
      }
    },
    { scope: "worker", timeout: 75_000 },
  ],
});
