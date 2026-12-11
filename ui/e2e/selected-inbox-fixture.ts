import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { connect, createServer } from "node:net";
import type { AddressInfo, Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import type { Readable } from "node:stream";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { test as base } from "@playwright/test";
import { fixtureValue, namespace } from "./console";

const ui = fileURLToPath(new URL("../", import.meta.url));
const root = fileURLToPath(new URL("../../", import.meta.url));
const run = promisify(execFile);

type Topology = "joined" | "split";
type Receiver = {
  endpoint: string;
  authorityId: string;
  ca: string;
  control: string;
  operator: string;
  replacement: string;
  member: string;
  admin: string;
  workload: string;
};

export type InboxEvent = {
  method: string;
  credential: string;
  phase: string;
  scope?: string;
  detail?: string;
  next?: string;
  ok: boolean;
};

type WorkbenchOptions =
  | { selected?: false }
  | {
      selected: true;
      authorityId?: string;
      endpoint?: string;
      trustReceiver?: boolean;
    };

type LegacyEndpoints = { rpc: string; mcp: string; a2a: string };
type LegacyConnections = { rpc: number; mcp: number; a2a: number };

async function waitForLine(stdout: Readable, exited: Promise<unknown>, pattern: RegExp) {
  const lines = createInterface({ input: stdout });
  const timer = new AbortController();
  try {
    const matching = (async () => {
      for await (const line of lines) {
        const match = pattern.exec(line);
        if (match) return match;
      }
      throw new Error("fixture stopped before it was ready");
    })();
    return await Promise.race([
      matching,
      exited.then(() => {
        throw new Error("fixture exited before it was ready");
      }),
      delay(10_000, undefined, { signal: timer.signal }).then(() => {
        throw new Error("fixture did not report ready");
      }),
    ]);
  } finally {
    timer.abort();
    lines.close();
    stdout.resume();
  }
}

async function withTLSWitness<T>(
  target: URL,
  provide: (address: URL, connections: () => number) => Promise<T>,
) {
  const sockets = new Set<Socket>();
  let connections = 0;
  const relay = createServer((socket) => {
    connections++;
    const upstream = connect(Number(target.port), target.hostname);
    sockets.add(socket);
    socket.on("error", () => upstream.destroy());
    upstream.on("error", () => socket.destroy());
    socket.on("close", () => {
      sockets.delete(socket);
      upstream.destroy();
    });
    upstream.on("close", () => socket.destroy());
    socket.pipe(upstream).pipe(socket);
  });
  relay.listen(0, "127.0.0.1");
  await once(relay, "listening");
  try {
    const address = new URL(target);
    address.port = String((relay.address() as AddressInfo).port);
    return await provide(address, () => connections);
  } finally {
    for (const socket of sockets) socket.destroy();
    const closed = once(relay, "close");
    relay.close();
    await closed;
  }
}

async function withWorkbench<T>(
  receiver: Receiver,
  legacy: LegacyEndpoints,
  roots: string,
  options: WorkbenchOptions,
  provide: (url: string) => Promise<T>,
) {
  const settings = options.selected
    ? {
        AGENT_BOARD_WORKBENCH_INBOX_AUTHORITY_ID: options.authorityId ?? receiver.authorityId,
        AGENT_BOARD_INBOX_ADDRESS: options.endpoint ?? receiver.endpoint,
      }
    : { AGENT_BOARD_INBOX_ADDRESS: fixtureValue("AGENT_BOARD_SDK_INBOX_ENDPOINT") };
  const mcpPaths: Record<string, Record<string, string>> = JSON.parse(
    fixtureValue("AGENT_BOARD_VERIFY_MCP_PATHS"),
  );
  if (options.selected) mcpPaths.selected = mcpPaths[namespace];
  const app = spawn(process.execPath, [".output/server/index.mjs"], {
    cwd: ui,
    env: {
      ...Object.fromEntries(
        Object.entries(process.env).filter(
          ([key]) => !/^(?:AGENT_BOARD_|NITRO_SSL_)|^TEST$/.test(key),
        ),
      ),
      ...settings,
      AGENT_BOARD_ADDRESS: legacy.rpc,
      AGENT_BOARD_GATEWAY_ADDRESS: legacy.rpc,
      AGENT_BOARD_EXECUTION_ADDRESS: options.selected
        ? legacy.rpc
        : (process.env.AGENT_BOARD_SDK_EXECUTION_ENDPOINT ?? legacy.rpc),
      AGENT_BOARD_WORKSPACE_ADDRESS: legacy.rpc,
      AGENT_BOARD_MCP_ORIGIN: legacy.mcp,
      AGENT_BOARD_MCP_PATHS: JSON.stringify(mcpPaths),
      AGENT_BOARD_A2A_ORIGIN: legacy.a2a,
      AGENT_BOARD_A2A_INDEX_PATH: fixtureValue("AGENT_BOARD_VERIFY_A2A_INDEX_PATH"),
      NODE_EXTRA_CA_CERTS:
        options.selected && options.trustReceiver === false
          ? fixtureValue("AGENT_BOARD_SDK_CA")
          : roots,
      NITRO_HOST: "127.0.0.1",
      NITRO_PORT: "0",
    },
    stdio: ["ignore", "pipe", "inherit"],
  });
  const closed = once(app, "close");
  try {
    const [, url] = await waitForLine(
      app.stdout,
      closed,
      /Listening on:\s+(http:\/\/127\.0\.0\.1:\d+)/,
    );
    return await provide(url);
  } finally {
    if (app.exitCode === null && app.signalCode === null) app.kill();
    await closed;
  }
}

async function control<T>(receiver: Receiver, route: string, method = "GET"): Promise<T> {
  const response = await fetch(new URL(route, receiver.control), {
    method,
    signal: AbortSignal.timeout(3_000),
  });
  if (!response.ok) throw new Error(`Inbox fixture ${route} failed: ${response.status}`);
  return response.status === 204 ? (undefined as T) : response.json();
}

export const test = base.extend<object, { selectedInboxBinary: string }>({
  selectedInboxBinary: [
    // oxlint-disable-next-line eslint/no-empty-pattern -- Playwright parses fixture dependencies.
    async ({}, provide) => {
      const dir = await mkdtemp(join(tmpdir(), "agent-board-inbox-browser-bin-"));
      try {
        const binary = join(
          dir,
          process.platform === "win32" ? "inbox-fixture.exe" : "inbox-fixture",
        );
        await run("go", ["test", "-c", "-o", binary, "./internal/app"], {
          cwd: root,
          timeout: 90_000,
        });
        await provide(binary);
      } finally {
        await rm(dir, { recursive: true, force: true });
      }
    },
    { scope: "worker", timeout: 100_000 },
  ],
});

export async function withSelectedInbox<T>(
  binary: string,
  topology: Topology,
  provide: (fixture: {
    receiver: Receiver;
    legacyConnections: () => LegacyConnections;
    withApp: <R>(options: WorkbenchOptions, run: (url: string) => Promise<R>) => Promise<R>;
    events: () => Promise<InboxEvent[]>;
    subscriptions: () => Promise<Record<string, string>>;
    changeAssignment: (change: "revoke" | "restore") => Promise<void>;
    downgradeOperator: () => Promise<void>;
    holdRegistration: () => Promise<void>;
    accessOutage: () => Promise<void>;
  }) => Promise<T>,
) {
  const dir = await mkdtemp(join(tmpdir(), `agent-board-${topology}-inbox-`));
  try {
    const path = join(dir, "ready.json");
    const processEnv = {
      ...process.env,
      AGENT_BOARD_INBOX_FIXTURE_READY: path,
      AGENT_BOARD_INBOX_FIXTURE_TOPOLOGY: topology,
    };
    const server = spawn(binary, ["-test.run=^TestSelectedInboxWorkbenchFixture$"], {
      cwd: root,
      env: processEnv,
      stdio: ["pipe", "pipe", "inherit"],
    });
    const closed = once(server, "close");
    let result: T;
    try {
      await waitForLine(server.stdout, closed, /^selected Inbox fixture ready$/);
      const receiver: Receiver = JSON.parse(await readFile(path, "utf8"));
      const roots = join(dir, "roots.pem");
      const legacyCA = await readFile(fixtureValue("AGENT_BOARD_SDK_CA"), "utf8");
      await writeFile(roots, `${legacyCA.trimEnd()}\n${await readFile(receiver.ca, "utf8")}`);
      result = await withTLSWitness(
        new URL(`https://${fixtureValue("AGENT_BOARD_SDK_ENDPOINT")}`),
        (rpc, rpcConnections) =>
          withTLSWitness(
            new URL(fixtureValue("AGENT_BOARD_VERIFY_MCP_ORIGIN")),
            (mcp, mcpConnections) =>
              withTLSWitness(
                new URL(fixtureValue("AGENT_BOARD_VERIFY_A2A_ORIGIN")),
                (a2a, a2aConnections) =>
                  provide({
                    receiver,
                    legacyConnections: () => ({
                      rpc: rpcConnections(),
                      mcp: mcpConnections(),
                      a2a: a2aConnections(),
                    }),
                    withApp: (options, run) =>
                      withWorkbench(
                        receiver,
                        { rpc: rpc.host, mcp: mcp.origin, a2a: a2a.origin },
                        roots,
                        options,
                        run,
                      ),
                    events: async () =>
                      (await control<InboxEvent[] | null>(receiver, "/events")) ?? [],
                    subscriptions: () => control(receiver, "/subscriptions"),
                    changeAssignment: (change) =>
                      control(receiver, `/assignment/${change}`, "POST"),
                    downgradeOperator: () => control(receiver, "/downgrade-operator", "POST"),
                    holdRegistration: () => control(receiver, "/hold-registration", "POST"),
                    accessOutage: () => control(receiver, "/access-outage", "POST"),
                  }),
              ),
          ),
      );
    } finally {
      server.stdin.end();
      await closed;
    }
    if (server.exitCode !== 0)
      throw new Error(`selected Inbox fixture exited with code ${server.exitCode}`);
    return result;
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}
