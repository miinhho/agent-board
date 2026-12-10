import { spawn } from "node:child_process";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { createInterface } from "node:readline";
import { setTimeout } from "node:timers/promises";
import { AgentBoard } from "@agent-board/sdk";
import { fixtureValue, namespace, withConsole } from "./console";

async function workspaceAddress(lines: AsyncIterable<string>) {
  for await (const line of lines) {
    const match = line.match(/\bgRPC listening"? address=(127\.0\.0\.1:\d+)/);
    if (match) return match[1];
  }
  throw new Error("Workspace role stopped before listening");
}

async function startWorkspace(listen: string) {
  const workspace = spawn(
    fixtureValue("AGENT_BOARD_VERIFY_BINARY"),
    [
      "-role",
      "workspace",
      "-listen",
      listen,
      "-config",
      fixtureValue("AGENT_BOARD_VERIFY_WORKSPACE_CONFIG"),
    ],
    {
      env: Object.fromEntries(
        Object.entries(process.env).filter(([name]) => !name.startsWith("OTEL_")),
      ),
      stdio: ["ignore", "ignore", "pipe"],
    },
  );
  const closed = once(workspace, "close");
  const lines = createInterface({ input: workspace.stderr });
  const startup = new AbortController();
  const stop = async () => {
    lines.close();
    if (workspace.exitCode === null && workspace.signalCode === null) workspace.kill();
    await closed.catch(() => undefined);
  };
  try {
    const address = await Promise.race([
      workspaceAddress(lines),
      closed.then(([code]) => {
        throw new Error(`Workspace role exited before listening (${code})`);
      }),
      setTimeout(10_000, undefined, { signal: startup.signal }).then(() => {
        throw new Error("Workspace role did not listen within 10 seconds");
      }),
    ]);
    workspace.stderr.resume();
    return { address, stop };
  } catch (error) {
    await stop();
    throw error;
  } finally {
    startup.abort();
  }
}

export type RestartableWorkspace = {
  consoleURL: string;
  workspaces: AgentBoard["workspaces"];
  restart: () => Promise<void>;
};

export async function withRestartableWorkspace(
  use: (fixture: RestartableWorkspace) => Promise<void>,
) {
  let workspace = await startWorkspace("127.0.0.1:0");
  const { address } = workspace;
  const endpoint = address.replace("127.0.0.1:", "localhost:");
  try {
    const client = new AgentBoard({
      address: endpoint,
      namespace,
      token: fixtureValue("AGENT_BOARD_SDK_TOKEN"),
      tls: readFileSync(fixtureValue("AGENT_BOARD_SDK_CA")),
    });
    try {
      await withConsole(
        "execution",
        (consoleURL) =>
          use({
            consoleURL,
            workspaces: client.workspaces,
            restart: async () => {
              await workspace.stop();
              workspace = await startWorkspace(address);
            },
          }),
        endpoint,
      );
    } finally {
      client.close();
    }
  } finally {
    await workspace.stop();
  }
}
