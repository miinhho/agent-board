const { execFileSync } = require("node:child_process");
const { copyFileSync, mkdtempSync, readdirSync, rmSync, writeFileSync } = require("node:fs");
const { tmpdir } = require("node:os");
const { join, resolve } = require("node:path");
const { test } = require("node:test");
const { dependencies } = require("../package.json");

const sdk = resolve(__dirname, "..");

function node(args, cwd) {
  execFileSync(process.execPath, args, { cwd, stdio: "inherit", timeout: 30_000 });
}

function npm(args, cwd) {
  node([process.env.npm_execpath, ...args], cwd);
}

test("installed tarball compiles and exchanges protobuf messages and gRPC statuses", () => {
  const consumer = mkdtempSync(join(tmpdir(), "agent-board-sdk-"));
  try {
    npm(["pack", "--pack-destination", consumer], sdk);
    const [filename] = readdirSync(consumer);
    writeFileSync(join(consumer, "package.json"), '{"private":true}\n');
    npm([
      "install", "--ignore-scripts", "--no-audit", "--no-fund", "--fetch-retries=0", "--fetch-timeout=10000",
      join(consumer, filename), `@grpc/grpc-js@${dependencies["@grpc/grpc-js"]}`,
    ], consumer);
    copyFileSync(join(__dirname, "consumer.mts"), join(consumer, "consumer.mts"));
    const live = process.argv.includes("--live");
    if (live) copyFileSync(join(__dirname, "live.mts"), join(consumer, "live.mts"));
    node([join(sdk, "node_modules", "typescript", "bin", "tsc"), "--strict", "--module", "Node16",
      "--target", "ES2022", "consumer.mts", ...(live ? ["live.mts"] : [])], consumer);
    node(["consumer.mjs"], consumer);
    if (live) execFileSync("python", [join(sdk, "..", "verification", "run.py"), process.execPath,
      join(consumer, "live.mjs")], { cwd: consumer, stdio: "inherit", timeout: 180_000 });
  } finally {
    rmSync(consumer, { recursive: true, force: true });
  }
});
