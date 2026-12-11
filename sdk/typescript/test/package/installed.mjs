import { execFileSync, spawnSync } from "node:child_process";
import { copyFileSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { installArtifact } from "./artifact.mjs";

const fixtures = import.meta.dirname;
const sdk = resolve(fixtures, "../..");
const repo = resolve(sdk, "../..");

function selectedScenarios(args) {
	if (args.length === 1) {
		switch (args[0]) {
			case "artifact":
			case "access":
			case "assignment":
				return args;
			case "live":
				return ["artifact", "access", "services"];
		}
	}
	throw new Error(
		"Usage: node test/package/installed.mjs artifact|access|assignment|live",
	);
}

function node(args, cwd) {
	execFileSync(process.execPath, args, { cwd, stdio: "inherit" });
}

function stageScenarios(consumer, scenarios) {
	const sources = scenarios.map(
		(scenario) =>
			`${scenario === "assignment" ? "services" : scenario}.test.mts`,
	);
	for (const file of ["run.mjs", ...sources]) {
		copyFileSync(join(fixtures, file), join(consumer, file));
	}
	node(
		[
			join(sdk, "node_modules", "typescript", "bin", "tsc"),
			"--strict",
			"--noEmitOnError",
			"--module",
			"Node16",
			"--target",
			"ES2022",
			...sources,
		],
		consumer,
	);
}

function runGoFixture(name, cwd, env, pkg = "./internal/app/integration") {
	const { error, status, stdout } = spawnSync(
		"go",
		["test", "-json", "-count=1", "-run", `^${name}$`, pkg],
		{
			cwd,
			encoding: "utf8",
			env: { ...process.env, ...env },
			stdio: ["ignore", "pipe", "inherit"],
		},
	);
	if (error) throw error;
	let passed = false;
	for (const line of stdout.trim().split("\n")) {
		if (!line) continue;
		const event = JSON.parse(line);
		if (event.Output) process.stdout.write(event.Output);
		if (event.Test === name && event.Action === "pass") passed = true;
	}
	if (status !== 0)
		throw new Error(`${name} failed (go test status: ${status})`);
	if (!passed) throw new Error(`${name} did not pass`);
}

function verifyAccess(cwd, launcher, previous = false) {
	runGoFixture(
		"TestPackagedTypeScriptAccess",
		cwd,
		{
			GRPC_NODE_USE_ALTERNATIVE_RESOLVER: "false",
			AGENT_BOARD_ACCESS_SDK_NODE: process.execPath,
			AGENT_BOARD_ACCESS_SDK_CONSUMER: launcher,
			AB_ACCESS_PRE_CAS: previous ? "1" : "0",
		},
		previous ? "./internal/app" : undefined,
	);
}

function main() {
	const scenarios = selectedScenarios(process.argv.slice(2));
	const consumer = mkdtempSync(join(tmpdir(), "agent-board-sdk-"));
	try {
		installArtifact(sdk, consumer);
		stageScenarios(consumer, scenarios);
		const launcher = join(consumer, "run.mjs");
		for (const scenario of scenarios) {
			switch (scenario) {
				case "artifact":
					node([launcher, scenario], consumer);
					break;
				case "access": {
					verifyAccess(repo, launcher);
					const previous = process.env.AGENT_BOARD_ACCESS_SDK_PRE_CAS_DIR;
					if (previous) verifyAccess(resolve(previous), launcher, true);
					break;
				}
				case "assignment":
				case "services":
					runGoFixture("TestInstalledSDKServices", repo, {
						AGENT_BOARD_SDK_CONSUMER_COMMAND: JSON.stringify([
							process.execPath,
							launcher,
							scenario,
						]),
					});
					break;
			}
		}
	} finally {
		rmSync(consumer, { recursive: true, force: true });
	}
}

main();
