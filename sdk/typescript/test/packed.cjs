const { execFileSync } = require("node:child_process");
const {
	copyFileSync,
	mkdtempSync,
	readdirSync,
	rmSync,
	writeFileSync,
} = require("node:fs");
const { tmpdir } = require("node:os");
const { join, resolve } = require("node:path");
const { test } = require("node:test");
const { dependencies } = require("../package.json");

const sdk = resolve(__dirname, "..");
const live = process.argv.includes("--live");
const access = process.argv.includes("--access");
const assignment = process.argv.includes("--assignment");

function node(args, cwd) {
	execFileSync(process.execPath, args, {
		cwd,
		stdio: "inherit",
		timeout: 30_000,
	});
}

function npm(args, cwd) {
	node([process.env.npm_execpath, ...args], cwd);
}

function verifyAccess(cwd, consumer, previous = false) {
	const name = "TestPackagedTypeScriptAccess";
	const output = execFileSync(
		"go",
		["test", "-json", "./internal/app", "-run", `^${name}$`, "-count=1"],
		{
			cwd,
			encoding: "utf8",
			timeout: 45_000,
			env: {
				...process.env,
				GRPC_NODE_USE_ALTERNATIVE_RESOLVER: "false",
				AGENT_BOARD_ACCESS_SDK_NODE: process.execPath,
				AGENT_BOARD_ACCESS_SDK_CONSUMER: join(consumer, "access.mjs"),
				AB_ACCESS_PRE_CAS: previous ? "1" : "0",
			},
		},
	);
	if (
		!output.split("\n").some((line) => {
			if (!line) return false;
			const event = JSON.parse(line);
			return event.Test === name && event.Action === "pass";
		})
	)
		throw new Error("Installed Access SDK fixture did not pass");
}

const proof =
	"installed tarball compiles and exchanges protobuf messages and gRPC statuses";
const description = assignment
	? "installed SDK uses its Execution role for assignment CAS"
	: access
		? "installed SDK uses a pinned TLS Access authority without falling back"
		: live
			? `${proof}, then works against Agent Board over TLS`
			: proof;
test(description, () => {
	const consumer = mkdtempSync(join(tmpdir(), "agent-board-sdk-"));
	try {
		npm(["pack", "--pack-destination", consumer], sdk);
		const [filename] = readdirSync(consumer);
		writeFileSync(join(consumer, "package.json"), '{"private":true}\n');
		npm(
			[
				"install",
				"--ignore-scripts",
				"--no-audit",
				"--no-fund",
				"--fetch-retries=0",
				"--fetch-timeout=10000",
				join(consumer, filename),
				`@grpc/grpc-js@${dependencies["@grpc/grpc-js"]}`,
			],
			consumer,
		);
		const fixtures = assignment
			? ["live.mts"]
			: access
				? ["access.mts"]
				: live
					? ["consumer.mts", "live.mts", "access.mts"]
					: ["consumer.mts"];
		for (const fixture of fixtures) {
			copyFileSync(join(__dirname, fixture), join(consumer, fixture));
		}
		node(
			[
				join(sdk, "node_modules", "typescript", "bin", "tsc"),
				"--strict",
				"--module",
				"Node16",
				"--target",
				"ES2022",
				...fixtures,
			],
			consumer,
		);
		if (!assignment && !access) node(["consumer.mjs"], consumer);
		if (!assignment && (access || live)) {
			verifyAccess(resolve(sdk, "../.."), consumer);
			const previous = process.env.AGENT_BOARD_ACCESS_SDK_PRE_CAS_DIR;
			if (previous) verifyAccess(resolve(previous), consumer, true);
		}
		if (assignment || live) {
			execFileSync(
				"python",
				[
					join(sdk, "..", "verification", "run.py"),
					...(assignment ? ["--assignment-only"] : []),
					process.execPath,
					join(consumer, "live.mjs"),
				],
				{ cwd: consumer, stdio: "inherit" },
			);
		}
	} finally {
		rmSync(consumer, { recursive: true, force: true });
	}
});
