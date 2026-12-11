import { execFileSync } from "node:child_process";
import { readFileSync, readdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";

function npm(args, cwd) {
	execFileSync(process.execPath, [process.env.npm_execpath, ...args], {
		cwd,
		stdio: "inherit",
	});
}

export function installArtifact(sdk, consumer) {
	const { name, dependencies, devDependencies } = JSON.parse(
		readFileSync(join(sdk, "package.json"), "utf8"),
	);
	npm(["pack", "--loglevel=error", "--pack-destination", consumer], sdk);
	const archives = readdirSync(consumer).filter((file) =>
		file.endsWith(".tgz"),
	);
	if (archives.length !== 1)
		throw new Error("Expected exactly one npm tarball");
	const [filename] = archives;
	writeFileSync(
		join(consumer, "package.json"),
		JSON.stringify({
			private: true,
			dependencies: {
				[name]: `file:./${filename}`,
				"@grpc/grpc-js": dependencies["@grpc/grpc-js"],
			},
			devDependencies: { vitest: devDependencies.vitest },
		}),
	);
	npm(
		[
			"install",
			"--include=dev",
			"--ignore-scripts",
			"--no-audit",
			"--no-fund",
			"--fetch-retries=0",
			"--fetch-timeout=10000",
		],
		consumer,
	);
}
