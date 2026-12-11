import { startVitest } from "vitest/node";

// The Go Access fixture invokes Node with only the launcher path.
const [scenario = "access", ...rest] = process.argv.slice(2);
if (
	rest.length ||
	!["artifact", "access", "assignment", "services"].includes(scenario)
) {
	throw new Error("Usage: node run.mjs [artifact|access|assignment|services]");
}

const assignmentOnly = scenario === "assignment";
const result = await startVitest([], {
	root: import.meta.dirname,
	run: true,
	include: [`${assignmentOnly ? "services" : scenario}.test.mjs`],
	testNamePattern: assignmentOnly ? /^Assignment$/ : undefined,
	// These specs were already compiled by tsc. Exercise Node's native package loader.
	experimental: { viteModuleRunner: false },
	allowOnly: false,
	passWithNoTests: false,
});

if (
	assignmentOnly &&
	!result?.state.getTestModules().some((module) => {
		for (const test of module.children.allTests("passed")) {
			if (test.name === "Assignment") return true;
		}
		return false;
	})
) {
	throw new Error("The installed Assignment test did not pass");
}
