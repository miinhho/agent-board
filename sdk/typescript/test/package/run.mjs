import { startVitest } from "vitest/node";

// The Go Access fixture invokes Node with only the launcher path.
const [scenario = "access", ...rest] = process.argv.slice(2);
if (rest.length || !["artifact", "access", "services"].includes(scenario)) {
	throw new Error("Usage: node run.mjs [artifact|access|services]");
}

await startVitest([], {
	root: import.meta.dirname,
	run: true,
	include: [`${scenario}.test.mjs`],
	allowOnly: false,
	passWithNoTests: false,
});
