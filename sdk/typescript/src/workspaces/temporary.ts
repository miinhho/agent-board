import { type CallOptions, positive } from "../transport";
import type { Workspace, WorkspaceSpec, Workspaces } from "../workspaces";

export interface TemporaryOptions extends CallOptions {
	cleanupTimeoutMs?: number;
}

export async function temporary<T>(
	resources: Pick<Workspaces, "create" | "delete">,
	spec: WorkspaceSpec,
	use: (workspace: Workspace) => Promise<T>,
	options?: TemporaryOptions,
): Promise<T> {
	const cleanupTimeoutMs = positive(
		options?.cleanupTimeoutMs ?? 10_000,
		"cleanupTimeoutMs",
	);
	const workspace = await resources.create(spec, options);
	const { id } = workspace;
	const cleanup = () =>
		resources.delete(id, { deadline: Date.now() + cleanupTimeoutMs });
	let result: T;
	try {
		result = await use(workspace);
	} catch (primary) {
		try {
			await cleanup();
		} catch (secondary) {
			throw new AggregateError(
				[primary, secondary],
				"Workspace operation and cleanup both failed",
			);
		}
		throw primary;
	}
	await cleanup();
	return result;
}
