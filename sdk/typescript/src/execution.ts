import {
	type WorkloadAssignment,
	type WorkloadAssignmentReceipt,
	clearWorkloadAssignment,
	getWorkloadAssignment,
	setWorkloadAssignment,
} from "./execution/assignment";
import { Runs } from "./execution/runs";
import { Tasks } from "./execution/tasks";
import { Worker } from "./execution/worker";
import type { ExecutionServiceClient } from "./gen/execution/v1/execution";
import type { ExecutionWorkloadAssignmentServiceClient } from "./gen/execution/v1/workload_assignment";
import type { CallOptions, Rpc } from "./transport";

export type {
	WorkloadAssignment,
	WorkloadAssignmentReceipt,
} from "./execution/assignment";
export {
	type Attempt,
	AttemptReason,
	type Run,
	type RunIdOptions,
	type RunIdPage,
	type RunPart,
	type RunSummary,
	type RunSummaryListOptions,
	type RunSummaryPage,
	Runs,
	type WaitOptions,
} from "./execution/runs";
export {
	type Publisher,
	type Schedule,
	type ScheduleKind,
	type Task,
	type TaskListItem,
	type TaskListOptions,
	type TaskPage,
	type TaskSearchOptions,
	type TaskSpec,
	Tasks,
} from "./execution/tasks";
export { type AttemptRef, Worker } from "./execution/worker";

export class Execution {
	readonly tasks: Tasks;
	readonly runs: Runs;
	/** Uses this facet's configured owner/user credential. */
	readonly worker: Worker;
	/** @internal */
	constructor(
		rpc: Rpc<ExecutionServiceClient>,
		assignments: Rpc<ExecutionWorkloadAssignmentServiceClient>,
	) {
		this.tasks = new Tasks(rpc);
		this.runs = new Runs(rpc);
		this.worker = new Worker(rpc);
		this.#assignments = assignments;
	}

	readonly #assignments: Rpc<ExecutionWorkloadAssignmentServiceClient>;

	async getWorkloadAssignment(
		ownerId: string,
		options?: CallOptions,
	): Promise<WorkloadAssignment> {
		return getWorkloadAssignment(this.#assignments, ownerId, options);
	}

	async setWorkloadAssignment(
		ownerId: string,
		workloadId: string,
		requestId: string,
		expectedRevision: bigint,
		options?: CallOptions,
	): Promise<WorkloadAssignmentReceipt> {
		return setWorkloadAssignment(
			this.#assignments,
			ownerId,
			workloadId,
			requestId,
			expectedRevision,
			options,
		);
	}

	async clearWorkloadAssignment(
		ownerId: string,
		requestId: string,
		expectedRevision: bigint,
		options?: CallOptions,
	): Promise<WorkloadAssignmentReceipt> {
		return clearWorkloadAssignment(
			this.#assignments,
			ownerId,
			requestId,
			expectedRevision,
			options,
		);
	}
}
