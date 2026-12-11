import * as wire from "../gen/execution/v1/execution";
import type { Timestamp } from "../time";
import {
	type CallOptions,
	pollDelay,
	positive,
	type Rpc,
	RpcError,
	RpcStatus,
	required,
} from "../transport";
import { type TaskListItem, taskListItemFromWire } from "./tasks";

export interface RunSummaryListOptions extends CallOptions {
	pageToken?: string;
	pageSize?: number;
	taskId?: string;
}

export interface Run {
	id: string;
	taskId: string;
	state: string;
	input: Buffer;
	checkpoint: Buffer;
	signalPayload: Buffer;
	waitKey: string;
	activeAttemptId: string;
	deadline?: Timestamp;
	finishedAt?: Timestamp;
	exitCode?: number;
	commandStop: string;
}

export interface RunSummary {
	id: string;
	taskId: string;
	state: string;
	createdAt?: Timestamp;
	deadline?: Timestamp;
	finishedAt?: Timestamp;
	exitCode?: number;
	commandStop: string;
	hasCheckpoint: boolean;
	waitKey: string;
	waitKeyOmitted: boolean;
}

export interface RunSummaryPage {
	runs: RunSummary[];
	parents: TaskListItem[];
	nextPageToken: string;
}

export { AttemptReason } from "../gen/execution/v1/execution";

export interface Attempt {
	id: string;
	state: string;
	startedAt?: Timestamp;
	finishedAt?: Timestamp;
	exitCode?: number;
	number: number;
	reason: wire.AttemptReason;
	retriedAsAttempt: number;
	resumedAsAttempt: number;
	retryEligibleAt?: Timestamp;
}
export interface RunIdPage {
	runIds: string[];
	nextAfterRunId: string;
}
export interface RunIdOptions extends CallOptions {
	afterRunId?: string;
	pageSize?: number;
}
export interface WaitOptions extends CallOptions {
	pollIntervalMs?: number;
	maxSnapshotBytes?: number;
}

const parts = {
	input: wire.RunPart.RUN_PART_INPUT,
	checkpoint: wire.RunPart.RUN_PART_CHECKPOINT,
	signalPayload: wire.RunPart.RUN_PART_SIGNAL_PAYLOAD,
} as const;
export type RunPart = keyof typeof parts;

export class Runs {
	readonly #rpc: Rpc<wire.ExecutionServiceClient>;
	/** @internal */
	constructor(rpc: Rpc<wire.ExecutionServiceClient>) {
		this.#rpc = rpc;
	}

	async start(
		taskId: string,
		operationId: string,
		input: Buffer,
		options?: CallOptions,
	): Promise<Run> {
		const { run } = await this.#start(
			taskId,
			operationId,
			input,
			false,
			options,
		);
		return required(run, "run");
	}

	async startSummary(
		taskId: string,
		operationId: string,
		input?: Buffer,
		options?: CallOptions,
	): Promise<RunSummary> {
		const { summary } = await this.#start(
			taskId,
			operationId,
			input,
			true,
			options,
		);
		return required(summary, "run summary");
	}

	#start(
		taskId: string,
		operationId: string,
		input: Buffer | undefined,
		summaryOnly: boolean,
		options?: CallOptions,
	): Promise<wire.StartRunResponse> {
		return this.#rpc.unary(
			(c, m, o, cb) =>
				c.startRun(
					wire.StartRunRequest.create({
						namespace: this.#rpc.namespace,
						taskId,
						operationId,
						input,
						summaryOnly,
					}),
					m,
					o,
					cb,
				),
			options,
		);
	}

	async get(runId: string, options?: CallOptions): Promise<Run> {
		const { run } = await this.#rpc.unary<wire.GetRunResponse>(
			(c, m, o, cb) =>
				c.getRun({ namespace: this.#rpc.namespace, runId }, m, o, cb),
			options,
		);
		return required(run, "run");
	}

	async list(taskId: string, options?: CallOptions): Promise<Run[]> {
		const { runs } = await this.#rpc.unary<wire.ListRunsResponse>(
			(c, m, o, cb) =>
				c.listRuns({ namespace: this.#rpc.namespace, taskId }, m, o, cb),
			options,
		);
		return runs;
	}

	async summary(runId: string, options?: CallOptions): Promise<RunSummary> {
		const { summary } = await this.#rpc.unary<wire.GetRunSummaryResponse>(
			(c, m, o, cb) =>
				c.getRunSummary({ namespace: this.#rpc.namespace, runId }, m, o, cb),
			options,
		);
		return required(summary, "run summary");
	}

	async listSummaries(
		options?: RunSummaryListOptions,
	): Promise<RunSummaryPage> {
		const { parents, ...page } =
			await this.#rpc.unary<wire.ListRunSummariesResponse>(
				(c, m, o, cb) =>
					c.listRunSummaries(
						{
							namespace: this.#rpc.namespace,
							taskId: options?.taskId ?? "",
							pageToken: options?.pageToken ?? "",
							pageSize: options?.pageSize ?? 0,
						},
						m,
						o,
						cb,
					),
				options,
			);
		return { ...page, parents: parents.map(taskListItemFromWire) };
	}

	listIds(taskId: string, options?: RunIdOptions): Promise<RunIdPage> {
		return this.#rpc.unary(
			(c, m, o, cb) =>
				c.listRunIds(
					{
						namespace: this.#rpc.namespace,
						taskId,
						afterRunId: options?.afterRunId ?? "",
						pageSize: options?.pageSize ?? 0,
					},
					m,
					o,
					cb,
				),
			options,
		);
	}

	/** Iterate IDs on demand, using one deadline for the traversal. */
	async *ids(taskId: string, options?: RunIdOptions): AsyncGenerator<string> {
		const budget = this.#rpc.budget(options);
		const pageSize = options?.pageSize;
		let afterRunId = options?.afterRunId;
		do {
			const page = await this.listIds(taskId, {
				...budget,
				afterRunId,
				pageSize,
			});
			for (const id of page.runIds) yield id;
			afterRunId = page.nextAfterRunId;
		} while (afterRunId);
	}

	read(
		runId: string,
		part: RunPart,
		options?: CallOptions,
	): AsyncGenerator<Buffer> {
		return this.#read(runId, parts[part], options);
	}

	async *#read(
		runId: string,
		part: wire.RunPart,
		options?: CallOptions,
	): AsyncGenerator<Buffer> {
		for await (const message of this.#rpc.stream(
			(c, m, o) =>
				c.readRun({ namespace: this.#rpc.namespace, runId, part }, m, o),
			options,
		))
			yield message.data;
	}

	async listAttempts(runId: string, options?: CallOptions): Promise<Attempt[]> {
		const { attempts } = await this.#rpc.unary<wire.ListAttemptsResponse>(
			(c, m, o, cb) =>
				c.listAttempts({ namespace: this.#rpc.namespace, runId }, m, o, cb),
			options,
		);
		return attempts;
	}

	/** On transport failure, query the Run to reconcile whether cancel committed. */
	async cancel(runId: string, options?: CallOptions): Promise<Run> {
		const { run } = await this.#cancel(runId, false, options);
		return required(run, "run");
	}

	async cancelSummary(
		runId: string,
		options?: CallOptions,
	): Promise<RunSummary> {
		const { summary } = await this.#cancel(runId, true, options);
		return required(summary, "run summary");
	}

	#cancel(
		runId: string,
		summaryOnly: boolean,
		options?: CallOptions,
	): Promise<wire.CancelRunResponse> {
		return this.#rpc.unary(
			(c, m, o, cb) =>
				c.cancelRun(
					{ namespace: this.#rpc.namespace, runId, summaryOnly },
					m,
					o,
					cb,
				),
			options,
		);
	}

	/** Wait for a terminal lifecycle state, without canceling the remote Run. */
	async wait(runId: string, options?: WaitOptions): Promise<Run> {
		const budget = this.#rpc.budget(options);
		const limit = positive(
			options?.maxSnapshotBytes ?? 32 * 1024 * 1024,
			"maxSnapshotBytes",
		);
		const interval = positive(options?.pollIntervalMs ?? 250, "pollIntervalMs");
		while (true) {
			let run: Run;
			try {
				run = await this.get(runId, budget);
			} catch (error) {
				if (
					!(error instanceof RpcError) ||
					error.code !== RpcStatus.RESOURCE_EXHAUSTED
				)
					throw error;
				const chunks: Buffer[] = [];
				let size = 0;
				for await (const chunk of this.#read(
					runId,
					wire.RunPart.RUN_PART_FULL,
					budget,
				)) {
					if (chunk.length > limit - size)
						throw new RpcError(
							RpcStatus.RESOURCE_EXHAUSTED,
							"Run snapshot exceeds maxSnapshotBytes",
						);
					size += chunk.length;
					if (chunk.length) chunks.push(chunk);
				}
				try {
					run = wire.Run.decode(
						chunks.length === 1 ? chunks[0] : Buffer.concat(chunks, size),
					);
				} catch (error) {
					throw new RpcError(
						RpcStatus.DATA_LOSS,
						`Invalid Run snapshot: ${String(error)}`,
					);
				}
				if (run.id !== runId)
					throw new RpcError(
						RpcStatus.DATA_LOSS,
						"Unexpected Run ID in snapshot",
					);
			}
			switch (run.state) {
				case "succeeded":
				case "failed":
				case "canceled":
				case "deadline_exceeded":
					return run;
			}
			await pollDelay(interval, budget);
		}
	}
}
