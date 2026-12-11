import * as wire from "../gen/execution/v1/execution";
import type { Duration, Timestamp } from "../time";
import {
	type CallOptions,
	type Rpc,
	RpcError,
	RpcStatus,
	required,
} from "../transport";

export type ScheduleKind =
	| "manual"
	| "immediate"
	| "once"
	| "recurring"
	| "event";
const scheduleKinds = {
	manual: wire.ScheduleKind.SCHEDULE_KIND_MANUAL,
	immediate: wire.ScheduleKind.SCHEDULE_KIND_IMMEDIATE,
	once: wire.ScheduleKind.SCHEDULE_KIND_ONCE,
	recurring: wire.ScheduleKind.SCHEDULE_KIND_RECURRING,
	event: wire.ScheduleKind.SCHEDULE_KIND_EVENT,
} as const;
const scheduleNames = new Map<wire.ScheduleKind, ScheduleKind>(
	Object.entries(scheduleKinds).map(([name, code]) => [
		code,
		name as ScheduleKind,
	]),
);

export interface Schedule {
	kind: ScheduleKind;
	at?: Timestamp;
	every?: Duration;
	cron?: string;
}
export interface Publisher {
	subjectId: string;
	kind: string;
}
export interface TaskSpec {
	workspaceId: string;
	argv: string[];
	schedule?: Schedule;
	signalSubscriptionId?: string;
	signalPublisher?: Publisher;
	runTimeout?: Duration;
	attemptTimeout?: Duration;
	retryDelay?: Duration;
	maxFailures?: number;
}
export interface Task {
	id: string;
	spec: TaskSpec;
	initialRunId: string;
}

export interface TaskListItem {
	id: string;
	workspaceId: string;
	executable: string;
	scheduleKind: ScheduleKind;
	createdAt?: Timestamp;
	workspaceIdOmitted: boolean;
}

export interface TaskPage {
	tasks: TaskListItem[];
	nextPageToken: string;
}

export interface TaskListOptions extends CallOptions {
	pageToken?: string;
	pageSize?: number;
	workspaceId?: string;
}

export interface TaskSearchOptions extends TaskListOptions {
	executableQuery?: string;
}

function scheduleKindFromWire(value: wire.ScheduleKind): ScheduleKind {
	const kind = scheduleNames.get(value);
	if (!kind)
		throw new RpcError(RpcStatus.DATA_LOSS, `Unknown schedule kind: ${value}`);
	return kind;
}

export function taskListItemFromWire({
	scheduleKind,
	...task
}: wire.TaskListItem): TaskListItem {
	return { ...task, scheduleKind: scheduleKindFromWire(scheduleKind) };
}

function taskFromWire({ id, initialRunId, spec: taskSpec }: wire.Task): Task {
	const { schedule, ...spec } = required(taskSpec, "task spec");
	if (!schedule) return { id, initialRunId, spec };
	const kind = scheduleKindFromWire(schedule.kind);
	return {
		id,
		initialRunId,
		spec: { ...spec, schedule: { ...schedule, kind } },
	};
}

export class Tasks {
	readonly #rpc: Rpc<wire.ExecutionServiceClient>;
	/** @internal */
	constructor(rpc: Rpc<wire.ExecutionServiceClient>) {
		this.#rpc = rpc;
	}

	async create(
		operationId: string,
		spec: TaskSpec,
		options?: CallOptions,
	): Promise<Task> {
		const { task } = await this.#rpc.unary<wire.CreateTaskResponse>(
			(c, m, o, cb) =>
				c.createTask(
					wire.CreateTaskRequest.create({
						namespace: this.#rpc.namespace,
						operationId,
						spec: {
							...spec,
							schedule: spec.schedule && {
								...spec.schedule,
								kind: scheduleKinds[spec.schedule.kind],
							},
						},
					}),
					m,
					o,
					cb,
				),
			options,
		);
		return taskFromWire(required(task, "task"));
	}

	async get(taskId: string, options?: CallOptions): Promise<Task> {
		const { task } = await this.#rpc.unary<wire.GetTaskResponse>(
			(c, m, o, cb) =>
				c.getTask({ namespace: this.#rpc.namespace, taskId }, m, o, cb),
			options,
		);
		return taskFromWire(required(task, "task"));
	}

	/** A page with a next token may be empty without exhausting the list. */
	async list(options?: TaskListOptions): Promise<TaskPage> {
		const { tasks, nextPageToken } =
			await this.#rpc.unary<wire.ListTasksResponse>(
				(c, m, o, cb) =>
					c.listTasks(
						{
							namespace: this.#rpc.namespace,
							workspaceId: options?.workspaceId ?? "",
							pageToken: options?.pageToken ?? "",
							pageSize: options?.pageSize ?? 0,
						},
						m,
						o,
						cb,
					),
				options,
			);
		return { tasks: tasks.map(taskListItemFromWire), nextPageToken };
	}

	/** Continue with the same filters whenever a token is returned, even for an empty batch. */
	async search(options?: TaskSearchOptions): Promise<TaskPage> {
		const { tasks, nextPageToken } =
			await this.#rpc.unary<wire.SearchTasksResponse>(
				(c, m, o, cb) =>
					c.searchTasks(
						{
							namespace: this.#rpc.namespace,
							workspaceId: options?.workspaceId ?? "",
							executableQuery: options?.executableQuery ?? "",
							pageToken: options?.pageToken ?? "",
							pageSize: options?.pageSize ?? 0,
						},
						m,
						o,
						cb,
					),
				options,
			);
		return { tasks: tasks.map(taskListItemFromWire), nextPageToken };
	}
}
