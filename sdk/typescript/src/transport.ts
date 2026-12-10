import { setTimeout as sleep } from "node:timers/promises";
import {
	Channel,
	type ChannelCredentials,
	type ClientOptions,
	type ClientReadableStream,
	type ClientUnaryCall,
	credentials,
	Metadata,
	type requestCallback,
	status,
} from "@grpc/grpc-js";

export { status as RpcStatus };
export class RpcError extends Error {
	constructor(
		readonly code: status,
		readonly details: string,
		readonly metadata?: Metadata,
	) {
		super(details);
		this.name = "RpcError";
	}
}

export interface CallOptions {
	readonly signal?: AbortSignal;
	/** Absolute deadline, as a Date or milliseconds since the Unix epoch. */
	readonly deadline?: Date | number;
}

export interface EndpointOptions {
	readonly address: string;
	readonly token?: string;
	/** TLS uses system roots by default. Supply PEM roots or explicitly opt out. */
	readonly tls?: boolean | Uint8Array;
	/** Default per-operation deadline in milliseconds. */
	readonly timeoutMs?: number;
}

export type Role = "gateway" | "inbox" | "workspaces" | "execution";
export interface AgentBoardOptions extends Partial<EndpointOptions> {
	readonly namespace: string;
	readonly roles?: Partial<Record<Role, Partial<EndpointOptions>>>;
}

type Service<T> = new (
	address: string,
	creds: ChannelCredentials,
	options?: Partial<ClientOptions>,
) => T;
type Budget = { signal?: AbortSignal; deadline: number };
const defaultTimeoutMs = 30_000;

export type Unary<T, R> = (
	client: T,
	metadata: Metadata,
	budget: Budget,
	done: requestCallback<R>,
) => ClientUnaryCall;

export function positive(value: number, name: string): number {
	if (!Number.isSafeInteger(value) || value <= 0)
		throw new RangeError(`${name} must be a positive safe integer`);
	return value;
}

function assertActive({ signal, deadline }: Budget): void {
	if (signal?.aborted)
		throw new RpcError(status.CANCELLED, "Operation aborted");
	if (Date.now() >= deadline)
		throw new RpcError(status.DEADLINE_EXCEEDED, "Deadline exceeded");
}

export async function pollDelay(ms: number, budget: Budget): Promise<void> {
	assertActive(budget);
	try {
		await sleep(
			Math.min(ms, budget.deadline - Date.now(), 2_147_483_647),
			undefined,
			{ signal: budget.signal },
		);
	} catch (error) {
		assertActive(budget);
		throw error;
	}
	assertActive(budget);
}

export function required<T>(value: T | undefined, field: string): T {
	if (value === undefined)
		throw new RpcError(status.DATA_LOSS, `Missing ${field} in response`);
	return value;
}

export class Transports {
	#closed = false;
	readonly #active = new Set<() => void>();
	readonly #channels = new Map<
		string,
		{ channel: Channel; creds: ChannelCredentials }
	>();

	role<T>(defaults: AgentBoardOptions, role: Role, ctor: Service<T>): Rpc<T> {
		const override = defaults.roles?.[role];
		return this.endpoint(
			{
				address: override?.address ?? defaults.address,
				token: override?.token ?? defaults.token,
				tls: override?.tls ?? defaults.tls,
				timeoutMs: override?.timeoutMs ?? defaults.timeoutMs,
			},
			defaults.namespace,
			ctor,
			role,
		);
	}

	// A profile can opt an explicit destination out of resolver-defined service
	// policy and of both retries and hedging.
	endpoint<T>(
		options: Partial<EndpointOptions>,
		namespace: string,
		ctor: Service<T>,
		name: string,
		profile?: {
			headers: Readonly<Record<string, string>>;
			singleAttempt: true;
		},
	): Rpc<T> {
		const { address, token = "", tls = true } = options;
		const roots = typeof tls === "boolean" ? undefined : Buffer.from(tls);
		const timeoutMs = positive(
			options.timeoutMs ?? defaultTimeoutMs,
			"timeoutMs",
		);
		let client: T | undefined;
		return new Rpc(
			() => {
				if (this.#closed)
					throw new RpcError(
						status.FAILED_PRECONDITION,
						"AgentBoard is closed",
					);
				if (!address) throw new TypeError(`No address configured for ${name}`);
				if (client !== undefined) return client;
				const key = JSON.stringify([
					address,
					token,
					roots?.toString("base64") ?? tls,
					profile?.singleAttempt ?? false,
				]);
				let transport = this.#channels.get(key);
				if (!transport) {
					const creds =
						tls === false
							? credentials.createInsecure()
							: credentials.createSsl(roots);
					const channel = new Channel(address, creds, {
						"grpc.use_local_subchannel_pool": 1,
						...(profile?.singleAttempt && {
							"grpc.enable_retries": 0,
							"grpc.service_config_disable_resolution": 1,
						}),
					});
					transport = { channel, creds };
					this.#channels.set(key, transport);
				}
				client = new ctor(address, transport.creds, {
					channelOverride: transport.channel,
				});
				return client;
			},
			token,
			namespace,
			timeoutMs,
			this.#active,
			profile?.headers,
		);
	}

	close(): void {
		this.#closed = true;
		for (const cancel of this.#active) cancel();
		this.#active.clear();
		for (const { channel } of this.#channels.values()) channel.close();
		this.#channels.clear();
	}
}

export class Rpc<T> {
	readonly #metadata = new Metadata();
	constructor(
		private readonly client: () => T,
		token: string,
		readonly namespace: string,
		private readonly timeoutMs: number,
		private readonly active: Set<() => void>,
		headers?: Readonly<Record<string, string>>,
	) {
		if (headers) {
			for (const [name, value] of Object.entries(headers))
				this.#metadata.set(name, value);
		}
		if (token) this.#metadata.set("authorization", `Bearer ${token}`);
	}

	budget(options?: CallOptions): Budget {
		const deadline =
			options?.deadline instanceof Date
				? options.deadline.getTime()
				: (options?.deadline ?? Date.now() + this.timeoutMs);
		if (!Number.isFinite(deadline))
			throw new RangeError("deadline must be finite");
		return { deadline, signal: options?.signal };
	}

	async unary<R>(issue: Unary<T, R>, options?: CallOptions): Promise<R> {
		const budget = this.budget(options);
		assertActive(budget);
		const { signal } = budget;
		const client = this.client();
		return new Promise((resolve, reject) => {
			const call = issue(client, this.#metadata, budget, (error, response) => {
				signal?.removeEventListener("abort", abort);
				this.active.delete(abort);
				if (error)
					reject(new RpcError(error.code, error.details, error.metadata));
				else if (response === undefined)
					reject(
						new RpcError(status.DATA_LOSS, "Missing unary message in response"),
					);
				else resolve(response);
			});
			const abort = () => call.cancel();
			this.active.add(abort);
			signal?.addEventListener("abort", abort, { once: true });
			if (signal?.aborted) abort();
		});
	}

	async *stream<R>(
		issue: (
			client: T,
			metadata: Metadata,
			budget: Budget,
		) => ClientReadableStream<R>,
		options?: CallOptions,
	): AsyncGenerator<R> {
		const budget = this.budget(options);
		assertActive(budget);
		const { signal } = budget;
		const stream = issue(this.client(), this.#metadata, budget);
		const abort = () => stream.cancel();
		this.active.add(abort);
		signal?.addEventListener("abort", abort, { once: true });
		const release = () => {
			signal?.removeEventListener("abort", abort);
			this.active.delete(abort);
		};
		stream.once("status", release);
		let complete = false;
		try {
			if (signal?.aborted) abort();
			for await (const response of stream as AsyncIterable<R>) yield response;
			complete = true;
		} catch (error) {
			if (
				error instanceof Error &&
				"code" in error &&
				typeof error.code === "number" &&
				"details" in error &&
				typeof error.details === "string"
			) {
				throw new RpcError(
					error.code,
					error.details,
					"metadata" in error && error.metadata instanceof Metadata
						? error.metadata
						: undefined,
				);
			}
			throw error;
		} finally {
			stream.removeListener("status", release);
			release();
			if (!complete) stream.cancel();
		}
	}
}
