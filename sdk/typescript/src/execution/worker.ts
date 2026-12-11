import type * as wire from "../gen/execution/v1/execution";
import type { CallOptions, Rpc } from "../transport";

export interface AttemptRef {
	runId: string;
	attemptId: string;
}

export class Worker {
	readonly #rpc: Rpc<wire.ExecutionServiceClient>;
	/** @internal */
	constructor(rpc: Rpc<wire.ExecutionServiceClient>) {
		this.#rpc = rpc;
	}

	async checkpoint(
		attempt: AttemptRef,
		checkpoint: Buffer,
		options?: CallOptions,
	): Promise<void> {
		await this.#rpc.unary(
			(c, m, o, cb) =>
				c.saveCheckpoint(
					{ ...attempt, checkpoint, namespace: this.#rpc.namespace },
					m,
					o,
					cb,
				),
			options,
		);
	}

	async prepareWait(
		attempt: AttemptRef,
		key: string,
		options?: CallOptions,
	): Promise<void> {
		await this.#rpc.unary(
			(c, m, o, cb) =>
				c.prepareWait(
					{ ...attempt, key, namespace: this.#rpc.namespace },
					m,
					o,
					cb,
				),
			options,
		);
	}

	async park(
		attempt: AttemptRef,
		key: string,
		options?: CallOptions,
	): Promise<void> {
		await this.#rpc.unary(
			(c, m, o, cb) =>
				c.parkAttempt(
					{ ...attempt, key, namespace: this.#rpc.namespace },
					m,
					o,
					cb,
				),
			options,
		);
	}
}
