import type { ClaimResponse, InboxServiceClient } from "./gen/inbox/v1/inbox";
import type { Timestamp } from "./time";
import {
	type CallOptions,
	type Rpc,
	RpcError,
	RpcStatus,
	required,
} from "./transport";

export interface Delivery {
	readonly messageId: string;
	readonly namespace: string;
	readonly publisherSubjectId: string;
	readonly publisherKind: string;
	readonly payload: Buffer;
	readonly subscriptionId: string;
	readonly deliveryId: string;
	readonly expiresAt?: Timestamp;
	ack(options?: CallOptions): Promise<void>;
	reject(reason: string, options?: CallOptions): Promise<void>;
}

export class Inbox {
	readonly #rpc: Rpc<InboxServiceClient>;
	/** @internal */
	constructor(rpc: Rpc<InboxServiceClient>) {
		this.#rpc = rpc;
	}

	async publish(
		topic: string,
		messageId: string,
		payload: Buffer,
		options?: CallOptions,
	): Promise<void> {
		await this.#rpc.unary(
			(c, m, o, cb) =>
				c.publish(
					{ namespace: this.#rpc.namespace, topic, messageId, payload },
					m,
					o,
					cb,
				),
			options,
		);
	}

	async subscribe(
		topic: string,
		subscriptionId: string,
		options?: CallOptions,
	): Promise<void> {
		await this.#rpc.unary(
			(c, m, o, cb) =>
				c.subscribe(
					{ namespace: this.#rpc.namespace, topic, subscriptionId },
					m,
					o,
					cb,
				),
			options,
		);
	}

	async claim(
		subscriptionId: string,
		options?: CallOptions,
	): Promise<Delivery | undefined> {
		const { delivery } = await this.#rpc.unary<ClaimResponse>(
			(c, m, o, cb) =>
				c.claim({ namespace: this.#rpc.namespace, subscriptionId }, m, o, cb),
			options,
		);
		if (!delivery) return undefined;
		const { lease: received, ...message } = delivery;
		const lease = required(received, "delivery lease");
		if (lease.namespace !== this.#rpc.namespace)
			throw new RpcError(
				RpcStatus.DATA_LOSS,
				"Inbox returned a lease in a different namespace",
			);
		return {
			...message,
			namespace: lease.namespace,
			subscriptionId: lease.subscriptionId,
			deliveryId: lease.deliveryId,
			expiresAt: lease.expiresAt && { ...lease.expiresAt },
			ack: async (options) => {
				await this.#rpc.unary(
					(c, m, o, cb) =>
						c.ack({ namespace: lease.namespace, lease }, m, o, cb),
					options,
				);
			},
			reject: async (reason, options) => {
				await this.#rpc.unary(
					(c, m, o, cb) =>
						c.reject({ namespace: lease.namespace, lease, reason }, m, o, cb),
					options,
				);
			},
		};
	}
}
