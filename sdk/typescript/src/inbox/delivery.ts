import type { ClaimResponse, InboxServiceClient } from "../gen/inbox/v1/inbox";
import type { Timestamp } from "../time";
import {
	type CallOptions,
	type Rpc,
	RpcError,
	RpcStatus,
	required,
} from "../transport";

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

export async function claim(
	rpc: Rpc<InboxServiceClient>,
	subscriptionId: string,
	options?: CallOptions,
): Promise<Delivery | undefined> {
	const { delivery } = await rpc.unary<ClaimResponse>(
		(c, m, o, cb) =>
			c.claim({ namespace: rpc.namespace, subscriptionId }, m, o, cb),
		options,
	);
	if (!delivery) return undefined;
	const { lease: received, ...message } = delivery;
	const lease = required(received, "delivery lease");
	if (lease.namespace !== rpc.namespace)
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
			await rpc.unary(
				(c, m, o, cb) => c.ack({ namespace: lease.namespace, lease }, m, o, cb),
				options,
			);
		},
		reject: async (reason, options) => {
			await rpc.unary(
				(c, m, o, cb) =>
					c.reject({ namespace: lease.namespace, lease, reason }, m, o, cb),
				options,
			);
		},
	};
}
