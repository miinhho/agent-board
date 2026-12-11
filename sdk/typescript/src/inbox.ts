import type {
	ClaimResponse,
	GetDeliveryResponse,
	InboxServiceClient,
	PublishResponse,
	RegisterSubscriptionResponse,
} from "./gen/inbox/v1/inbox";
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

export interface SubscriptionSummary {
	readonly subscriptionId: string;
	readonly topic: string;
	readonly workloadId: string;
	readonly topicOmitted: boolean;
	readonly workloadIdOmitted: boolean;
}

export interface SubscriptionWorkloadPage {
	readonly workloadIds: string[];
	readonly nextPageToken: string;
}

export interface ListSubscriptionWorkloadsOptions extends CallOptions {
	readonly pageToken?: string;
	readonly pageSize?: number;
}

export interface SubscriptionPage {
	readonly subscriptions: SubscriptionSummary[];
	readonly nextAfterSubscriptionId: string;
}

export interface ListSubscriptionsOptions extends CallOptions {
	readonly afterSubscriptionId?: string;
	readonly pageSize?: number;
}

export interface SearchSubscriptionsOptions extends ListSubscriptionsOptions {
	readonly subscriptionId?: string;
	readonly topic?: string;
}

export interface DeliverySummary {
	readonly deliveryId: string;
	readonly messageId: string;
	readonly publisherSubjectId: string;
	readonly publisherKind: string;
	readonly state: string;
	readonly messageIdOmitted: boolean;
	readonly publisherSubjectIdOmitted: boolean;
}

export interface DeliveryPage {
	readonly deliveries: DeliverySummary[];
	readonly nextAfterDeliveryId: string;
}

export interface PublicationReceipt {
	readonly messageId: string;
}

export interface SubscriptionReceipt {
	readonly subscriptionId: string;
}

export interface PublicationDeliverySummary {
	readonly deliveryId: string;
	readonly subscriptionId: string;
	readonly state: string;
	readonly subscriptionIdOmitted: boolean;
}

export interface PublicationDeliveryPage {
	readonly deliveries: PublicationDeliverySummary[];
	readonly nextAfterDeliveryId: string;
}

export interface ListDeliveriesOptions extends CallOptions {
	readonly afterDeliveryId?: string;
	readonly pageSize?: number;
}

export type DeliveryState = "pending" | "acked" | "rejected";

export interface SearchDeliveriesOptions extends ListDeliveriesOptions {
	readonly messageId?: string;
	readonly state?: DeliveryState;
}

export interface DeliveryDetail {
	readonly delivery: DeliverySummary;
	readonly payloadPreview: Buffer;
	readonly payloadTruncated: boolean;
	readonly rejectionReason: string;
	readonly rejectionReasonOmitted: boolean;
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
		await this.#publish(topic, messageId, payload, options);
	}

	/** Returns durable acceptance, not a delivery or processing result. */
	async publishWithReceipt(
		topic: string,
		messageId: string,
		payload: Buffer,
		options?: CallOptions,
	): Promise<PublicationReceipt> {
		const reply = await this.#publish(topic, messageId, payload, options);
		return required(reply.receipt, "publication receipt");
	}

	#publish(
		topic: string,
		messageId: string,
		payload: Buffer,
		options?: CallOptions,
	): Promise<PublishResponse> {
		return this.#rpc.unary(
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

	async registerSubscription(
		topic: string,
		subscriptionId: string,
		workloadId: string,
		options?: CallOptions,
	): Promise<void> {
		await this.#registerSubscription(
			topic,
			subscriptionId,
			workloadId,
			options,
		);
	}

	async registerSubscriptionWithReceipt(
		topic: string,
		subscriptionId: string,
		workloadId: string,
		options?: CallOptions,
	): Promise<SubscriptionReceipt> {
		const reply = await this.#registerSubscription(
			topic,
			subscriptionId,
			workloadId,
			options,
		);
		return required(reply.receipt, "subscription receipt");
	}

	#registerSubscription(
		topic: string,
		subscriptionId: string,
		workloadId: string,
		options?: CallOptions,
	): Promise<RegisterSubscriptionResponse> {
		return this.#rpc.unary(
			(c, m, o, cb) =>
				c.registerSubscription(
					{ namespace: this.#rpc.namespace, topic, subscriptionId, workloadId },
					m,
					o,
					cb,
				),
			options,
		);
	}

	/** Requires an Access-backed namespace operator. */
	listSubscriptionWorkloads(
		options?: ListSubscriptionWorkloadsOptions,
	): Promise<SubscriptionWorkloadPage> {
		return this.#rpc.unary(
			(c, m, o, cb) =>
				c.listSubscriptionWorkloads(
					{
						namespace: this.#rpc.namespace,
						pageToken: options?.pageToken ?? "",
						pageSize: options?.pageSize ?? 0,
					},
					m,
					o,
					cb,
				),
			options,
		);
	}

	listSubscriptions(
		options?: ListSubscriptionsOptions,
	): Promise<SubscriptionPage> {
		return this.#rpc.unary(
			(c, m, o, cb) =>
				c.listSubscriptions(
					{
						namespace: this.#rpc.namespace,
						afterSubscriptionId: options?.afterSubscriptionId ?? "",
						pageSize: options?.pageSize ?? 0,
					},
					m,
					o,
					cb,
				),
			options,
		);
	}

	searchSubscriptions(
		options?: SearchSubscriptionsOptions,
	): Promise<SubscriptionPage> {
		return this.#rpc.unary(
			(c, m, o, cb) =>
				c.searchSubscriptions(
					{
						namespace: this.#rpc.namespace,
						afterSubscriptionId: options?.afterSubscriptionId ?? "",
						pageSize: options?.pageSize ?? 0,
						subscriptionId: options?.subscriptionId ?? "",
						topic: options?.topic ?? "",
					},
					m,
					o,
					cb,
				),
			options,
		);
	}

	listDeliveries(
		subscriptionId: string,
		options?: ListDeliveriesOptions,
	): Promise<DeliveryPage> {
		return this.#rpc.unary(
			(c, m, o, cb) =>
				c.listDeliveries(
					{
						namespace: this.#rpc.namespace,
						subscriptionId,
						afterDeliveryId: options?.afterDeliveryId ?? "",
						pageSize: options?.pageSize ?? 0,
					},
					m,
					o,
					cb,
				),
			options,
		);
	}

	searchDeliveries(
		subscriptionId: string,
		options?: SearchDeliveriesOptions,
	): Promise<DeliveryPage> {
		return this.#rpc.unary(
			(c, m, o, cb) =>
				c.searchDeliveries(
					{
						namespace: this.#rpc.namespace,
						subscriptionId,
						afterDeliveryId: options?.afterDeliveryId ?? "",
						pageSize: options?.pageSize ?? 0,
						messageId: options?.messageId ?? "",
						state: options?.state ?? "",
					},
					m,
					o,
					cb,
				),
			options,
		);
	}

	/** Requires namespace operator access. */
	listPublicationDeliveries(
		messageId: string,
		options?: ListDeliveriesOptions,
	): Promise<PublicationDeliveryPage> {
		return this.#rpc.unary(
			(c, m, o, cb) =>
				c.listPublicationDeliveries(
					{
						namespace: this.#rpc.namespace,
						messageId,
						afterDeliveryId: options?.afterDeliveryId ?? "",
						pageSize: options?.pageSize ?? 0,
					},
					m,
					o,
					cb,
				),
			options,
		);
	}

	async getDelivery(
		subscriptionId: string,
		deliveryId: string,
		options?: CallOptions,
	): Promise<DeliveryDetail> {
		const reply = await this.#rpc.unary<GetDeliveryResponse>(
			(c, m, o, cb) =>
				c.getDelivery(
					{ namespace: this.#rpc.namespace, subscriptionId, deliveryId },
					m,
					o,
					cb,
				),
			options,
		);
		return { ...reply, delivery: required(reply.delivery, "delivery summary") };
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
