import type {
	InboxServiceClient,
	PublishResponse,
	RegisterSubscriptionResponse,
} from "./gen/inbox/v1/inbox";
import { type Delivery, claim } from "./inbox/delivery";
import {
	type DeliveryDetail,
	type DeliveryPage,
	type ListDeliveriesOptions,
	type ListSubscriptionWorkloadsOptions,
	type ListSubscriptionsOptions,
	type PublicationDeliveryPage,
	type SearchDeliveriesOptions,
	type SearchSubscriptionsOptions,
	type SubscriptionPage,
	type SubscriptionWorkloadPage,
	getDelivery,
	listDeliveries,
	listPublicationDeliveries,
	listSubscriptionWorkloads,
	listSubscriptions,
	searchDeliveries,
	searchSubscriptions,
} from "./inbox/inspection";
import { type CallOptions, type Rpc, required } from "./transport";

export type { Delivery } from "./inbox/delivery";
export type {
	DeliveryDetail,
	DeliveryPage,
	DeliveryState,
	DeliverySummary,
	ListDeliveriesOptions,
	ListSubscriptionWorkloadsOptions,
	ListSubscriptionsOptions,
	PublicationDeliveryPage,
	PublicationDeliverySummary,
	SearchDeliveriesOptions,
	SearchSubscriptionsOptions,
	SubscriptionPage,
	SubscriptionSummary,
	SubscriptionWorkloadPage,
} from "./inbox/inspection";

export interface PublicationReceipt {
	readonly messageId: string;
}

export interface SubscriptionReceipt {
	readonly subscriptionId: string;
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
		return listSubscriptionWorkloads(this.#rpc, options);
	}

	listSubscriptions(
		options?: ListSubscriptionsOptions,
	): Promise<SubscriptionPage> {
		return listSubscriptions(this.#rpc, options);
	}

	searchSubscriptions(
		options?: SearchSubscriptionsOptions,
	): Promise<SubscriptionPage> {
		return searchSubscriptions(this.#rpc, options);
	}

	listDeliveries(
		subscriptionId: string,
		options?: ListDeliveriesOptions,
	): Promise<DeliveryPage> {
		return listDeliveries(this.#rpc, subscriptionId, options);
	}

	searchDeliveries(
		subscriptionId: string,
		options?: SearchDeliveriesOptions,
	): Promise<DeliveryPage> {
		return searchDeliveries(this.#rpc, subscriptionId, options);
	}

	/** Requires namespace operator access. */
	listPublicationDeliveries(
		messageId: string,
		options?: ListDeliveriesOptions,
	): Promise<PublicationDeliveryPage> {
		return listPublicationDeliveries(this.#rpc, messageId, options);
	}

	async getDelivery(
		subscriptionId: string,
		deliveryId: string,
		options?: CallOptions,
	): Promise<DeliveryDetail> {
		return getDelivery(this.#rpc, subscriptionId, deliveryId, options);
	}

	async claim(
		subscriptionId: string,
		options?: CallOptions,
	): Promise<Delivery | undefined> {
		return claim(this.#rpc, subscriptionId, options);
	}
}
