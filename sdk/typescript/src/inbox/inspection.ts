import type {
	GetDeliveryResponse,
	InboxServiceClient,
} from "../gen/inbox/v1/inbox";
import { type CallOptions, type Rpc, required } from "../transport";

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

/** Requires an Access-backed namespace operator. */
export function listSubscriptionWorkloads(
	rpc: Rpc<InboxServiceClient>,
	options?: ListSubscriptionWorkloadsOptions,
): Promise<SubscriptionWorkloadPage> {
	return rpc.unary(
		(c, m, o, cb) =>
			c.listSubscriptionWorkloads(
				{
					namespace: rpc.namespace,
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

export function listSubscriptions(
	rpc: Rpc<InboxServiceClient>,
	options?: ListSubscriptionsOptions,
): Promise<SubscriptionPage> {
	return rpc.unary(
		(c, m, o, cb) =>
			c.listSubscriptions(
				{
					namespace: rpc.namespace,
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

export function searchSubscriptions(
	rpc: Rpc<InboxServiceClient>,
	options?: SearchSubscriptionsOptions,
): Promise<SubscriptionPage> {
	return rpc.unary(
		(c, m, o, cb) =>
			c.searchSubscriptions(
				{
					namespace: rpc.namespace,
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

export function listDeliveries(
	rpc: Rpc<InboxServiceClient>,
	subscriptionId: string,
	options?: ListDeliveriesOptions,
): Promise<DeliveryPage> {
	return rpc.unary(
		(c, m, o, cb) =>
			c.listDeliveries(
				{
					namespace: rpc.namespace,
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

export function searchDeliveries(
	rpc: Rpc<InboxServiceClient>,
	subscriptionId: string,
	options?: SearchDeliveriesOptions,
): Promise<DeliveryPage> {
	return rpc.unary(
		(c, m, o, cb) =>
			c.searchDeliveries(
				{
					namespace: rpc.namespace,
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
export function listPublicationDeliveries(
	rpc: Rpc<InboxServiceClient>,
	messageId: string,
	options?: ListDeliveriesOptions,
): Promise<PublicationDeliveryPage> {
	return rpc.unary(
		(c, m, o, cb) =>
			c.listPublicationDeliveries(
				{
					namespace: rpc.namespace,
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

export async function getDelivery(
	rpc: Rpc<InboxServiceClient>,
	subscriptionId: string,
	deliveryId: string,
	options?: CallOptions,
): Promise<DeliveryDetail> {
	const reply = await rpc.unary<GetDeliveryResponse>(
		(c, m, o, cb) =>
			c.getDelivery(
				{ namespace: rpc.namespace, subscriptionId, deliveryId },
				m,
				o,
				cb,
			),
		options,
	);
	return { ...reply, delivery: required(reply.delivery, "delivery summary") };
}
