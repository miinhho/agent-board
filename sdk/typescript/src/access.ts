import {
	AccessServiceClient,
	type GetCallerResponse,
} from "./gen/access/v1/access";
import {
	type CallOptions,
	type EndpointOptions,
	Transports,
} from "./transport";

/** Report the verified principal and namespace memberships at one endpoint. */
export async function getCaller(
	endpoint: EndpointOptions,
	options?: CallOptions,
) {
	const transports = new Transports();
	try {
		return await transports
			.endpoint(endpoint, "", AccessServiceClient, "access")
			.unary<GetCallerResponse>(
				(client, metadata, budget, done) =>
					client.getCaller({}, metadata, budget, done),
				options,
			);
	} finally {
		transports.close();
	}
}
