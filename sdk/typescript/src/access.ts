import * as wire from "./gen/access/v1/access";
import {
	type CallOptions,
	type EndpointOptions,
	type Rpc,
	RpcError,
	RpcStatus,
	Transports,
	type Unary,
} from "./transport";

/** Report the verified principal and namespace memberships at one endpoint. */
export async function getCaller(
	endpoint: EndpointOptions,
	options?: CallOptions,
) {
	const transports = new Transports();
	try {
		return await transports
			.endpoint(endpoint, "", wire.AccessServiceClient, "access")
			.unary<wire.GetCallerResponse>(
				(client, metadata, budget, done) =>
					client.getCaller({}, metadata, budget, done),
				options,
			);
	} finally {
		transports.close();
	}
}

const authorityHeader = "x-agent-board-authority-id";

export interface AccessAuthorityOptions
	extends Omit<EndpointOptions, "token" | "tls"> {
	readonly token: string;
	readonly authorityId: string;
	readonly tls?: true | Uint8Array;
	/** Required for management; omit only when first identifying a caller. */
	readonly expectedPrincipal?: Readonly<wire.PrincipalKey>;
}

type ManagementReply =
	| { authorityId: string }
	| { receipt: wire.ManagementReceipt | undefined };

/** A direct, namespace-free TLS client for one explicitly pinned authority. */
export class AccessAuthority {
	readonly #transports = new Transports();
	readonly #caller: Rpc<wire.AccessServiceClient>;
	readonly #management: Rpc<wire.AccessManagementServiceClient>;
	readonly #authorityId: string;
	readonly #expectedPrincipal: Readonly<wire.PrincipalKey> | undefined;

	constructor(options: AccessAuthorityOptions) {
		const { address, token, authorityId, tls, timeoutMs, expectedPrincipal } =
			options;
		const port = /^(?:[a-z0-9.-]+|\[[\da-f:.]+\]):([1-9]\d{0,4})$/i.exec(
			address,
		)?.[1];
		if (!port || Number(port) > 65535)
			throw new TypeError("Access authority requires a host:port address");
		if (typeof token !== "string" || !/^[!-~]+$/.test(token))
			throw new TypeError("Access authority requires a bearer credential");
		if (typeof authorityId !== "string" || !/^[!-~]{1,128}$/.test(authorityId))
			throw new TypeError("Access authority requires an expected authority ID");
		if (tls !== undefined && tls !== true && !(tls instanceof Uint8Array))
			throw new TypeError("Access authority requires TLS");
		if (expectedPrincipal !== undefined) {
			const { kind, subjectId } = expectedPrincipal;
			if (!subjectId || !principalKind(kind))
				throw new TypeError("Invalid expected Access principal");
			this.#expectedPrincipal = { kind, subjectId };
		}
		this.#authorityId = authorityId;
		const endpoint: EndpointOptions = {
			address,
			token,
			tls: tls instanceof Uint8Array ? Buffer.from(tls) : tls,
			timeoutMs,
		};
		const profile = {
			headers: { [authorityHeader]: authorityId },
			singleAttempt: true as const,
		};
		this.#caller = this.#transports.endpoint(
			endpoint,
			"",
			wire.AccessServiceClient,
			"access",
			profile,
		);
		this.#management = this.#transports.endpoint(
			endpoint,
			"",
			wire.AccessManagementServiceClient,
			"access",
			profile,
		);
	}

	getCaller(options?: CallOptions): Promise<wire.GetCallerResponse> {
		return this.#readCaller(options);
	}

	async #readCaller(options?: CallOptions): Promise<wire.GetCallerResponse> {
		const out = await this.#caller.unary<wire.GetCallerResponse>(
			(client, ...call) => client.getCaller({}, ...call),
			options,
		);
		this.#checkAuthority(out.authorityId);
		const expected = this.#expectedPrincipal;
		if (
			!validCaller(out) ||
			(expected &&
				(out.subjectId !== expected.subjectId ||
					out.principalKind !== principalKind(expected.kind)))
		)
			throw new RpcError(
				RpcStatus.UNAVAILABLE,
				"Access authority did not return the expected caller",
			);
		return out;
	}

	createPrincipal(request: wire.CreatePrincipalRequest, options?: CallOptions) {
		return this.#call<wire.CreatePrincipalResponse>(
			(client, ...call) => client.createPrincipal(request, ...call),
			options,
		);
	}

	disablePrincipal(
		request: wire.DisablePrincipalRequest,
		options?: CallOptions,
	) {
		return this.#call<wire.DisablePrincipalResponse>(
			(client, ...call) => client.disablePrincipal(request, ...call),
			options,
		);
	}

	createNamespace(request: wire.CreateNamespaceRequest, options?: CallOptions) {
		return this.#call<wire.CreateNamespaceResponse>(
			(client, ...call) => client.createNamespace(request, ...call),
			options,
		);
	}

	setAssignment(request: wire.SetAssignmentRequest, options?: CallOptions) {
		return this.#call<wire.SetAssignmentResponse>(
			(client, ...call) => client.setAssignment(request, ...call),
			options,
		);
	}

	/** Compare and update without falling back to an unconditional upsert. */
	setAssignmentIfCurrent(
		request: wire.SetAssignmentIfCurrentRequest,
		options?: CallOptions,
	) {
		return this.#call<wire.SetAssignmentIfCurrentResponse>(
			(client, ...call) => client.setAssignmentIfCurrent(request, ...call),
			options,
		);
	}

	removeAssignment(
		request: wire.RemoveAssignmentRequest,
		options?: CallOptions,
	) {
		return this.#call<wire.RemoveAssignmentResponse>(
			(client, ...call) => client.removeAssignment(request, ...call),
			options,
		);
	}

	setAdmin(request: wire.SetAdminRequest, options?: CallOptions) {
		return this.#call<wire.SetAdminResponse>(
			(client, ...call) => client.setAdmin(request, ...call),
			options,
		);
	}

	issueCredential(request: wire.IssueCredentialRequest, options?: CallOptions) {
		return this.#call<wire.IssueCredentialResponse>(
			(client, ...call) => client.issueCredential(request, ...call),
			options,
		);
	}

	revokeCredential(
		request: wire.RevokeCredentialRequest,
		options?: CallOptions,
	) {
		return this.#call<wire.RevokeCredentialResponse>(
			(client, ...call) => client.revokeCredential(request, ...call),
			options,
		);
	}

	listPrincipals(request: wire.ListPrincipalsRequest, options?: CallOptions) {
		return this.#call<wire.ListPrincipalsResponse>(
			(client, ...call) => client.listPrincipals(request, ...call),
			options,
		);
	}

	listNamespaces(request: wire.ListNamespacesRequest, options?: CallOptions) {
		return this.#call<wire.ListNamespacesResponse>(
			(client, ...call) => client.listNamespaces(request, ...call),
			options,
		);
	}

	getPrincipal(request: wire.GetPrincipalRequest, options?: CallOptions) {
		return this.#call<wire.GetPrincipalResponse>(
			(client, ...call) => client.getPrincipal(request, ...call),
			options,
		);
	}

	getNamespace(request: wire.GetNamespaceRequest, options?: CallOptions) {
		return this.#call<wire.GetNamespaceResponse>(
			(client, ...call) => client.getNamespace(request, ...call),
			options,
		);
	}

	listAudit(request: wire.ListAuditRequest, options?: CallOptions) {
		return this.#call<wire.ListAuditResponse>(
			(client, ...call) => client.listAudit(request, ...call),
			options,
		);
	}

	getManagementReceipt(
		request: wire.GetManagementReceiptRequest,
		options?: CallOptions,
	) {
		return this.#call<wire.GetManagementReceiptResponse>(
			(client, ...call) => client.getManagementReceipt(request, ...call),
			options,
		);
	}

	/** Close only the local channels and cancel this client's pending calls. */
	close(): void {
		this.#transports.close();
	}

	async #call<R extends ManagementReply>(
		issue: Unary<wire.AccessManagementServiceClient, R>,
		options?: CallOptions,
	): Promise<R> {
		if (!this.#expectedPrincipal)
			throw new RpcError(
				RpcStatus.FAILED_PRECONDITION,
				"Access management requires an expected principal",
			);
		const budget = this.#management.budget(options);
		await this.#readCaller(budget);
		const out = await this.#management.unary(issue, budget);
		this.#checkAuthority(
			"receipt" in out ? out.receipt?.authorityId : out.authorityId,
		);
		return out;
	}

	#checkAuthority(id: string | undefined): void {
		if (id !== this.#authorityId)
			throw new RpcError(
				RpcStatus.UNAVAILABLE,
				"Access response does not match the configured authority",
			);
	}
}

function principalKind(kind: wire.PrincipalKind): string | undefined {
	switch (kind) {
		case wire.PrincipalKind.PRINCIPAL_KIND_USER:
			return "user";
		case wire.PrincipalKind.PRINCIPAL_KIND_WORKLOAD:
			return "workload";
	}
}

function validCaller(caller: wire.GetCallerResponse): boolean {
	if (
		!caller.subjectId ||
		(caller.principalKind !== "user" && caller.principalKind !== "workload") ||
		(caller.accessAdmin && caller.principalKind !== "user") ||
		caller.namespaces.length !== caller.admissions.length
	)
		return false;
	if (caller.admissions.length === 0) return true;
	const names = new Set(caller.namespaces);
	return caller.admissions.every(
		(a) =>
			a.namespace &&
			(a.role === wire.NamespaceRole.NAMESPACE_ROLE_MEMBER ||
				a.role === wire.NamespaceRole.NAMESPACE_ROLE_OPERATOR) &&
			names.delete(a.namespace),
	);
}
