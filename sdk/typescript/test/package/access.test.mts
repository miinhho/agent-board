import { promises as dns } from "node:dns";
import { readFileSync } from "node:fs";
import {
	AccessAuthority,
	type AccessAuthorityOptions,
	getCaller,
	RpcError,
	RpcStatus,
} from "@agent-board/sdk";
import {
	AssignmentState,
	GetManagementReceiptRequest,
	GetNamespaceRequest,
	GetPrincipalRequest,
	IssueCredentialRequest,
	ListAuditRequest,
	ListNamespacesRequest,
	ListPrincipalsRequest,
	NamespaceRole,
	PrincipalKind,
	RevokeCredentialRequest,
	SetAssignmentIfCurrentRequest,
} from "@agent-board/sdk/access/v1";
import { assert, expect, test } from "vitest";

function env(name: string): string {
	const value = process.env[name];
	if (!value) throw new Error(`Missing fixture input ${name}`);
	return value;
}

function statusIs(code: RpcError["code"]) {
	return (error: unknown) => error instanceof RpcError && error.code === code;
}

const connectionOptions = () =>
	({
		address: env("AB_ACCESS_ADDRESS"),
		token: env("AB_ACCESS_TOKEN"),
		authorityId: env("AB_ACCESS_AUTHORITY"),
		tls: readFileSync(env("AB_ACCESS_CA")),
		timeoutMs: 2500,
		expectedPrincipal: {
			kind: PrincipalKind.PRINCIPAL_KIND_USER,
			subjectId: env("AB_ACCESS_SUBJECT"),
		},
	}) satisfies AccessAuthorityOptions;
const clients: AccessAuthority[] = [];
function connect(settings: AccessAuthorityOptions) {
	const client = new AccessAuthority(settings);
	clients.push(client);
	return client;
}

async function currentReceiver(options: ReturnType<typeof connectionOptions>) {
	const admin = connect(options);
	const caller = await admin.getCaller();
	assert.strictEqual(caller.authorityId, options.authorityId);
	assert.strictEqual(caller.subjectId, options.expectedPrincipal.subjectId);
	assert.strictEqual(caller.accessAdmin, true);
	assert.deepEqual(caller.namespaces, []);
	assert.deepEqual(caller.admissions, []);

	const wrongPin = connect({ ...options, authorityId: "different-authority" });
	await expect(wrongPin.getCaller()).rejects.toSatisfy(
		statusIs(RpcStatus.UNAVAILABLE),
	);
	await expect(
		wrongPin.createNamespace({
			requestId: "wrong-pin",
			namespace: "wrong-pin",
		}),
	).rejects.toSatisfy(statusIs(RpcStatus.UNAVAILABLE));
	const unbound = connect({ ...options, expectedPrincipal: undefined });
	assert.strictEqual((await unbound.getCaller()).subjectId, caller.subjectId);
	await expect(
		unbound.listPrincipals(ListPrincipalsRequest.fromPartial({})),
	).rejects.toSatisfy(statusIs(RpcStatus.FAILED_PRECONDITION));
	const otherPrincipal = {
		kind: PrincipalKind.PRINCIPAL_KIND_USER,
		subjectId: "other-admin",
	};
	await admin.createPrincipal({
		requestId: "create-other-admin",
		principal: otherPrincipal,
	});
	await admin.setAdmin({
		requestId: "grant-other-admin",
		principal: otherPrincipal,
		accessAdmin: true,
	});
	const otherCredential = await admin.issueCredential(
		IssueCredentialRequest.fromPartial({
			requestId: "issue-other-admin",
			principal: otherPrincipal,
			label: "Other admin",
		}),
	);
	assert(otherCredential.bearer);
	const other = connect({
		...options,
		token: otherCredential.bearer,
		expectedPrincipal: otherPrincipal,
	});
	assert.strictEqual((await other.getCaller()).accessAdmin, true);
	const wrongBearer = connect({ ...options, token: otherCredential.bearer });
	await expect(
		wrongBearer.createNamespace({
			requestId: "wrong-before-check",
			namespace: "wrong-before-check",
		}),
	).rejects.toSatisfy(statusIs(RpcStatus.UNAVAILABLE));
	await expect(wrongBearer.getCaller()).rejects.toSatisfy(
		statusIs(RpcStatus.UNAVAILABLE),
	);
	await expect(
		wrongBearer.createNamespace({
			requestId: "wrong-after-check",
			namespace: "wrong-after-check",
		}),
	).rejects.toSatisfy(statusIs(RpcStatus.UNAVAILABLE));

	const alternateBearer = otherCredential.bearer;
	let tokenReads = 0;
	const rotating = connect({
		...options,
		get token() {
			// A constructor read and a caller-stub read would both see the
			// right identity; only a separate management-stub read would drift.
			return ++tokenReads <= 2 ? options.token : alternateBearer;
		},
	});
	assert.strictEqual((await rotating.getCaller()).subjectId, caller.subjectId);
	const attributed = await rotating.createPrincipal({
		requestId: "snapshot-credential",
		principal: { ...otherPrincipal, subjectId: "snapshot-target" },
	});
	assert.strictEqual(
		attributed.receipt?.event?.actor?.subjectId,
		caller.subjectId,
	);
	assert.strictEqual(
		attributed.receipt?.event?.actorCredentialId,
		"sdk-fixture-admin",
	);
	assert.strictEqual(tokenReads, 1);

	const inboxOptions = { ...options, address: env("AB_INBOX_ADDRESS") };
	const inboxCaller = await getCaller(inboxOptions);
	assert.strictEqual(inboxCaller.subjectId, caller.subjectId);
	assert.strictEqual(inboxCaller.authorityId, env("AB_INBOX_AUTHORITY"));
	assert.deepEqual(inboxCaller.namespaces, ["inbox-sdk"]);
	assert.strictEqual(inboxCaller.accessAdmin, false);
	assert.deepEqual(inboxCaller.admissions, []);
	const wrongEndpoint = connect(inboxOptions);
	await expect(wrongEndpoint.getCaller()).rejects.toSatisfy(
		statusIs(RpcStatus.UNAVAILABLE),
	);
	const inbox = connect({
		...inboxOptions,
		authorityId: inboxCaller.authorityId,
	});
	await expect(inbox.getCaller()).rejects.toSatisfy(
		statusIs(RpcStatus.UNAVAILABLE),
	);
	await expect(
		inbox.listPrincipals(ListPrincipalsRequest.fromPartial({})),
	).rejects.toSatisfy(statusIs(RpcStatus.UNAVAILABLE));

	const principal = {
		kind: PrincipalKind.PRINCIPAL_KIND_USER,
		subjectId: "alice",
	};
	await admin.createPrincipal({ requestId: "create-alice", principal });
	await admin.createNamespace({ requestId: "create-red", namespace: "red" });
	const assigned = await admin.setAssignmentIfCurrent(
		SetAssignmentIfCurrentRequest.fromPartial({
			requestId: "alice-red",
			principal,
			namespace: "red",
			role: NamespaceRole.NAMESPACE_ROLE_OPERATOR,
			expectedCurrentRole: AssignmentState.ASSIGNMENT_STATE_UNASSIGNED,
		}),
	);
	const exactKey = assigned.receipt?.event?.key;
	assert(exactKey);
	const exact = await admin.getManagementReceipt({ key: exactKey });
	assert.deepEqual(exact.receipt, assigned.receipt);
	assert.strictEqual(
		exact.receipt?.event?.actorCredentialId,
		"sdk-fixture-admin",
	);
	assert.strictEqual(
		exact.receipt?.event?.result?.previousAssignment,
		AssignmentState.ASSIGNMENT_STATE_UNASSIGNED,
	);
	assert.strictEqual(
		exact.receipt?.event?.result?.resultingAssignment,
		AssignmentState.ASSIGNMENT_STATE_OPERATOR,
	);
	assert.strictEqual(
		(
			await admin.listPrincipals(
				ListPrincipalsRequest.fromPartial({
					namespace: "red",
					pageSize: 1,
				}),
			)
		).principals[0]?.principal?.subjectId,
		"alice",
	);
	assert.deepEqual(
		(await admin.listNamespaces(ListNamespacesRequest.fromPartial({})))
			.namespaces,
		["red"],
	);

	const issue = IssueCredentialRequest.fromPartial({
		requestId: "issue-alice",
		principal,
		label: "Alice CLI",
	});
	const issued = await admin.issueCredential(issue);
	assert(issued.bearer);
	const issuedId = issued.receipt?.event?.result?.credential?.id;
	assert(issuedId);
	const replay = await admin.issueCredential(issue);
	assert.isUndefined(replay.bearer);
	assert.deepEqual(replay.receipt, issued.receipt);
	const operator = connect({
		...options,
		token: issued.bearer,
		expectedPrincipal: principal,
	});
	assert.deepEqual((await operator.getCaller()).admissions, [
		{
			namespace: "red",
			role: NamespaceRole.NAMESPACE_ROLE_OPERATOR,
		},
	]);
	await expect(
		operator.getPrincipal(GetPrincipalRequest.fromPartial({ principal })),
	).rejects.toSatisfy(statusIs(RpcStatus.PERMISSION_DENIED));
	await expect(
		operator.getManagementReceipt(
			GetManagementReceiptRequest.fromPartial({ key: exactKey }),
		),
	).rejects.toSatisfy(statusIs(RpcStatus.PERMISSION_DENIED));
	await admin.removeAssignment({
		requestId: "remove-red",
		principal,
		namespace: "red",
	});
	const stale = SetAssignmentIfCurrentRequest.fromPartial({
		requestId: "stale-downgrade",
		principal,
		namespace: "red",
		role: NamespaceRole.NAMESPACE_ROLE_MEMBER,
		expectedCurrentRole: AssignmentState.ASSIGNMENT_STATE_OPERATOR,
	});
	await rejectWithoutResolverPolicy(options, inboxOptions, stale);
	assert.deepEqual((await operator.getCaller()).admissions, []);
	const explicit = await admin.setAssignmentIfCurrent(
		SetAssignmentIfCurrentRequest.fromPartial({
			...stale,
			requestId: "restore-red",
			role: NamespaceRole.NAMESPACE_ROLE_OPERATOR,
			expectedCurrentRole: AssignmentState.ASSIGNMENT_STATE_UNASSIGNED,
		}),
	);
	await expect(
		admin.getManagementReceipt({
			key: { ...exactKey, requestId: stale.requestId },
		}),
	).rejects.toSatisfy(statusIs(RpcStatus.NOT_FOUND));
	const restored = await operator.getCaller();
	assert.deepEqual(restored.admissions, [
		{ namespace: "red", role: NamespaceRole.NAMESPACE_ROLE_OPERATOR },
	]);
	assert(explicit.receipt?.event?.sequence !== undefined);
	assert.deepEqual(
		(
			await admin.listAudit(
				ListAuditRequest.fromPartial({
					afterSequence: explicit.receipt.event.sequence,
				}),
			)
		).events,
		[],
	);
	await admin.revokeCredential(
		RevokeCredentialRequest.fromPartial({
			requestId: "revoke-alice",
			principal,
			credentialId: issuedId,
		}),
	);
	await expect(operator.getCaller()).rejects.toSatisfy(
		statusIs(RpcStatus.UNAUTHENTICATED),
	);
	admin.close();
	await expect(admin.getCaller()).rejects.toSatisfy(
		statusIs(RpcStatus.FAILED_PRECONDITION),
	);
}

async function rejectWithoutResolverPolicy(
	options: AccessAuthorityOptions,
	inbox: AccessAuthorityOptions,
	stale: SetAssignmentIfCurrentRequest,
) {
	const resolveTxt = dns.resolveTxt;
	let offered = 0;
	dns.resolveTxt = (host) => {
		if (host !== "localhost") return resolveTxt(host);
		offered++;
		return Promise.resolve([
			[
				`grpc_config=${JSON.stringify([
					{
						serviceConfig: {
							methodConfig: [
								{
									name: [
										{
											service: "access.v1.AccessManagementService",
											method: "SetAssignmentIfCurrent",
										},
									],
									retryPolicy: {
										maxAttempts: 2,
										initialBackoff: "0.01s",
										maxBackoff: "0.01s",
										backoffMultiplier: 1,
										retryableStatusCodes: ["FAILED_PRECONDITION"],
									},
								},
							],
						},
					},
				])}`,
			],
		]);
	};
	try {
		const witness = connect(options);
		await expect(witness.setAssignmentIfCurrent(stale)).rejects.toSatisfy(
			statusIs(RpcStatus.FAILED_PRECONDITION),
		);
		assert.strictEqual(
			offered,
			0,
			"pinned client must not consult DNS service policy",
		);
		// The ordinary endpoint is a positive control for the resolver fixture.
		await getCaller(inbox);
		assert(
			offered > 0,
			"ordinary transport did not consult the fixture resolver",
		);
	} finally {
		dns.resolveTxt = resolveTxt;
	}
}

async function previousReceiver(options: ReturnType<typeof connectionOptions>) {
	const admin = connect(options);
	assert.strictEqual((await admin.getCaller()).accessAdmin, true);
	const principal = {
		kind: PrincipalKind.PRINCIPAL_KIND_USER,
		subjectId: "previous-alice",
	};
	const namespace = "red";
	await admin.createPrincipal({
		requestId: "create-previous-alice",
		principal,
	});
	await admin.createNamespace({ requestId: "create-previous-red", namespace });
	const assigned = await admin.setAssignment({
		requestId: "previous-operator",
		principal,
		namespace,
		role: NamespaceRole.NAMESPACE_ROLE_OPERATOR,
	});
	const exactKey = assigned.receipt?.event?.key;
	assert(exactKey);
	const detail = GetNamespaceRequest.fromPartial({ namespace });
	assert.strictEqual(
		(await admin.getNamespace(detail)).assignments[0]?.role,
		NamespaceRole.NAMESPACE_ROLE_OPERATOR,
	);
	const removed = await admin.removeAssignment({
		requestId: "previous-remove",
		principal,
		namespace,
	});
	assert(removed.receipt?.event?.sequence !== undefined);
	const requestId = "previous-stale-downgrade";
	await expect(
		admin.setAssignmentIfCurrent({
			requestId,
			principal,
			namespace,
			role: NamespaceRole.NAMESPACE_ROLE_MEMBER,
			expectedCurrentRole: AssignmentState.ASSIGNMENT_STATE_OPERATOR,
		}),
	).rejects.toSatisfy(statusIs(RpcStatus.UNIMPLEMENTED));
	assert.deepEqual((await admin.getNamespace(detail)).assignments, []);
	await expect(
		admin.getManagementReceipt({ key: { ...exactKey, requestId } }),
	).rejects.toSatisfy(statusIs(RpcStatus.NOT_FOUND));
	assert.deepEqual(
		(
			await admin.listAudit(
				ListAuditRequest.fromPartial({
					afterSequence: removed.receipt.event.sequence,
				}),
			)
		).events,
		[],
	);
}

const preCAS = process.env.AB_ACCESS_PRE_CAS === "1";
test(preCAS
	? "Access against a pre-CAS receiver"
	: "Access against the current receiver", async () => {
	const options = connectionOptions();
	try {
		if (preCAS) await previousReceiver(options);
		else await currentReceiver(options);
	} finally {
		for (const client of clients) client.close();
	}
}, 15_000);
