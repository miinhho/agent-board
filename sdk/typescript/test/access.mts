import assert from "node:assert/strict";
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

function env(name: string): string {
	const value = process.env[name];
	if (!value) throw new Error(`Missing fixture input ${name}`);
	return value;
}

function statusIs(code: RpcError["code"]) {
	return (error: unknown) => error instanceof RpcError && error.code === code;
}

const options = {
	address: env("AB_ACCESS_ADDRESS"),
	token: env("AB_ACCESS_TOKEN"),
	authorityId: env("AB_ACCESS_AUTHORITY"),
	tls: readFileSync(env("AB_ACCESS_CA")),
	timeoutMs: 2500,
	expectedPrincipal: {
		kind: PrincipalKind.PRINCIPAL_KIND_USER,
		subjectId: env("AB_ACCESS_SUBJECT"),
	},
} satisfies AccessAuthorityOptions;
const clients: AccessAuthority[] = [];
function connect(settings: AccessAuthorityOptions) {
	const client = new AccessAuthority(settings);
	clients.push(client);
	return client;
}

async function currentReceiver() {
	const admin = connect(options);
	const caller = await admin.getCaller();
	assert.ok(caller.authorityId === options.authorityId);
	assert.equal(caller.subjectId, options.expectedPrincipal.subjectId);
	assert.equal(caller.accessAdmin, true);
	assert.deepEqual(caller.namespaces, []);
	assert.deepEqual(caller.admissions, []);

	const wrongPin = connect({ ...options, authorityId: "different-authority" });
	await assert.rejects(wrongPin.getCaller(), statusIs(RpcStatus.UNAVAILABLE));
	await assert.rejects(
		wrongPin.createNamespace({
			requestId: "wrong-pin",
			namespace: "wrong-pin",
		}),
		statusIs(RpcStatus.UNAVAILABLE),
	);
	const unbound = connect({ ...options, expectedPrincipal: undefined });
	assert.equal((await unbound.getCaller()).subjectId, caller.subjectId);
	await assert.rejects(
		unbound.listPrincipals(ListPrincipalsRequest.fromPartial({})),
		statusIs(RpcStatus.FAILED_PRECONDITION),
	);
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
	assert.ok(otherCredential.bearer);
	const other = connect({
		...options,
		token: otherCredential.bearer,
		expectedPrincipal: otherPrincipal,
	});
	assert.equal((await other.getCaller()).accessAdmin, true);
	const wrongBearer = connect({ ...options, token: otherCredential.bearer });
	await assert.rejects(
		wrongBearer.createNamespace({
			requestId: "wrong-before-check",
			namespace: "wrong-before-check",
		}),
		statusIs(RpcStatus.UNAVAILABLE),
	);
	await assert.rejects(
		wrongBearer.getCaller(),
		statusIs(RpcStatus.UNAVAILABLE),
	);
	await assert.rejects(
		wrongBearer.createNamespace({
			requestId: "wrong-after-check",
			namespace: "wrong-after-check",
		}),
		statusIs(RpcStatus.UNAVAILABLE),
	);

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
	assert.equal((await rotating.getCaller()).subjectId, caller.subjectId);
	const attributed = await rotating.createPrincipal({
		requestId: "snapshot-credential",
		principal: { ...otherPrincipal, subjectId: "snapshot-target" },
	});
	assert.equal(attributed.receipt?.event?.actor?.subjectId, caller.subjectId);
	assert.equal(
		attributed.receipt?.event?.actorCredentialId,
		"sdk-fixture-admin",
	);
	assert.equal(tokenReads, 1);

	const legacyOptions = { ...options, address: env("AB_LEGACY_ADDRESS") };
	const legacyCaller = await getCaller(legacyOptions);
	assert.equal(legacyCaller.subjectId, caller.subjectId);
	assert.deepEqual(legacyCaller.namespaces, ["legacy"]);
	const legacy = connect(legacyOptions);
	await assert.rejects(legacy.getCaller(), statusIs(RpcStatus.UNAVAILABLE));
	await assert.rejects(
		legacy.listPrincipals(ListPrincipalsRequest.fromPartial({})),
		statusIs(RpcStatus.UNAVAILABLE),
	);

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
	assert.ok(exactKey);
	const exact = await admin.getManagementReceipt({ key: exactKey });
	assert.deepEqual(exact.receipt, assigned.receipt);
	assert.equal(exact.receipt?.event?.actorCredentialId, "sdk-fixture-admin");
	assert.equal(
		exact.receipt?.event?.result?.previousAssignment,
		AssignmentState.ASSIGNMENT_STATE_UNASSIGNED,
	);
	assert.equal(
		exact.receipt?.event?.result?.resultingAssignment,
		AssignmentState.ASSIGNMENT_STATE_OPERATOR,
	);
	assert.equal(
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
	assert.ok(issued.bearer);
	const issuedId = issued.receipt?.event?.result?.credential?.id;
	assert.ok(issuedId);
	const replay = await admin.issueCredential(issue);
	assert.ok(replay.bearer === undefined);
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
	await assert.rejects(
		operator.getPrincipal(GetPrincipalRequest.fromPartial({ principal })),
		statusIs(RpcStatus.PERMISSION_DENIED),
	);
	await assert.rejects(
		operator.getManagementReceipt(
			GetManagementReceiptRequest.fromPartial({ key: exactKey }),
		),
		statusIs(RpcStatus.PERMISSION_DENIED),
	);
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
	await rejectWithoutResolverPolicy(options, legacyOptions, stale);
	assert.deepEqual((await operator.getCaller()).admissions, []);
	const explicit = await admin.setAssignmentIfCurrent(
		SetAssignmentIfCurrentRequest.fromPartial({
			...stale,
			requestId: "restore-red",
			role: NamespaceRole.NAMESPACE_ROLE_OPERATOR,
			expectedCurrentRole: AssignmentState.ASSIGNMENT_STATE_UNASSIGNED,
		}),
	);
	await assert.rejects(
		admin.getManagementReceipt({
			key: { ...exactKey, requestId: stale.requestId },
		}),
		statusIs(RpcStatus.NOT_FOUND),
	);
	const restored = await operator.getCaller();
	assert.deepEqual(restored.admissions, [
		{ namespace: "red", role: NamespaceRole.NAMESPACE_ROLE_OPERATOR },
	]);
	assert.ok(explicit.receipt?.event?.sequence !== undefined);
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
	await assert.rejects(
		operator.getCaller(),
		statusIs(RpcStatus.UNAUTHENTICATED),
	);
	admin.close();
	await assert.rejects(
		admin.getCaller(),
		statusIs(RpcStatus.FAILED_PRECONDITION),
	);
}

async function rejectWithoutResolverPolicy(
	options: AccessAuthorityOptions,
	legacy: AccessAuthorityOptions,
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
		await assert.rejects(
			witness.setAssignmentIfCurrent(stale),
			statusIs(RpcStatus.FAILED_PRECONDITION),
		);
		assert.equal(
			offered,
			0,
			"pinned client must not consult DNS service policy",
		);
		// The ordinary endpoint is a positive control for the resolver fixture.
		await getCaller(legacy);
		assert.ok(
			offered > 0,
			"ordinary transport did not consult the fixture resolver",
		);
	} finally {
		dns.resolveTxt = resolveTxt;
	}
}

async function previousReceiver() {
	const admin = connect(options);
	assert.equal((await admin.getCaller()).accessAdmin, true);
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
	assert.ok(exactKey);
	const detail = GetNamespaceRequest.fromPartial({ namespace });
	assert.equal(
		(await admin.getNamespace(detail)).assignments[0]?.role,
		NamespaceRole.NAMESPACE_ROLE_OPERATOR,
	);
	const removed = await admin.removeAssignment({
		requestId: "previous-remove",
		principal,
		namespace,
	});
	assert.ok(removed.receipt?.event?.sequence !== undefined);
	const requestId = "previous-stale-downgrade";
	await assert.rejects(
		admin.setAssignmentIfCurrent({
			requestId,
			principal,
			namespace,
			role: NamespaceRole.NAMESPACE_ROLE_MEMBER,
			expectedCurrentRole: AssignmentState.ASSIGNMENT_STATE_OPERATOR,
		}),
		statusIs(RpcStatus.UNIMPLEMENTED),
	);
	assert.deepEqual((await admin.getNamespace(detail)).assignments, []);
	await assert.rejects(
		admin.getManagementReceipt({ key: { ...exactKey, requestId } }),
		statusIs(RpcStatus.NOT_FOUND),
	);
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

try {
	if (process.env.AB_ACCESS_PRE_CAS === "1") await previousReceiver();
	else await currentReceiver();
} finally {
	for (const client of clients) client.close();
}
