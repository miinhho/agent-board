import assert from "node:assert/strict";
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
	GetPrincipalRequest,
	IssueCredentialRequest,
	ListNamespacesRequest,
	ListPrincipalsRequest,
	NamespaceRole,
	PrincipalKind,
	RevokeCredentialRequest,
	SetAssignmentRequest,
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

try {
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
	const wrongSubject = connect({
		...options,
		expectedPrincipal: {
			...options.expectedPrincipal,
			subjectId: "wrong-user",
		},
	});
	await assert.rejects(
		wrongSubject.getCaller(),
		statusIs(RpcStatus.UNAVAILABLE),
	);

	const legacyOptions = { ...options, address: env("AB_LEGACY_ADDRESS") };
	const legacyCaller = await getCaller(legacyOptions);
	assert.equal(legacyCaller.subjectId, caller.subjectId);
	assert.deepEqual(legacyCaller.namespaces, ["legacy"]);
	const legacy = connect(legacyOptions);
	await assert.rejects(legacy.getCaller(), statusIs(RpcStatus.UNAVAILABLE));
	await assert.rejects(
		legacy.listPrincipals(ListPrincipalsRequest.fromPartial({})),
		statusIs(RpcStatus.UNIMPLEMENTED),
	);

	const principal = {
		kind: PrincipalKind.PRINCIPAL_KIND_USER,
		subjectId: "alice",
	};
	await admin.createPrincipal({ requestId: "create-alice", principal });
	await admin.createNamespace({ requestId: "create-red", namespace: "red" });
	const assigned = await admin.setAssignment(
		SetAssignmentRequest.fromPartial({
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
	await assert.rejects(
		admin.setAssignment(
			SetAssignmentRequest.fromPartial({
				requestId: "stale-downgrade",
				principal,
				namespace: "red",
				role: NamespaceRole.NAMESPACE_ROLE_MEMBER,
				expectedCurrentRole: AssignmentState.ASSIGNMENT_STATE_OPERATOR,
			}),
		),
		statusIs(RpcStatus.FAILED_PRECONDITION),
	);
	assert.deepEqual((await operator.getCaller()).admissions, []);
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
} finally {
	for (const client of clients) client.close();
}
