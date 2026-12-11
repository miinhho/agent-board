import type * as assignmentWire from "../gen/execution/v1/workload_assignment";
import { type CallOptions, type Rpc, required } from "../transport";

export type WorkloadAssignment = assignmentWire.WorkloadAssignment;
export type WorkloadAssignmentReceipt = Omit<
	assignmentWire.WorkloadAssignmentReceipt,
	"assignment"
> & { assignment: WorkloadAssignment };

function workloadAssignmentReceipt(
	value: assignmentWire.WorkloadAssignmentReceipt | undefined,
): WorkloadAssignmentReceipt {
	const receipt = required(value, "workload assignment receipt");
	return {
		...receipt,
		assignment: required(receipt.assignment, "workload assignment"),
	};
}

export async function getWorkloadAssignment(
	rpc: Rpc<assignmentWire.ExecutionWorkloadAssignmentServiceClient>,
	ownerId: string,
	options?: CallOptions,
): Promise<WorkloadAssignment> {
	const { assignment } =
		await rpc.unary<assignmentWire.GetWorkloadAssignmentResponse>(
			(c, m, o, cb) =>
				c.getWorkloadAssignment(
					{ namespace: rpc.namespace, ownerId },
					m,
					o,
					cb,
				),
			options,
		);
	return required(assignment, "workload assignment");
}

export async function setWorkloadAssignment(
	rpc: Rpc<assignmentWire.ExecutionWorkloadAssignmentServiceClient>,
	ownerId: string,
	workloadId: string,
	requestId: string,
	expectedRevision: bigint,
	options?: CallOptions,
): Promise<WorkloadAssignmentReceipt> {
	const { receipt } =
		await rpc.unary<assignmentWire.SetWorkloadAssignmentResponse>(
			(c, m, o, cb) =>
				c.setWorkloadAssignment(
					{
						namespace: rpc.namespace,
						ownerId,
						workloadId,
						requestId,
						expectedRevision,
					},
					m,
					o,
					cb,
				),
			options,
		);
	return workloadAssignmentReceipt(receipt);
}

export async function clearWorkloadAssignment(
	rpc: Rpc<assignmentWire.ExecutionWorkloadAssignmentServiceClient>,
	ownerId: string,
	requestId: string,
	expectedRevision: bigint,
	options?: CallOptions,
): Promise<WorkloadAssignmentReceipt> {
	const { receipt } =
		await rpc.unary<assignmentWire.ClearWorkloadAssignmentResponse>(
			(c, m, o, cb) =>
				c.clearWorkloadAssignment(
					{ namespace: rpc.namespace, ownerId, requestId, expectedRevision },
					m,
					o,
					cb,
				),
			options,
		);
	return workloadAssignmentReceipt(receipt);
}
