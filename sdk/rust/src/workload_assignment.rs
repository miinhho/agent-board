use crate::{
    Execution, Result, WorkloadAssignment, WorkloadAssignmentReceipt,
    error::required,
    execution::v1::{
        ClearWorkloadAssignmentRequest, GetWorkloadAssignmentRequest, SetWorkloadAssignmentRequest,
        execution_workload_assignment_service_client::ExecutionWorkloadAssignmentServiceClient,
    },
};

impl Execution {
    pub async fn get_workload_assignment(&self, owner_id: &str) -> Result<WorkloadAssignment> {
        let reply = self
            .0
            .call(
                None,
                GetWorkloadAssignmentRequest {
                    namespace: self.0.namespace().into(),
                    owner_id: owner_id.into(),
                },
                |channel, request| async move {
                    ExecutionWorkloadAssignmentServiceClient::new(channel)
                        .get_workload_assignment(request)
                        .await
                },
            )
            .await?;
        required(reply.assignment, "missing workload assignment")
    }

    /// Retry an interrupted reply with the same request ID and expected revision.
    pub async fn set_workload_assignment(
        &self,
        owner_id: &str,
        workload_id: &str,
        request_id: &str,
        expected_revision: i64,
    ) -> Result<WorkloadAssignmentReceipt> {
        let reply = self
            .0
            .call(
                None,
                SetWorkloadAssignmentRequest {
                    namespace: self.0.namespace().into(),
                    owner_id: owner_id.into(),
                    workload_id: workload_id.into(),
                    request_id: request_id.into(),
                    expected_revision: Some(expected_revision),
                },
                |channel, request| async move {
                    ExecutionWorkloadAssignmentServiceClient::new(channel)
                        .set_workload_assignment(request)
                        .await
                },
            )
            .await?;
        assignment_receipt(reply.receipt)
    }

    pub async fn clear_workload_assignment(
        &self,
        owner_id: &str,
        request_id: &str,
        expected_revision: i64,
    ) -> Result<WorkloadAssignmentReceipt> {
        let reply = self
            .0
            .call(
                None,
                ClearWorkloadAssignmentRequest {
                    namespace: self.0.namespace().into(),
                    owner_id: owner_id.into(),
                    request_id: request_id.into(),
                    expected_revision: Some(expected_revision),
                },
                |channel, request| async move {
                    ExecutionWorkloadAssignmentServiceClient::new(channel)
                        .clear_workload_assignment(request)
                        .await
                },
            )
            .await?;
        assignment_receipt(reply.receipt)
    }
}

fn assignment_receipt(
    receipt: Option<WorkloadAssignmentReceipt>,
) -> Result<WorkloadAssignmentReceipt> {
    let receipt = required(receipt, "missing workload assignment receipt")?;
    required(receipt.assignment.as_ref(), "missing workload assignment")?;
    Ok(receipt)
}
