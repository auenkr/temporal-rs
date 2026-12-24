use prost::Message;
use temporal_proto::temporal::{
    api::enums::v1::TaskQueueType,
    server::api::historyservice::v1::{DescribeWorkflowExecutionRequest, ExecuteMultiOperationRequest},
};
use temporal_worker::deployment::Registration;

#[test]
#[ignore = "worker-compat.yml captures the pinned Go client's outbound history requests"]
fn compare_go_registration() {
    let data = std::fs::read(std::env::var("WORKER_REGISTRATION").unwrap()).unwrap();
    let mut remaining = data.as_slice();
    for i in 0..256 {
        let build = format!("build:{i}.{}", "z".repeat(i));
        let queue = format!("队列/{i}");
        for task_type in [TaskQueueType::Workflow, TaskQueueType::Activity, TaskQueueType::Nexus] {
            let registration = Registration {
                namespace: "customer",
                namespace_id: "namespace-id",
                deployment: "deployment",
                build_id: &build,
                task_queue: &queue,
                task_type,
                max_task_queues: 123,
            };
            let describe = DescribeWorkflowExecutionRequest::decode_length_delimited(&mut remaining).unwrap();
            assert_eq!(registration.describe(), describe);
            let request = ExecuteMultiOperationRequest::decode_length_delimited(&mut remaining).unwrap();
            // Payload.data inside the envelope stays serialized, including both SDK inputs.
            assert_eq!(registration.update_with_start(1000).unwrap(), request, "case {i} {task_type:?}");
        }
    }
    assert!(remaining.is_empty());
}
