//! Request shared by the isolated dispatcher and the opt-in History poller.
use super::*;
#[cfg(feature = "eval-scheduler-dispatch")]
use prost::Message;
use temporal_proto::temporal::{
    api::{
        enums::v1::{IndexedValueType, WorkflowIdReusePolicy},
        schedule::v1::schedule_action::Action,
        workflowservice::v1::StartWorkflowExecutionRequest,
    },
    server::api::schedule::v1::BufferedStart,
};
use temporal_searchattribute::{Value, encode_keyword, encode_value};

pub fn start_request(
    s: &SchedulerState,
    b: &BufferedStart,
    reference: Vec<u8>,
) -> Result<StartWorkflowExecutionRequest, Box<dyn std::error::Error + Send + Sync>> {
    let Some(Action::StartWorkflow(target)) = s
        .schedule
        .as_ref()
        .and_then(|s| s.action.as_ref())
        .and_then(|a| a.action.as_ref())
    else {
        return Err("missing target".into());
    };
    let mut attrs = target.search_attributes.clone().unwrap_or_default();
    attrs.indexed_fields.insert(
        "TemporalScheduledById".into(),
        encode_keyword(&s.schedule_id),
    );
    attrs.indexed_fields.insert(
        "TemporalScheduledStartTime".into(),
        encode_value(
            Some(&Value::from(from_proto_timestamp(b.nominal_time.as_ref()))),
            IndexedValueType::Datetime,
        )?,
    );
    let request = StartWorkflowExecutionRequest {
        namespace: s.namespace.clone(),
        workflow_id: b.workflow_id.clone(),
        request_id: b.request_id.clone(),
        identity: format!("temporal-scheduler-{}-{}", s.namespace, s.schedule_id),
        workflow_id_reuse_policy: WorkflowIdReusePolicy::RejectDuplicate as i32,
        completion_callbacks: vec![crate::nexus::generate_callback(
            reference,
            &b.request_id,
            true,
        )],
        search_attributes: Some(attrs),
        workflow_type: target.workflow_type.clone(),
        task_queue: target.task_queue.clone(),
        input: target.input.clone(),
        header: target.header.clone(),
        memo: target.memo.clone(),
        retry_policy: target.retry_policy.clone(),
        workflow_execution_timeout: target.workflow_execution_timeout,
        workflow_run_timeout: target.workflow_run_timeout,
        workflow_task_timeout: target.workflow_task_timeout,
        user_metadata: target.user_metadata.clone(),
        priority: target.priority.clone(),
        ..Default::default()
    };
    Ok(request)
}

#[cfg(feature = "eval-scheduler-dispatch")]
pub async fn dispatch(
    address: &str,
    request: &StartWorkflowExecutionRequest,
) -> Result<BufferedStart, Box<dyn std::error::Error + Send + Sync>> {
    use temporalio_client::{Connection, ConnectionOptions, Url};
    if address != "http://127.0.0.1:7233"
        || !request.namespace.starts_with("evals-")
        || request
            .task_queue
            .as_ref()
            .is_none_or(|q| q.name != "sentinel-test")
    {
        return Err("requires isolated scheduler fixture".into());
    }
    let options = ConnectionOptions::new(Url::parse(address)?)
        .identity(request.identity.clone())
        .build();
    let connection = Connection::connect(options).await?;
    let mut client = connection.workflow_service();
    let response = client
        .start_workflow_execution(tonic::Request::new(Message::decode(
            request.encode_to_vec().as_slice(),
        )?))
        .await
        .inspect_err(|err| {
            eprintln!(
                "scheduler rpc {} status={:?} err={}",
                request.request_id,
                err.code(),
                err.message()
            )
        })?
        .into_inner();
    eprintln!(
        "scheduler rpc {} status=OK run={}",
        request.request_id, response.run_id
    );
    if response.run_id.is_empty() {
        return Err("empty start run".into());
    }
    Ok(BufferedStart {
        request_id: request.request_id.clone(),
        workflow_id: request.workflow_id.clone(),
        run_id: response.run_id,
        start_time: Some(std::time::SystemTime::now().into()),
        ..Default::default()
    })
}
