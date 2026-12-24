//! Successful deployment calls with History serving the system workflow payloads.
use super::*;
use temporal_proto::temporal::{
    api::{enums::v1::UpdateWorkflowExecutionLifecycleStage as Stage, update::v1 as update},
    server::api::deployment::v1 as deployment,
};
use temporal_workflow::value;

fn answer_query(history: &History, message: &impl prost::Name) {
    history.answers.push(
        "query_workflow",
        Ok(history::QueryWorkflowResponse {
            response: Some(QueryWorkflowResponse {
                query_result: Some(value::single(value::message(message))),
                ..Default::default()
            }),
        }),
    );
}

#[tokio::test]
async fn duplicate_create_reads_the_latest_token_without_writing_history() {
    let (service, history) = handler(&[]);
    answer_query(
        &history,
        &deployment::CreateRequestIdQueryResponse {
            request_id: "original".into(),
            conflict_token: vec![1].into(),
        },
    );
    answer_query(
        &history,
        &deployment::QueryDescribeWorkerDeploymentResponse {
            state: Some(deployment::WorkerDeploymentLocalState {
                conflict_token: vec![2].into(),
                ..Default::default()
            }),
        },
    );
    let request = CreateWorkerDeploymentRequest {
        namespace: NAMESPACE.into(),
        deployment_name: "blue".into(),
        request_id: "original".into(),
        ..Default::default()
    };
    let response = service
        .create_worker_deployment(Request::new(request))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(&response.conflict_token[..], &[2]);
    let sent = lock(&history.requests);
    assert!(sent.update.is_empty());
    assert!(sent.multi_operation.is_empty());
    assert_eq!(sent.query.len(), 2);
    let first = sent.query[0].request.as_ref().unwrap();
    assert_eq!(
        first.query.as_ref().unwrap().query_type,
        "create-request-id"
    );
    assert_eq!(
        first.execution.as_ref().unwrap().workflow_id,
        "temporal-sys-worker-deployment:blue"
    );
}

#[tokio::test]
async fn version_creation_reuses_the_update_id_until_completion() {
    let (service, history) = handler(&[]);
    for stage in [Stage::Accepted, Stage::Completed] {
        let outcome = (stage == Stage::Completed).then(|| update::Outcome {
            value: Some(update::outcome::Value::Success(Payloads::default())),
        });
        history.answers.push(
            "update_workflow_execution",
            Ok(history::UpdateWorkflowExecutionResponse {
                response: Some(UpdateWorkflowExecutionResponse {
                    stage: stage.into(),
                    outcome,
                    ..Default::default()
                }),
            }),
        );
    }
    let request = CreateWorkerDeploymentVersionRequest {
        namespace: NAMESPACE.into(),
        deployment_version: Some(
            temporal_proto::temporal::api::deployment::v1::WorkerDeploymentVersion {
                deployment_name: "blue".into(),
                build_id: "one".into(),
            },
        ),
        identity: "operator".into(),
        request_id: "original".into(),
        ..Default::default()
    };
    service
        .create_worker_deployment_version(Request::new(request))
        .await
        .unwrap();
    let sent = lock(&history.requests);
    assert_eq!(sent.update.len(), 2);
    assert_eq!(sent.update[0], sent.update[1]);
    let request = sent.update[0].request.as_ref().unwrap();
    let update = request.request.as_ref().unwrap();
    assert_eq!(
        update.meta.as_ref().unwrap().update_id,
        "_create_version_original"
    );
    let input = update.input.as_ref().unwrap();
    assert_eq!(input.name, "create-deployment-version");
    let args: deployment::CreateWorkerDeploymentVersionArgs =
        value::to_message(value::first(input.args.as_ref())).unwrap();
    assert_eq!(args.version, "blue.one");
    assert_eq!(args.identity, "operator");
}
