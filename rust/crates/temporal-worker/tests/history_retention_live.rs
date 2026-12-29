use std::{env, fs, path::PathBuf, sync::Mutex};

use chrono::TimeDelta;
use prost::Message;
use temporal_common::timestamp::from_proto_timestamp;
use temporal_proto::temporal::{
    api::common::v1::WorkflowExecution,
    server::api::{
        adminservice::v1::{
            DeleteWorkflowExecutionRequest, DeleteWorkflowExecutionResponse,
            admin_service_client::AdminServiceClient, admin_service_server::AdminService,
        },
        historyservice::v1::DescribeMutableStateResponse,
    },
};
use temporal_rpc::client::{Connection, Options, Target};
use temporal_worker::scanner::history::apply_retention;
use tonic::{Request, Response, Status};

#[path = "history_retention_live/poller.rs"]
mod poller;

struct SeedOnly {
    expected: DeleteWorkflowExecutionRequest,
    response: Mutex<Option<DeleteWorkflowExecutionResponse>>,
}

#[tonic::async_trait]
impl AdminService for SeedOnly {
    async fn delete_workflow_execution(
        &self,
        request: Request<DeleteWorkflowExecutionRequest>,
    ) -> Result<Response<DeleteWorkflowExecutionResponse>, Status> {
        assert_eq!(request.get_ref(), &self.expected);
        assert!(self.response.lock().unwrap().is_none());
        let target = Target::Host("127.0.0.1:7233".to_owned());
        let conn = Connection::new(target, Options::default()).unwrap();
        let result = AdminServiceClient::new(conn)
            .delete_workflow_execution(request)
            .await?;
        *self.response.lock().unwrap() = Some(result.get_ref().clone());
        Ok(result)
    }
}

#[tokio::test]
#[ignore = "only the disposable scanner workflow supplies the seeded run"]
async fn live_retention() {
    let var = |key| env::var(key).unwrap();
    assert_eq!(var("GITHUB_ACTIONS"), "true");
    assert_eq!(var("DBNAME"), "temporal_scanner_eval");
    assert_eq!(var("VISIBILITY_DBNAME"), "temporal_scanner_eval_visibility");
    assert_eq!(var("SQL_HOST"), "127.0.0.1");
    assert_eq!(var("SQL_PORT"), "5432");
    let namespace = var("FIXTURE_NAMESPACE");
    let workflow_id = var("TARGET_WORKFLOW");
    let run_id = var("TARGET_RUN");
    uuid::Uuid::parse_str(namespace.strip_prefix("evals-").unwrap()).unwrap();
    uuid::Uuid::parse_str(workflow_id.strip_prefix("retention-").unwrap()).unwrap();
    uuid::Uuid::parse_str(&run_id).unwrap();
    let admin = SeedOnly {
        expected: DeleteWorkflowExecutionRequest {
            namespace: namespace.clone(),
            execution: Some(WorkflowExecution {
                workflow_id: workflow_id.clone(),
                run_id: run_id.clone(),
            }),
            archetype: "workflow.workflow".to_owned(),
            ..Default::default()
        },
        response: Mutex::new(None),
    };
    let load = |name: &str| {
        let bytes = fs::read(PathBuf::from(var("SEEDS")).join(name)).unwrap();
        DescribeMutableStateResponse::decode(bytes.as_slice()).unwrap()
    };
    if env::var("RETENTION_POLLER").as_deref() == Ok("1") {
        poller::run(admin, namespace, run_id).await;
        return;
    }
    let target = load("target");
    let updated = target
        .database_mutable_state
        .as_ref()
        .unwrap()
        .execution_info
        .as_ref()
        .unwrap()
        .last_update_time
        .as_ref()
        .unwrap();
    let boundary = from_proto_timestamp(Some(updated)) + TimeDelta::hours(26);
    let now = boundary + TimeDelta::nanoseconds(1);
    let lookup = |id: &str| {
        assert_eq!(id, var("FIXTURE_ID"));
        Ok((namespace.clone(), TimeDelta::hours(24)))
    };
    let buffer = TimeDelta::hours(2);
    for (state, at) in [
        (&load("running"), now),
        (&load("recent"), now),
        (&target, boundary),
    ] {
        apply_retention(&admin, state, at, buffer, lookup)
            .await
            .unwrap();
        assert!(admin.response.lock().unwrap().is_none());
    }
    apply_retention(&admin, &target, now, buffer, lookup)
        .await
        .unwrap();
    let result = admin.response.into_inner().unwrap().unwrap();
    match var("PASS").as_str() {
        "1" => assert!(result.warnings.is_empty()),
        "2" => assert_eq!(
            result.warnings,
            [format!(
                "Unable to load mutable state. Skipping workflow history deletion.. Error: workflow execution not found for workflow ID {workflow_id:?} and run ID {run_id:?}"
            )]
        ),
        _ => panic!("unexpected pass"),
    }
    println!("verified Admin response {result:?}");
}
