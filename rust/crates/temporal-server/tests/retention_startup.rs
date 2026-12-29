#![cfg(feature = "worker-batch")]

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::{env, path::PathBuf, time::Duration};

use temporal_config::{Source, load};
use temporal_membership::ServiceName;
use temporal_proto::temporal::{
    api::common::v1::WorkflowExecution,
    server::api::adminservice::v1::{
        DeleteWorkflowExecutionRequest, DeleteWorkflowExecutionResponse,
        admin_service_client::AdminServiceClient, admin_service_server::AdminService,
    },
};
use temporal_rpc::client::{Connection, Options, Target};
use temporal_server::{
    services::worker,
    startup::{self, Service, Services, Shared},
};
use tonic::{Request, Response, Status};

struct Seed {
    allowed: DeleteWorkflowExecutionRequest,
    calls: AtomicUsize,
    completed: AtomicUsize,
}

#[tonic::async_trait]
impl AdminService for Seed {
    async fn delete_workflow_execution(
        &self,
        request: Request<DeleteWorkflowExecutionRequest>,
    ) -> Result<Response<DeleteWorkflowExecutionResponse>, Status> {
        if self.calls.fetch_add(1, Ordering::SeqCst) != 0 || request.get_ref() != &self.allowed {
            return Err(Status::permission_denied("unexpected retention target"));
        }
        let target = Target::Host("127.0.0.1:7233".into());
        let conn = Connection::new(target, Options::default()).unwrap();
        let response = AdminServiceClient::new(conn)
            .delete_workflow_execution(request)
            .await?;
        if response.get_ref().warnings.is_empty() {
            self.completed.fetch_add(1, Ordering::SeqCst);
        }
        Ok(response)
    }
}

struct Injected(Arc<Seed>);

#[async_trait::async_trait]
impl Services for Injected {
    async fn build(&self, shared: &Shared) -> Result<Box<dyn Service>, String> {
        assert_eq!(shared.name, ServiceName::Worker);
        let name = self.0.allowed.namespace.clone();
        worker::build_with_retention(shared, name, self.0.clone()).await
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "disposable Actions PostgreSQL only"]
async fn live_retention() {
    let var = |key| env::var(key).unwrap();
    assert_eq!(var("GITHUB_ACTIONS"), "true");
    assert_eq!(var("DBNAME"), "temporal_scanner_eval");
    assert_eq!(var("VISIBILITY_DBNAME"), "temporal_scanner_eval_visibility");
    assert_eq!(var("POSTGRES_SEEDS"), "127.0.0.1");
    assert_eq!(var("DB_PORT"), "5432");
    let namespace = var("FIXTURE_NAMESPACE");
    let workflow_id = var("TARGET_WORKFLOW");
    let run_id = var("TARGET_RUN");
    uuid::Uuid::parse_str(namespace.strip_prefix("evals-").unwrap()).unwrap();
    uuid::Uuid::parse_str(workflow_id.strip_prefix("retention-").unwrap()).unwrap();
    uuid::Uuid::parse_str(&run_id).unwrap();
    let seed = Arc::new(Seed {
        allowed: DeleteWorkflowExecutionRequest {
            namespace,
            execution: Some(WorkflowExecution {
                workflow_id,
                run_id,
            }),
            archetype: "workflow.workflow".into(),
            ..Default::default()
        },
        calls: AtomicUsize::new(0),
        completed: AtomicUsize::new(0),
    });
    let mut config = load(&Source::Embedded).unwrap();
    config.validate().unwrap();
    let done = PathBuf::from(var("SEEDS")).join("done-3");
    let stop = async {
        while !done.exists() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let services = Injected(seed.clone());
    startup::run_until(config, &[ServiceName::Worker], true, &services, stop)
        .await
        .unwrap();
    assert!(done.exists());
    assert_eq!(seed.calls.load(Ordering::SeqCst), 1);
    assert_eq!(seed.completed.load(Ordering::SeqCst), 1);
    println!("verified injected Worker shutdown and one exact Admin deletion");
}
