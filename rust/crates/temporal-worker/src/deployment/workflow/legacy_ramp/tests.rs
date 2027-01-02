use super::*;
use async_trait::async_trait;
use prost::Message;
use std::{path::PathBuf, sync::Mutex};
use temporal_proto::temporal::{
    api::deployment::v1::WorkerDeploymentVersionInfo,
    server::api::{
        deployment::v1::SyncDeploymentVersionUserDataResponse,
        matchingservice::v1::{SyncDeploymentUserDataRequest, SyncDeploymentUserDataResponse},
    },
};
use temporal_workflow::{ActivityContext, ActivityInfo};
use tonic::{Request, Response, Status};

#[derive(Default)]
struct Fixture {
    info: WorkerDeploymentVersionInfo,
    case: &'static str,
    calls: Mutex<Vec<SyncDeploymentUserDataRequest>>,
}

#[async_trait]
impl VersionReader for Fixture {
    async fn describe_version(
        &self,
        _: ActivityContext,
        version: String,
        stats: bool,
    ) -> Result<WorkerDeploymentVersionInfo, Error> {
        assert_eq!(version, "demo.build");
        assert!(!stats);
        if self.case == "read-error" {
            return Err(Error::application("read failed", "Internal", false));
        }
        Ok(self.info.clone())
    }

    async fn is_version_missing_task_queues(
        &self,
        _: ActivityContext,
        _: String,
        _: String,
    ) -> Result<bool, Error> {
        unreachable!()
    }
}

#[async_trait]
impl MatchingService for Fixture {
    async fn sync_deployment_user_data(
        &self,
        request: Request<SyncDeploymentUserDataRequest>,
    ) -> Result<Response<SyncDeploymentUserDataResponse>, Status> {
        let request = request.into_inner();
        let version = i64::from(request.task_queue_types[0]) * 10;
        let fail = self.case == "write-error" && request.task_queue == "beta";
        self.calls.lock().unwrap().push(request);
        if fail {
            return Err(Status::unavailable("write failed"));
        }
        Ok(Response::new(SyncDeploymentUserDataResponse {
            version,
            ..Default::default()
        }))
    }
}

fn context() -> ActivityContext {
    let now = chrono::Utc::now();
    ActivityContext {
        info: ActivityInfo {
            activity_type: NAME.into(),
            activity_id: "activity".into(),
            attempt: 1,
            namespace: NAMESPACE.into(),
            task_queue: QUEUE.into(),
            workflow_type: WORKFLOW_TYPE.into(),
            workflow_execution: Default::default(),
            scheduled_time: now,
            started_time: now,
            deadline: now + chrono::TimeDelta::seconds(10),
            heartbeat_timeout: temporal_workflow::Duration::ZERO,
            is_local: false,
            heartbeat_details: None,
        },
        cancel: tokio_util::sync::CancellationToken::new(),
        heartbeat: None,
    }
}

#[tokio::test]
async fn scope_and_cancellation_precede_lookup() {
    let fixture = Arc::new(Fixture::default());
    let registry = registry(fixture.clone(), fixture.clone());
    assert_eq!(registry.activity_names().collect::<Vec<_>>(), [NAME]);
    assert_eq!(registry.workflow_names().count(), 0);
    let mut wrong_namespace = context();
    wrong_namespace.info.namespace = "temporal-system".into();
    let mut wrong_queue = context();
    wrong_queue.info.task_queue = "temporal-sys-per-ns-tq".into();
    let mut wrong_type = context();
    wrong_type.info.workflow_type = "other".into();
    for ctx in [wrong_namespace, wrong_queue, wrong_type] {
        assert_eq!(
            registry.dispatch_for_test(ctx, None).await.unwrap(),
            Err(invalid("unexpected legacy ramp scope"))
        );
    }
    let ctx = context();
    let input = Some(encode(&SyncUnversionedRampActivityArgs {
        update_args: Some(Default::default()),
        ..Default::default()
    }));
    ctx.cancel.cancel();
    assert_eq!(
        registry.dispatch_for_test(ctx, input).await.unwrap(),
        Err(Error::canceled(None))
    );
    assert!(fixture.calls.lock().unwrap().is_empty());
}

fn vector<T: Message + Default>(case: &str, key: &str) -> T {
    let root = PathBuf::from(std::env::var_os("RAMP_VECTORS").unwrap());
    let data = std::fs::read(root.join(format!("{case}-{key}"))).unwrap();
    T::decode(data.as_slice()).unwrap()
}

#[tokio::test]
#[ignore = "requires pinned Go SDK activity vectors"]
async fn compare_go_ramp() {
    for case in ["set", "clear", "empty", "read-error", "write-error"] {
        let fixture = Arc::new(Fixture {
            info: vector(case, "info"),
            case,
            ..Default::default()
        });
        let registry = registry(fixture.clone(), fixture.clone());
        let input: SyncUnversionedRampActivityArgs = vector(case, "input");
        let result = registry
            .dispatch_for_test(context(), Some(encode(&input)))
            .await
            .unwrap();
        if let Some(kind) = case.strip_suffix("-error") {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains(&format!("{kind} failed"))
            );
        } else {
            let actual: SyncDeploymentVersionUserDataResponse =
                decode(result.unwrap().as_ref()).unwrap();
            assert_eq!(actual, vector(case, "output"));
        }
        let mut calls = fixture.calls.lock().unwrap().clone();
        calls.sort_by_key(|r| (r.task_queue.clone(), r.task_queue_types.clone()));
        let expected: Vec<SyncDeploymentUserDataRequest> = if matches!(case, "read-error" | "empty")
        {
            vec![]
        } else {
            ["alpha-1", "alpha-2", "beta-1"]
                .map(|key| vector(case, key))
                .into()
        };
        assert_eq!(calls, expected);
        println!("{case}: {} matching writes", calls.len());
    }
}
