use super::*;
use prost::Message;
use std::sync::Mutex;
use temporal_proto::temporal::{
    api::deployment::v1::{
        WorkerDeploymentVersionInfo, worker_deployment_version_info::VersionTaskQueueInfo,
    },
    server::api::{
        deployment::v1::SyncDeploymentVersionUserDataResponse,
        matchingservice::v1::{SyncDeploymentUserDataRequest, SyncDeploymentUserDataResponse},
    },
};
use temporal_workflow::{ActivityInfo, Duration};
const NS: &str = "evals-deployment-ramp";
fn context(queue: &str, name: &str) -> ActivityContext {
    ActivityContext {
        cancel: Default::default(),
        heartbeat: None,
        info: ActivityInfo {
            activity_id: "1".into(),
            activity_type: name.into(),
            namespace: NS.into(),
            task_queue: queue.into(),
            attempt: 1,
            workflow_type: "probe".into(),
            workflow_execution: Default::default(),
            scheduled_time: Default::default(),
            started_time: Default::default(),
            deadline: Default::default(),
            heartbeat_timeout: Duration::ZERO,
            is_local: false,
            heartbeat_details: None,
        },
    }
}

struct Probe(&'static str, Mutex<Vec<SyncDeploymentUserDataRequest>>);
#[async_trait]
impl reads::VersionReader for Probe {
    async fn describe_version(
        &self,
        _: ActivityContext,
        version: String,
        stats: bool,
    ) -> Result<WorkerDeploymentVersionInfo, Error> {
        assert!(!stats);
        assert_eq!(version, "demo.build");
        if self.0 == "lookup" {
            return Err(Error::application("lookup failed", "Internal", false));
        }
        let mut info = WorkerDeploymentVersionInfo::default();
        if self.0 != "empty" {
            for (name, kind) in [("beta", 2), ("alpha", 2), ("alpha", 1)] {
                info.task_queue_infos.push(VersionTaskQueueInfo {
                    name: name.into(),
                    r#type: kind,
                    ..Default::default()
                });
            }
        }
        Ok(info)
    }
    async fn is_version_missing_task_queues(
        &self,
        _: ActivityContext,
        _: String,
        _: String,
    ) -> Result<bool, Error> {
        panic!("unexpected lookup")
    }
}
#[async_trait]
impl MatchingService for Probe {
    async fn sync_deployment_user_data(
        &self,
        request: tonic::Request<SyncDeploymentUserDataRequest>,
    ) -> Result<tonic::Response<SyncDeploymentUserDataResponse>, tonic::Status> {
        let req = request.into_inner();
        let version = if req.task_queue_types == [1] {
            9007199254740993
        } else {
            3
        };
        let fail = self.0 == "matching" && req.task_queue == "beta";
        self.1.lock().unwrap().push(req);
        if fail {
            return Err(tonic::Status::unavailable("matching failed"));
        }
        Ok(tonic::Response::new(SyncDeploymentUserDataResponse {
            version,
            ..Default::default()
        }))
    }
}

#[tokio::test]
#[ignore = "requires pinned Go activity artifacts"]
async fn pinned_ramp() {
    let root = std::path::PathBuf::from(std::env::var_os("RESULTS").unwrap());
    for mode in ["set", "clear", "empty", "lookup", "matching"] {
        let p = Arc::new(Probe(mode, Mutex::default()));
        let mut registry = Registry::new();
        register(&mut registry, p.clone(), p.clone(), NS, "scope-id");
        let bytes = |file: &str| std::fs::read(root.join(mode).join(format!("{file}.pb"))).unwrap();
        let input = SyncUnversionedRampActivityArgs::decode(bytes("input").as_slice()).unwrap();
        let args = Some(value::single(value::message(&input)));
        let ctx = context(PER_NS_WORKER_TASK_QUEUE, NAME);
        let result = registry.dispatch_for_test(ctx, args).await.unwrap();
        if matches!(mode, "matching" | "lookup") {
            assert!(
                result
                    .unwrap_err()
                    .failure()
                    .message
                    .contains(&format!("{mode} failed"))
            );
        } else {
            let out = result.unwrap().unwrap();
            let actual: SyncDeploymentVersionUserDataResponse =
                value::to_message(value::first(Some(&out))).unwrap();
            assert_eq!(
                actual,
                SyncDeploymentVersionUserDataResponse::decode(bytes("result").as_slice()).unwrap()
            );
        }
        let mut calls = p.1.lock().unwrap();
        assert_eq!(
            calls.len(),
            if matches!(mode, "empty" | "lookup") {
                0
            } else {
                3
            }
        );
        if !calls.is_empty() {
            for file in ["alpha-1", "alpha-2", "beta-2"] {
                let expected =
                    SyncDeploymentUserDataRequest::decode(bytes(file).as_slice()).unwrap();
                let pos = calls.iter().position(|req| req == &expected).unwrap();
                calls.swap_remove(pos);
            }
        }
    }
}

#[tokio::test]
async fn ramp_rejects_out_of_scope_and_cancelled_tasks() {
    let p = Arc::new(Probe("set", Mutex::default()));
    let mut registry = Registry::new();
    register(&mut registry, p.clone(), p.clone(), NS, "scope-id");
    let input = SyncUnversionedRampActivityArgs {
        current_version: "demo.build".into(),
        update_args: Some(Default::default()),
    };
    for mode in ["local", "namespace", "queue", "cancel", "malformed"] {
        let mut ctx = context(PER_NS_WORKER_TASK_QUEUE, NAME);
        match mode {
            "local" => ctx.info.is_local = true,
            "namespace" => ctx.info.namespace = "temporal-system".into(),
            "queue" => ctx.info.task_queue = "another".into(),
            "cancel" => ctx.cancel.cancel(),
            _ => {}
        }
        let args = (mode != "malformed").then(|| value::single(value::message(&input)));
        let err = registry
            .dispatch_for_test(ctx, args)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(err.is_canceled(), mode == "cancel");
    }
    assert!(p.1.lock().unwrap().is_empty());
}
