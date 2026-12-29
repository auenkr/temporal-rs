use std::{fs, path::PathBuf, sync::Mutex};

use chrono::TimeDelta;
use prost::Message;
use temporal_common::{error::ServiceError, timestamp::from_proto_timestamp};
use temporal_proto::temporal::server::api::{
    adminservice::v1::{
        DeleteWorkflowExecutionRequest, DeleteWorkflowExecutionResponse,
        admin_service_server::AdminService,
    },
    historyservice::v1::DescribeMutableStateResponse,
};
use temporal_worker::scanner::history::{apply_retention, retention_proposal};
use tonic::{Request, Response, Status};

#[path = "history_retention/composition.rs"]
mod composition;

#[derive(Default)]
struct Recorder(Mutex<Vec<DeleteWorkflowExecutionRequest>>);

#[tonic::async_trait]
impl AdminService for Recorder {
    async fn delete_workflow_execution(
        &self,
        request: Request<DeleteWorkflowExecutionRequest>,
    ) -> Result<Response<DeleteWorkflowExecutionResponse>, Status> {
        let target = request.into_inner();
        let mut calls = self.0.lock().unwrap();
        let duplicate = calls.contains(&target);
        let fail = target.execution.as_ref().unwrap().workflow_id == "admin-error";
        calls.push(target);
        if duplicate {
            Err(Status::not_found("already deleted"))
        } else if fail {
            Err(Status::unavailable("fixture error"))
        } else {
            Ok(Response::new(DeleteWorkflowExecutionResponse::default()))
        }
    }
}

#[tokio::test]
#[ignore = "requires the pinned Go history scavenger fixtures"]
async fn history_retention_matches_go() {
    let dir = PathBuf::from(std::env::var_os("RETENTION_DIR").unwrap());
    let read = |name: &str| fs::read(dir.join(name)).unwrap();
    let stamp = prost_types::Timestamp::decode(read("now").as_slice()).unwrap();
    let now = from_proto_timestamp(Some(&stamp));
    let buffer = TimeDelta::hours(2);
    let namespace = || ("fixture".to_owned(), TimeDelta::hours(24));
    let mut proposals = 0;
    for name in [
        "running",
        "cache-only",
        "buffer",
        "expired",
        "missing-time",
        "missing-ns",
        "lookup-error",
        "admin-error",
    ] {
        let bytes = read(&format!("{name}.state"));
        let response = DescribeMutableStateResponse::decode(bytes.as_slice()).unwrap();
        composition::compare(name, &response, &dir).await;
        let admin = Recorder::default();
        let mut called = 0;
        let mut lookup = |id: &str| {
            called += 1;
            assert_eq!(id, "ns-id");
            match name {
                "missing-ns" => Err(ServiceError::namespace_not_found("fixture")),
                "lookup-error" => Err(ServiceError::unavailable("fixture error")),
                _ => Ok(namespace()),
            }
        };
        let result = retention_proposal(&response, now, buffer, &mut lookup);
        let applied = apply_retention(&admin, &response, now, buffer, &mut lookup).await;
        let skipped = matches!(name, "running" | "cache-only");
        assert_eq!(called, if skipped { 0 } else { 2 });
        if name == "lookup-error" {
            assert_eq!(result.unwrap_err().message(), "fixture error");
            assert_eq!(applied.unwrap_err().message(), "fixture error");
            assert!(admin.0.lock().unwrap().is_empty());
            continue;
        }
        applied.unwrap();
        let expected = dir.join(format!("{name}.request"));
        let want = expected.exists().then(|| {
            DeleteWorkflowExecutionRequest::decode(fs::read(expected).unwrap().as_slice()).unwrap()
        });
        assert_eq!(result.unwrap(), want, "{name}");
        assert_eq!(
            admin.0.lock().unwrap().as_slice(),
            want.as_slice(),
            "{name}"
        );
        proposals += usize::from(want.is_some());
        if name == "expired" {
            let boundary = now - TimeDelta::hours(1);
            let replay = Recorder::default();
            for (offset, count) in [(-1, 0), (0, 0), (1, 1), (1, 2)] {
                let at = boundary + TimeDelta::nanoseconds(offset);
                apply_retention(&replay, &response, at, buffer, |_| Ok(namespace()))
                    .await
                    .unwrap();
                let expected = vec![want.clone().unwrap(); count];
                assert_eq!(*replay.0.lock().unwrap(), expected);
            }
            let mut incomplete = response.clone();
            incomplete
                .database_mutable_state
                .as_mut()
                .unwrap()
                .execution_state
                .as_mut()
                .unwrap()
                .run_id
                .clear();
            let result =
                apply_retention(&replay, &incomplete, now, buffer, |_| Ok(namespace())).await;
            assert!(result.is_err());
            assert_eq!(replay.0.lock().unwrap().len(), 2);
        }
    }
    assert_eq!(proposals, 3);
}
