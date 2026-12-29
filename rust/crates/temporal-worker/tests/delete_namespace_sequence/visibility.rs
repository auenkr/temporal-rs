use super::{Command, Completion, Offline, Registry, Run, first_task, value};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use temporal_common::error::ServiceError;
use temporal_proto::temporal::api::{common::v1::RetryPolicy, failure::v1::failure::FailureInfo};
use temporal_worker::global::ReclaimVisibility;
use temporal_worker_versioning::search_attributes::WorkflowCounter;
use temporal_workflow::{Duration, LocalActivityOptions};

#[path = "visibility_pages.rs"]
mod pages;
#[path = "visibility_sql.rs"]
mod sql;

const NS: &str = "evals-reclaim-test";
const ID: &str = "fixture-id";
const ADV: &str = "IsAdvancedVisibilityActivity";
const COUNT: &str = "CountExecutionsAdvVisibilityActivity";

#[derive(Default)]
struct Reader(Mutex<Vec<Value>>, usize);
#[async_trait]
impl WorkflowCounter for Reader {
    async fn count_workflows(
        &self,
        id: &str,
        name: &str,
        query: &str,
    ) -> Result<i64, ServiceError> {
        self.0.lock().unwrap().push(json!([id, name, query]));
        match self.1 {
            1 => Ok(0),
            2 => Ok(17),
            3 => Ok(i64::MAX),
            4 => Err(ServiceError::unavailable("offline")),
            5 => Err(ServiceError::not_found("missing")),
            _ => panic!("unexpected visibility call"),
        }
    }
}

#[tokio::test]
async fn registered_visibility() {
    let mut rows = Vec::new();
    for (i, (name, args)) in [
        (ADV, vec![NS]),
        (COUNT, vec![ID, NS]),
        (COUNT, vec![ID, NS]),
        (COUNT, vec![ID, NS]),
        (COUNT, vec![ID, NS]),
        (COUNT, vec![ID, NS]),
        (COUNT, vec!["wrong", NS]),
        (COUNT, vec![ID, "temporal-system"]),
        (ADV, vec!["other"]),
        (COUNT, vec![ID]),
    ]
    .into_iter()
    .enumerate()
    {
        let reader = Arc::new(Reader(Mutex::default(), i));
        let mut registry = Registry::new();
        ReclaimVisibility::new(NS, ID, reader.clone())
            .unwrap()
            .register(&mut registry);
        registry.workflow("ValidatedSequence", move |ctx, _| {
            let args = args.iter().map(|s| value::json(s)).collect::<Vec<_>>();
            async move {
                let options = LocalActivityOptions {
                    start_to_close: Duration::from_secs(30),
                    retry_policy: Some(RetryPolicy {
                        maximum_attempts: 1,
                        ..Default::default()
                    }),
                    ..Default::default()
                };
                Ok(ctx
                    .execute_local_activity(options, name, args)
                    .get()
                    .await?)
            }
        });
        let (mut task, _, _) = first_task();
        let mut run = Run::new(Arc::new(registry), Default::default());
        let Some(Completion::Task(request)) = run.process(&mut task, &Offline).await.unwrap()
        else {
            panic!("no completion")
        };
        assert_eq!(request.commands.len(), 2);
        let Some(Command::RecordMarkerCommandAttributes(marker)) = &request.commands[0].attributes
        else {
            panic!("missing marker")
        };
        assert_eq!(marker.marker_name, "LocalActivity");
        let data: Value = value::from_json(value::first(marker.details.get("data"))).unwrap();
        assert_eq!(data["ActivityType"], name);
        let calls = std::mem::take(&mut *reader.0.lock().unwrap());
        assert_eq!(calls.len(), usize::from((1..=5).contains(&i)));
        if i < 4 {
            assert!(marker.failure.is_none());
            let Some(Command::CompleteWorkflowExecutionCommandAttributes(end)) =
                &request.commands[1].attributes
            else {
                panic!("no success")
            };
            let result = &marker.details["result"];
            assert_eq!(end.result.as_ref(), Some(result));
            assert_eq!(result.payloads.len(), 1);
            let raw = std::str::from_utf8(&result.payloads[0].data).unwrap();
            rows.push(json!([name, calls, raw, "", false, ""]));
        } else {
            assert!(matches!(
                &request.commands[1].attributes,
                Some(Command::FailWorkflowExecutionCommandAttributes(_))
            ));
            let f = marker.failure.as_ref().unwrap();
            let Some(FailureInfo::ApplicationFailureInfo(app)) = &f.failure_info else {
                panic!("expected application error")
            };
            assert_eq!(app.non_retryable, i >= 6);
            if i < 6 {
                rows.push(json!([
                    name,
                    calls,
                    "",
                    app.r#type,
                    app.non_retryable,
                    f.message
                ]));
            }
        }
    }
    assert_eq!(rows.len(), 6);
    if let Some(dir) = std::env::var_os("VIS_RESULTS") {
        std::fs::write(
            std::path::PathBuf::from(dir).join("rust.json"),
            serde_json::to_vec(&rows).unwrap(),
        )
        .unwrap();
    }
}
