use super::*;
use async_trait::async_trait;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use temporal_common::error::ServiceError;
use temporal_worker_versioning::search_attributes::WorkflowCounter;
use temporal_workflow::{ActivityInfo, Duration};

const NS: &str = "evals-reclaim-test";
const ID: &str = "fixture-id";
struct Counter(i64, bool, Mutex<Vec<Value>>);
#[async_trait]
impl WorkflowCounter for Counter {
    async fn count_workflows(
        &self,
        id: &str,
        name: &str,
        query: &str,
    ) -> Result<i64, ServiceError> {
        let caller = scope::current_caller();
        self.2
            .lock()
            .unwrap()
            .push(json!([id, name, query, caller.name, caller.kind]));
        if self.1 {
            Err(ServiceError::unavailable("offline"))
        } else {
            Ok(self.0)
        }
    }
}

fn context(attempt: i32, previous: Option<i64>) -> ActivityContext {
    ActivityContext {
        cancel: Default::default(),
        heartbeat: None,
        info: ActivityInfo {
            activity_id: "1".into(),
            activity_type: ENSURE.into(),
            namespace: NS.into(),
            task_queue: QUEUE.into(),
            attempt,
            workflow_type: "fixture".into(),
            workflow_execution: Default::default(),
            scheduled_time: Default::default(),
            started_time: Default::default(),
            deadline: Default::default(),
            heartbeat_timeout: Duration::from_secs(10),
            is_local: false,
            heartbeat_details: previous.map(|n| value::single(value::json(&n))),
        },
    }
}

fn args(id: &str, name: &str, n: i64) -> Option<Payloads> {
    Some(Payloads {
        payloads: vec![value::json(id), value::json(name), value::json(&n)],
    })
}

#[tokio::test]
async fn compare_ensure() {
    let cases: Vec<(i64, i64, i32, Option<i64>, bool)> =
        serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../evals/scripts/worker-reclaim-ensure.json"
        )))
        .unwrap();
    assert_eq!(cases.len(), 10);
    let mut rows = Vec::new();
    for (count, remaining, attempt, previous, offline) in cases {
        let counter = Arc::new(Counter(count, offline, Mutex::default()));
        let reader = ReclaimVisibility::new(NS, ID, counter.clone()).unwrap();
        let (queue, _registry) = reader.ensure_registry();
        let mut ctx = context(attempt, previous);
        let (tx, rx) = tokio::sync::watch::channel(None);
        ctx.heartbeat = Some(tx);
        let outcome = match reader.ensure(ctx, args(ID, NS, remaining)).await {
            Ok(None) => Value::Null,
            Ok(Some(_)) => panic!("unexpected result"),
            Err(e) => {
                let app = e.application_info().unwrap();
                let details = app
                    .details
                    .as_ref()
                    .map(|d| value::from_json::<i64>(value::first(Some(d))).unwrap());
                json!([app.r#type, app.non_retryable, e.failure().message, details])
            }
        };
        let beats: Vec<i64> = rx
            .borrow()
            .iter()
            .map(|d| value::from_json(value::first(Some(d))).unwrap())
            .collect();
        let calls = std::mem::take(&mut *counter.2.lock().unwrap());
        assert_eq!(calls.len(), 1);
        rows.push(json!([queue, ENSURE, calls, beats, outcome]));
    }
    if let Some(dir) = std::env::var_os("ENSURE_RESULTS") {
        std::fs::write(
            std::path::PathBuf::from(dir).join("rust.json"),
            serde_json::to_vec(&rows).unwrap(),
        )
        .unwrap();
    }
}

#[tokio::test]
async fn rejects_out_of_scope_before_count() {
    let counter = Arc::new(Counter(1, false, Mutex::default()));
    let reader = ReclaimVisibility::new(NS, ID, counter.clone()).unwrap();
    for i in 0..7 {
        let mut ctx = context(1, None);
        let mut input = args(ID, NS, 0);
        match i {
            0 => ctx.info.is_local = true,
            1 => ctx.info.namespace = "temporal-system".into(),
            2 => ctx.info.task_queue = "default".into(),
            3 => ctx.info.activity_type = "DeleteExecutionsActivity".into(),
            4 => input = args("other", NS, 0),
            5 => input = args(ID, "other", 0),
            _ => input = None,
        }
        let error = reader.ensure(ctx, input).await.unwrap_err();
        assert!(error.application_info().unwrap().non_retryable);
    }
    assert!(counter.2.lock().unwrap().is_empty());
}
