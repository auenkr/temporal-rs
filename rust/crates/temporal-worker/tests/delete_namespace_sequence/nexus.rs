use super::{Command, Completion, Event, Offline, Registry, Run, first_task, value};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use temporal_common::error::ServiceError;
use temporal_dynamicconfig::{Collection, MemoryClient, client::OverrideGuard, keys};
use temporal_persistence::{
    Stored,
    manager::nexus_endpoint::{ListNexusEndpointsResponse, NexusEndpointEntry},
    types::ListNexusEndpointsRequest,
};
use temporal_proto::temporal::api::{
    common::v1::{Payloads, RetryPolicy},
    failure::v1::failure::FailureInfo,
};
use temporal_proto::temporal::server::api::persistence::v1::{
    NexusEndpoint, NexusEndpointSpec, NexusEndpointTarget,
    nexus_endpoint_target::{Variant, Worker},
};
use temporal_worker::{
    delete_namespace::validation::EndpointPages, global::register_nexus_validation,
};
use temporal_workflow::{Duration, LocalActivityOptions};

const NAME: &str = "ValidateNexusEndpointsActivity";

#[derive(Default)]
struct Trace {
    pages: Vec<String>,
    calls: Vec<Value>,
    size: Option<OverrideGuard>,
}

struct Pages {
    client: Arc<MemoryClient>,
    trace: Mutex<Trace>,
}

#[async_trait]
impl EndpointPages for Pages {
    async fn list(
        &self,
        req: &ListNexusEndpointsRequest,
    ) -> Result<ListNexusEndpointsResponse, ServiceError> {
        let mut trace = self.trace.lock().unwrap();
        let i = trace.calls.len();
        let token: String = req
            .next_page_token
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        trace
            .calls
            .push(json!([req.last_known_table_version, req.page_size, token]));
        assert_eq!(req.last_known_table_version, 0);
        assert_eq!(req.page_size, 2 + i as i32);
        trace.size = Some(
            self.client
                .override_setting(&keys::NEXUS_ENDPOINT_LIST_DEFAULT_PAGE_SIZE, 3 + i as i64),
        );
        let mut res = ListNexusEndpointsResponse {
            table_version: 87,
            ..Default::default()
        };
        if i + 1 < trace.pages.len() {
            res.next_page_token = vec![0, 255, (i + 1) as u8];
        }
        let page = trace.pages[i].as_str();
        let variant = match page {
            "empty" => return Ok(res),
            "unavailable" => return Err(ServiceError::unavailable("offline")),
            "not-found" => return Err(ServiceError::not_found("gone")),
            "absent" => None,
            "external" => Some(Variant::External(Default::default())),
            "match" | "other" => Some(Variant::Worker(Worker {
                namespace_id: if page == "match" { "wanted" } else { "other" }.into(),
                ..Default::default()
            })),
            _ => panic!("bad page"),
        };
        let spec = variant.map(|v| NexusEndpointSpec {
            name: format!("endpoint-{i}"),
            target: Some(NexusEndpointTarget { variant: Some(v) }),
            ..Default::default()
        });
        res.entries.push(NexusEndpointEntry {
            id: "fixture".into(),
            version: 1,
            endpoint: Stored::new(NexusEndpoint {
                spec,
                ..Default::default()
            }),
        });
        Ok(res)
    }
}

#[tokio::test]
async fn registered_nexus() {
    let cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../../evals/scripts/worker-nexus.json"
    ))
    .unwrap();
    assert_eq!(cases.len(), 10);
    let client = MemoryClient::new();
    let pages = Arc::new(Pages {
        client: client.clone(),
        trace: Mutex::default(),
    });
    let registry = probe(&client, pages.clone());
    let mut rows = Vec::new();
    for case in cases {
        let bypass = case["bypass"].as_bool().unwrap_or(false);
        let _guard = client.override_setting(
            &keys::ALLOW_DELETE_NAMESPACE_IF_NEXUS_ENDPOINT_TARGET,
            bypass,
        );
        *pages.trace.lock().unwrap() = Trace {
            pages: serde_json::from_value(case["pages"].clone()).unwrap(),
            size: Some(client.override_setting(&keys::NEXUS_ENDPOINT_LIST_DEFAULT_PAGE_SIZE, 2)),
            ..Default::default()
        };
        let chain = execute(&registry, case["id"].as_str().unwrap(), "orders").await;
        let trace = pages.trace.lock().unwrap();
        assert_eq!(trace.calls.is_empty(), bypass);
        rows.push(json!([case["name"], NAME, trace.calls, chain]));
    }
    if let Some(dir) = std::env::var_os("NEXUS_RESULTS") {
        std::fs::write(
            std::path::PathBuf::from(dir).join("rust.json"),
            serde_json::to_vec(&rows).unwrap(),
        )
        .unwrap();
    }
}

fn probe(client: &Arc<MemoryClient>, pages: Arc<dyn EndpointPages + Send>) -> Arc<Registry> {
    let mut registry = Registry::new();
    register_nexus_validation(
        &mut registry,
        &Collection::new(client.clone()),
        pages,
    );
    registry.workflow("ValidatedSequence", |ctx, input| async move {
        let options = LocalActivityOptions {
            start_to_close: Duration::from_secs(30),
            retry_policy: Some(RetryPolicy {
                maximum_attempts: 1,
                ..Default::default()
            }),
            ..Default::default()
        };
        let result = ctx
            .execute_local_activity(options, NAME, input.unwrap().payloads)
            .get()
            .await?;
        assert!(result.is_none());
        Ok(None)
    });
    Arc::new(registry)
}

async fn execute(registry: &Arc<Registry>, id: &str, name: &str) -> Vec<Value> {
    let (mut task, _, _) = first_task();
    let start = &mut task.response.history.as_mut().unwrap().events[0];
    let Some(Event::WorkflowExecutionStartedEventAttributes(attrs)) = &mut start.attributes
    else {
        panic!("missing start")
    };
    attrs.input = Some(Payloads {
        payloads: vec![value::json(id), value::json(name)],
    });
    let mut run = Run::new(registry.clone(), Default::default());
    let Some(Completion::Task(request)) = run.process(&mut task, &Offline).await.unwrap()
    else {
        panic!("missing completion")
    };
    assert_eq!(request.commands.len(), 2);
    let Some(Command::RecordMarkerCommandAttributes(marker)) = &request.commands[0].attributes
    else {
        panic!("missing marker")
    };
    assert_eq!(marker.marker_name, "LocalActivity");
    let data: Value = value::from_json(value::first(marker.details.get("data"))).unwrap();
    assert_eq!(data["ActivityType"], NAME);
    let mut chain = vec![];
    let mut failure = marker.failure.as_ref();
    while let Some(f) = failure {
        let Some(FailureInfo::ApplicationFailureInfo(app)) = &f.failure_info else {
            panic!("unexpected failure {f:?}")
        };
        chain.push(json!([app.r#type, app.non_retryable, f.message]));
        failure = f.cause.as_deref();
    }
    match &request.commands[1].attributes {
        Some(Command::CompleteWorkflowExecutionCommandAttributes(_)) => {
            assert!(chain.is_empty())
        }
        Some(Command::FailWorkflowExecutionCommandAttributes(_)) => assert!(!chain.is_empty()),
        other => panic!("unexpected result {other:?}"),
    }
    chain
}

#[path = "nexus_storage.rs"]
mod storage;
