use super::{Command, Completion, Event, Offline, Registry, Run, first_task, value};
use std::sync::Arc;
use temporal_dynamicconfig::{Collection, MemoryClient, keys};
use temporal_proto::temporal::api::failure::v1::failure::FailureInfo;
use temporal_worker::global::register_protected_namespaces;
use temporal_workflow::{Duration, LocalActivityOptions};

const NAME: &str = "ValidateProtectedNamespacesActivity";

#[tokio::test]
async fn registered_protection() {
    let cases: Vec<(String, Vec<String>)> = serde_json::from_str(include_str!(
        "../../../../../evals/scripts/worker-protected.json"
    ))
    .unwrap();
    assert_eq!(cases.len(), 12);
    let client = MemoryClient::new();
    let mut registry = Registry::new();
    register_protected_namespaces(&mut registry, &Collection::new(client.clone()));
    registry.workflow("ValidatedSequence", |ctx, input| async move {
        let options = LocalActivityOptions {
            start_to_close: Duration::from_secs(30),
            ..Default::default()
        };
        let args = input.unwrap().payloads;
        let result = ctx
            .execute_local_activity(options, NAME, args)
            .get()
            .await?;
        assert!(result.is_none());
        Ok(None)
    });
    let registry = Arc::new(registry);
    let mut rows = Vec::new();
    for (name, names) in cases {
        let rejected = names.contains(&name);
        let _setting = client.override_setting(&keys::PROTECTED_NAMESPACES, names);
        let (mut task, _, _) = first_task();
        let start = &mut task.response.history.as_mut().unwrap().events[0];
        let Some(Event::WorkflowExecutionStartedEventAttributes(attrs)) = &mut start.attributes
        else {
            panic!("missing start")
        };
        attrs.input = Some(value::single(value::json(&name)));
        let mut run = Run::new(registry.clone(), Default::default());
        let Some(Completion::Task(request)) = run.process(&mut task, &Offline).await.unwrap()
        else {
            panic!("missing completion")
        };
        assert_eq!(request.commands.len(), 2);
        let Some(Command::RecordMarkerCommandAttributes(marker)) = &request.commands[0].attributes
        else {
            panic!("missing local activity marker")
        };
        assert_eq!(marker.marker_name, "LocalActivity");
        let data: serde_json::Value =
            value::from_json(value::first(marker.details.get("data"))).unwrap();
        assert_eq!(data["ActivityType"], NAME);
        assert_eq!(marker.failure.is_some(), rejected);
        let row = match &request.commands[1].attributes {
            Some(Command::CompleteWorkflowExecutionCommandAttributes(_)) if !rejected => {
                serde_json::json!([NAME, name, "", false, ""])
            }
            Some(Command::FailWorkflowExecutionCommandAttributes(end)) if rejected => {
                let mut failure = end.failure.as_ref().unwrap();
                while let Some(cause) = &failure.cause {
                    failure = cause;
                }
                let Some(FailureInfo::ApplicationFailureInfo(app)) = &failure.failure_info else {
                    panic!("expected application error")
                };
                assert_eq!(app.r#type, "FailedPrecondition");
                assert!(app.non_retryable);
                serde_json::json!([NAME, name, app.r#type, app.non_retryable, failure.message])
            }
            other => panic!("unexpected result for {name}: {other:?}"),
        };
        rows.push(row);
    }
    if let Some(dir) = std::env::var_os("PROTECTED_RESULTS") {
        let path = std::path::PathBuf::from(dir);
        std::fs::write(path.join("rust.json"), serde_json::to_vec(&rows).unwrap()).unwrap();
    }
}
