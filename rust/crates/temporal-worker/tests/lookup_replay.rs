use prost::Message;
use std::sync::{Arc, Mutex};
use temporal_proto::temporal::api::{
    common::v1::WorkflowExecution,
    history::v1::{History, history_event::Attributes},
};
use temporal_worker::delete_namespace::validation::validate_and_mark;
use temporal_workflow::{Registry, replay, value};

#[tokio::test]
#[ignore = "requires persisted Go local activity histories from Actions"]
async fn replay_lookup_prefix() {
    let directory = std::path::PathBuf::from(std::env::var_os("RESULTS").unwrap());
    for mode in ["id", "name", "protected"] {
        let bytes = std::fs::read(directory.join(format!("{mode}.pb"))).unwrap();
        let expected = if mode == "protected" {
            "FailedPrecondition"
        } else {
            "Boundary"
        };
        for _ in 0..2 {
            let history = History::decode(bytes.as_slice()).unwrap();
            let first = history.events.first().unwrap().attributes.as_ref();
            let Some(Attributes::WorkflowExecutionStartedEventAttributes(start)) = first else {
                panic!("missing start");
            };
            let execution = WorkflowExecution {
                workflow_id: format!("evals-lookup-{mode}"),
                run_id: start.original_execution_run_id.clone(),
            };
            let observed = Arc::new(Mutex::new(Vec::new()));
            let outcomes = observed.clone();
            let mut registry = Registry::new();
            registry.workflow("LookupReplayProbe", move |ctx, input| {
                let outcomes = outcomes.clone();
                async move {
                    let args = input.unwrap().payloads;
                    assert_eq!(args.len(), 2);
                    let id: String = value::from_json(args.first()).unwrap();
                    let name: String = value::from_json(args.get(1)).unwrap();
                    assert_eq!(name.is_empty(), mode == "id");
                    assert_eq!(id.is_empty(), mode != "id");
                    let error = validate_and_mark(&ctx, &id, &name).await.unwrap_err();
                    let app = error.application_info().unwrap();
                    assert!(app.non_retryable);
                    outcomes.lock().unwrap().push(app.r#type.clone());
                    Ok(Some(value::single(value::json(&app.r#type))))
                }
            });
            replay(Arc::new(registry), "fixture", execution, history)
                .await
                .unwrap();
            assert_eq!(*observed.lock().unwrap(), [expected]);
        }
        println!("verified cold replay {mode} twice: {expected}");
    }
}
