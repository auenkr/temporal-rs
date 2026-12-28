use prost::Message;
use std::sync::{Arc, Mutex};
use temporal_proto::temporal::api::{common::v1::WorkflowExecution, history::v1::History};
use temporal_worker::migration::{CATCHUP, catchup, register_catchup};
use temporal_workflow::{Registry, replay, value};

#[tokio::test]
#[ignore = "requires pinned Go replay fixtures"]
async fn paired() {
    let dir = std::path::PathBuf::from(std::env::var_os("RESULTS").unwrap());
    for mode in [
        "legacy",
        "current",
        "emit-failed",
        "wait-failed",
        "namespace",
        "cluster",
    ] {
        let bytes = std::fs::read(dir.join(format!("{mode}.pb"))).unwrap();
        let history = History::decode(bytes.as_slice()).unwrap();
        let execution = WorkflowExecution {
            workflow_id: "fixture".into(),
            run_id: "11111111-2222-4333-8444-555555555555".into(),
        };
        let mut registered = Registry::new();
        register_catchup(&mut registered);
        replay(
            Arc::new(registered),
            "fixture",
            execution.clone(),
            history.clone(),
        )
        .await
        .unwrap();

        // A failed terminal event alone does not prove the error type.
        let observed = Arc::new(Mutex::new(Vec::new()));
        let outcomes = observed.clone();
        let mut checked = Registry::new();
        checked.workflow(CATCHUP, move |ctx, input| {
            let outcomes = outcomes.clone();
            async move {
                let params = value::from_json(value::first(input.as_ref())).unwrap();
                let result = catchup(&ctx, params).await;
                let outcome = match &result {
                    Ok(()) => "ok".to_owned(),
                    Err(err) => {
                        let app = err.application_info().unwrap();
                        assert!(app.non_retryable);
                        if app.r#type == "InvalidArgument" {
                            err.failure().message.clone()
                        } else {
                            app.r#type.clone()
                        }
                    }
                };
                outcomes.lock().unwrap().push(outcome);
                result?;
                Ok(Some(value::single(value::json(&serde_json::json!({})))))
            }
        });
        replay(Arc::new(checked), "fixture", execution, history)
            .await
            .unwrap();
        let expected = match mode {
            "namespace" => "InvalidArgument: Namespace is required",
            "cluster" => "InvalidArgument: CatchupCluster is required",
            "wait-failed" => "Fixture",
            _ => "ok",
        };
        assert_eq!(*observed.lock().unwrap(), [expected]);
        println!("verified Rust replay {mode} {expected}");
    }
}
