// Compiled as a child of batcher only in the disposable Actions checkout.
use super::*;
use prost::Message;
use temporal_proto::temporal::api::{common::v1::WorkflowExecution, history::v1::History};

async fn versioned(ctx: Context, input: Option<Payloads>) -> WorkflowResult {
    if ctx.get_version("eval-source", -1, 1) == -1 {
        return run(ctx, input).await;
    }
    let params: BatchOperationInput = value::to_message(value::first(input.as_ref())).unwrap();
    let req = params.request.unwrap();
    let [target] = req.target_executions.as_slice() else {
        panic!("expected one isolated target")
    };
    ctx.cancel_workflow(&target.business_id, &target.run_id).get().await?;
    if req.job_id == "version-drain" {
        let drain = ctx.signal_channel("drain", |data| value::from_json::<bool>(value::first(data)));
        assert_eq!(drain.receive().await, Some(true));
    }
    Ok(Some(value::single(value::json(&Progress::default()))))
}

#[tokio::test]
async fn batch_version_boundary() {
    let root = std::path::PathBuf::from(std::env::var("VERSION_DIR").unwrap());
    for first in ["go", "rust"] {
        for label in ["legacy", "marked"] {
            let bytes = std::fs::read(root.join(format!("{first}-{label}"))).unwrap();
            let history = History::decode(bytes.as_slice()).unwrap();
            for aware in [true, false] {
                let mut registry = Registry::new();
                for name in WORKFLOW_TYPES {
                    if aware {
                        registry.workflow(name, versioned);
                    } else {
                        registry.workflow(name, run);
                    }
                }
                let execution = WorkflowExecution {
                    workflow_id: if label == "legacy" {
                        "job"
                    } else if std::env::var("ROUTING_PROBE").as_deref() == Ok("true") {
                        "version-drain"
                    } else {
                        "version-probe"
                    }.into(),
                    run_id: "replay".into(),
                };
                let result = temporal_workflow::replay(
                    Arc::new(registry), "evals-recovery", execution, history.clone(),
                ).await;
                println!("Rust replay first={first} history={label} aware={aware} result={result:?}");
                if !aware && label == "marked" {
                    let error = result.unwrap_err();
                    assert!(error.to_string().contains(
                        "[TMPRL1100] During replay, a matching Cancellation command was expected in history event position 7."
                    ), "{error}");
                } else {
                    result.unwrap();
                }
            }
        }
    }
}
