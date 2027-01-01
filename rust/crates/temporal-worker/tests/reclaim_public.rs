//! Cold replay of public deletion histories. No poller or activity providers.
use prost::Message;
use std::{path::PathBuf, sync::Arc};
use temporal_proto::temporal::api::{
    common::v1::WorkflowExecution,
    history::v1::{History, history_event::Attributes},
};
use temporal_worker::delete_namespace::{contract::RECLAIM_WORKFLOW, executions, parent, reclaim};
use temporal_workflow::{Registry, replay, value};

const PARENT: &str = "temporal-sys-delete-namespace-workflow";

#[tokio::test]
#[ignore = "requires public namespace deletion histories from isolated Actions"]
async fn public_reclamation() {
    let root = PathBuf::from(std::env::var_os("RUNNER_TEMP").unwrap());
    for count in [21, 2] {
        let dir = root.join(format!("reclaim-{count}"));
        for (index, kind) in [PARENT, RECLAIM_WORKFLOW, reclaim::DELETE_EXECUTIONS]
            .into_iter()
            .enumerate()
        {
            let read = |part| std::fs::read(dir.join(format!("{index}-{part}.pb"))).unwrap();
            let history = History::decode(read("history").as_slice()).unwrap();
            let execution = WorkflowExecution::decode(read("execution").as_slice()).unwrap();
            let Some(Attributes::WorkflowExecutionCompletedEventAttributes(end)) =
                history.events.last().unwrap().attributes.as_ref()
            else {
                panic!("missing workflow completion");
            };
            let expected: serde_json::Value =
                value::from_json(value::first(end.result.as_ref())).unwrap();
            let mut registry = Registry::new();
            registry.workflow(kind, move |ctx, input| {
                let expected = expected.clone();
                async move {
                    let payload = value::first(input.as_ref());
                    let output = match kind {
                        PARENT => {
                            let params = value::from_json(payload).unwrap();
                            let result = parent::delete_namespace(&ctx, params).await?;
                            value::single(value::json(&result))
                        }
                        RECLAIM_WORKFLOW => {
                            let params = value::from_json(payload).unwrap();
                            let result = reclaim::run(&ctx, params).await?;
                            value::single(value::json(&result))
                        }
                        _ => {
                            let params = value::from_json(payload).unwrap();
                            executions::run(&ctx, params).await?.unwrap()
                        }
                    };
                    let actual: serde_json::Value =
                        value::from_json(value::first(Some(&output))).unwrap();
                    assert_eq!(actual, expected);
                    Ok(Some(output))
                }
            });
            replay(Arc::new(registry), "temporal-system", execution, history)
                .await
                .unwrap();
            println!("verified {kind} count={count}");
        }
    }
}
