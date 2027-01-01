//! Cold replay of public deletion histories. No poller or activity providers.
use prost::Message;
use std::path::PathBuf;
use temporal_proto::temporal::api::{
    common::v1::WorkflowExecution,
    history::v1::{History, history_event::Attributes},
};
use temporal_worker::delete_namespace::{contract::RECLAIM_WORKFLOW, reclaim, replay_completed};
use temporal_workflow::value;

const PARENT: &str = "temporal-sys-delete-namespace-workflow";

#[tokio::test]
#[ignore = "requires public namespace deletion histories from isolated Actions"]
async fn public_reclamation() {
    let root = PathBuf::from(std::env::var_os("RUNNER_TEMP").unwrap());
    for count in [
        "21",
        "2",
        "21go-rust",
        "21rust-go",
        "21pages-go-go",
        "21pages-go-rust",
        "21pages-rust-go",
    ] {
        let dir = root.join(format!("reclaim-{count}"));
        for (index, kind) in [PARENT, RECLAIM_WORKFLOW, reclaim::DELETE_EXECUTIONS]
            .into_iter()
            .enumerate()
        {
            let read = |part| std::fs::read(dir.join(format!("{index}-{part}.pb"))).unwrap();
            let mut history = History::decode(read("history").as_slice()).unwrap();
            let execution = WorkflowExecution::decode(read("execution").as_slice()).unwrap();
            replay_completed(execution.clone(), history.clone())
                .await
                .unwrap();
            let Some(Attributes::WorkflowExecutionCompletedEventAttributes(end)) =
                history.events.last_mut().unwrap().attributes.as_mut()
            else {
                panic!("missing workflow completion");
            };
            end.result = Some(value::single(value::json(&false)));
            let altered = replay_completed(execution.clone(), history.clone()).await;
            assert!(altered.is_err());
            history.events.pop();
            assert!(replay_completed(execution, history).await.is_err());
            println!("verified {kind} count={count}");
        }
    }
}
