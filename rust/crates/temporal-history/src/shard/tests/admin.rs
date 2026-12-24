//! Operations on a run that its worker does not see, through the API of the engine and a real
//! shard.

use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState as State;
use temporal_proto::temporal::server::api::historyservice::v1 as api;
use tonic::Code;

use super::workflow_tasks::{Run, message};
use super::*;
use crate::error::Error;

impl Run {
    pub(super) async fn describe(
        &self,
        skip_force_reload: bool,
        run_id: &str,
    ) -> Result<api::DescribeMutableStateResponse, Error> {
        let mut execution = self.execution.clone();
        execution.run_id = run_id.into();
        let request = api::DescribeMutableStateRequest {
            namespace_id: LOCAL_NS.into(),
            execution: Some(execution),
            skip_force_reload,
            ..Default::default()
        };
        Box::pin(self.api.describe_mutable_state(request)).await
    }
}

#[tokio::test(start_paused = true)]
async fn describe_a_running_and_a_closed_run() {
    let mut run = Run::start(None).await;
    let run_id = run.execution.run_id.clone();
    let reads = run.host.store.count("get_workflow");
    let described = run.describe(true, &run_id).await.unwrap();
    assert_eq!(run.host.store.count("get_workflow"), reads);
    let state = described.database_mutable_state.unwrap();
    assert_eq!(described.cache_mutable_state.as_ref(), Some(&state));
    assert_eq!(state.next_event_id, 3);
    assert_eq!(state.execution_state.unwrap().run_id, run_id);

    // The state is the same after it was read from the database again.
    let described = run.describe(false, &run_id).await.unwrap();
    let state = described.database_mutable_state.unwrap();
    assert_eq!(state.next_event_id, 3);
    assert_eq!(state.execution_info.unwrap().workflow_id, "wf");

    run.close().await;
    for id in ["", &run_id] {
        let described = run.describe(false, id).await.unwrap();
        let state = described.database_mutable_state.unwrap();
        let state = state.execution_state.unwrap();
        assert_eq!(state.state(), State::Completed);
        assert_eq!(state.run_id, run_id);
    }
    let error = run.describe(false, "run").await.unwrap_err();
    message(&error, Code::InvalidArgument);
}
