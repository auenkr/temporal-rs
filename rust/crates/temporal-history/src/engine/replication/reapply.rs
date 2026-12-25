//! A losing reset may acquire remote signals after it was suppressed.
use super::*;
use temporal_persistence::serialization::serialize_events;
use temporal_proto::temporal::api::history::v1::{
    WorkflowExecutionSignaledEventAttributes, WorkflowTaskStartedEventAttributes,
};
use temporal_proto::temporal::server::api::adminservice::v1::ReapplyEventsRequest;

// Only the direct passive redrive may carry a trailing task start. A
// task-only update belongs to the separately guarded sibling clock path.
pub(super) fn supported_redrive(batches: &[Vec<Stored<HistoryEvent>>]) -> bool {
    let mut events = batches.iter().flatten().peekable();
    let mut signal = false;
    while let Some(event) = events.next() {
        match event.event_type() {
            EventType::WorkflowExecutionSignaled => signal = true,
            EventType::WorkflowTaskStarted => {
                return signal && batches.len() == 1 && events.peek().is_none();
            }
            _ => return false,
        }
    }
    signal
}

impl WorkflowApi {
    pub fn with_replication_clients(mut self, clients: Arc<dyn temporal_client::Bean>) -> Self {
        self.replication_clients = Some(clients);
        self
    }

    pub(super) async fn reapply_suppressed(
        &self,
        mut lease: Lease,
        owner: &str,
        history: VersionHistory,
        batches: Vec<Vec<Stored<HistoryEvent>>>,
    ) -> Result<()> {
        let shard = self.shard()?;
        let state = lease.state().expect("loaded");
        let key = state.workflow_key();
        let info = state.execution_info();
        let histories = info
            .version_histories
            .as_ref()
            .ok_or_else(|| Error::internal("missing reset history"))?;
        let branch = version_history::current(histories)?;
        let prefix = version_history::last_item(branch)?;
        if histories.histories.len() != 1
            || !info.transition_history.is_empty()
            || state.has_buffered_events()
            || version_history::copy_until_lca(&history, &prefix)?.items != branch.items
        {
            return Err(Error::NotPorted("divergent suppressed reset"));
        }
        if !supported_redrive(&batches) {
            return Err(Error::NotPorted("advancing a suppressed reset"));
        }
        let mut signals = Vec::new();
        for event in batches.iter().flatten() {
            if event.event_type() == EventType::WorkflowTaskStarted {
                let started = WorkflowTaskStartedEventAttributes::of(event)?;
                if !state.has_pending_workflow_task()
                    || state.has_started_workflow_task()
                    || started.scheduled_event_id != info.workflow_task_scheduled_event_id
                    || event.task_id <= 0
                {
                    return Err(Error::invalid_argument(
                        "invalid suppressed workflow task start",
                    ));
                }
            } else {
                WorkflowExecutionSignaledEventAttributes::of(event)?;
                signals.push(event.clone());
            }
        }
        let last = batches.last().unwrap().last().unwrap();
        let mut lookup = WorkflowKeyRequest {
            shard_id: shard.shard_id(),
            namespace_id: key.namespace_id.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: String::new(),
            archetype_id: workflow_archetype_id(),
        };
        lookup.run_id = shard.get_current_execution(lookup.clone()).await?.run_id;
        let record = shard.get_workflow_execution(lookup).await?;
        let current = MutableState::from_record(
            shard.clone(),
            (self.settings)(&key.namespace_id),
            shard.services().namespaces.by_id(&key.namespace_id).await?,
            record.state,
            record.db_record_version,
        )?;
        let incumbent = current.execution_info();
        if current.workflow_key().run_id == key.run_id
            || incumbent.first_execution_run_id != info.first_execution_run_id
            || !incumbent.transition_history.is_empty()
            || current.has_buffered_events()
            || (last.version, last.task_id)
                > (current.last_write_version()?, incumbent.last_running_clock)
        {
            return Err(Error::NotPorted("promoting a suppressed reset"));
        }
        // Go ShouldReapplyEvent excludes the task start. Persist the complete
        // batch on the losing branch only after the remote call succeeds.
        let events = serialize_events(&signals)?;
        state.apply_events(
            &uuid::Uuid::new_v4().to_string(),
            batches,
            NewRun::default(),
        )?;
        let admin = self
            .replication_clients
            .as_ref()
            .ok_or(Error::NotPorted("remote reapplication client"))?
            .admin(owner)?;
        // Go dispatches before the bypass-current write. A failed RPC must
        // leave the previous next-event ID available to a redelivery.
        admin
            .reapply_events(tonic::Request::new(ReapplyEventsRequest {
                namespace_id: key.namespace_id,
                workflow_execution: Some(WorkflowExecution {
                    workflow_id: key.workflow_id,
                    run_id: key.run_id,
                }),
                events: Some(events.into()),
            }))
            .await
            .map_err(ServiceError::from)?;
        lease
            .persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::BypassCurrent),
                TransactionPolicy::Passive,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()
    }
}
