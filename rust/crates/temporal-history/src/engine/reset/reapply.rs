//! Active-side recovery for stale remote history branches.
use super::*;
use crate::history_builder::EventAttributes;
use crate::workflow::update::StoredUpdates;
use temporal_persistence::serialization::deserialize_events;
use temporal_proto::temporal::api::enums::v1::EncodingType;
use temporal_proto::temporal::api::history::v1::{
    WorkflowExecutionCancelRequestedEventAttributes,
    WorkflowExecutionOptionsUpdatedEventAttributes, WorkflowExecutionSignaledEventAttributes,
    WorkflowExecutionTerminatedEventAttributes, WorkflowExecutionUpdateAcceptedEventAttributes,
    WorkflowExecutionUpdateAdmittedEventAttributes,
};
use temporal_proto::temporal::api::workflowservice::v1::RequestCancelWorkflowExecutionRequest;

fn apply_remote_event(state: &mut MutableState, event: &HistoryEvent) -> Result<()> {
    match event.event_type() {
        EventType::WorkflowExecutionCancelRequested => {
            let attrs = WorkflowExecutionCancelRequestedEventAttributes::of(event)?;
            state.add_workflow_execution_cancel_requested(
                api::RequestCancelWorkflowExecutionRequest {
                    cancel_request: Some(RequestCancelWorkflowExecutionRequest {
                        reason: attrs.cause.clone(),
                        identity: attrs.identity.clone(),
                        links: event.links.clone(),
                        ..Default::default()
                    }),
                    external_initiated_event_id: attrs.external_initiated_event_id,
                    external_workflow_execution: attrs.external_workflow_execution.clone(),
                    ..Default::default()
                },
            )?;
            Ok(())
        }
        EventType::WorkflowExecutionTerminated => {
            let attrs = WorkflowExecutionTerminatedEventAttributes::of(event)?;
            state.terminate_workflow(
                &attrs.reason,
                attrs.details.clone(),
                &attrs.identity,
                false,
                event.links.clone(),
            )
        }
        _ => state.reapply_event(event, &BTreeSet::new()),
    }
}

impl WorkflowApi {
    pub async fn reapply_events(
        &self,
        input: api::ReapplyEventsRequest,
    ) -> Result<api::ReapplyEventsResponse> {
        let request = input
            .request
            .ok_or_else(|| Error::invalid_argument("missing reapply request"))?;
        let mut key = key(input.namespace_id, request.workflow_execution)?;
        let source = std::mem::take(&mut key.run_id);
        let mut blob = request
            .events
            .ok_or_else(|| Error::invalid_argument("missing events"))?;
        if blob.encoding_type == 0 {
            blob.encoding_type = EncodingType::Proto3 as i32;
        }
        let events = deserialize_events(&blob.try_into()?)?;
        if keys::SKIP_REAPPLICATION_BY_NAMESPACE_ID
            .get(&self.dynamic)
            .value(&key.namespace_id)
        {
            return Ok(Default::default());
        }
        let shard = self.shard()?;
        let namespace = Self::active_namespace(&shard, &key.namespace_id).await?;
        let mut lease = self.request_lease(&shard, key).await?;
        let history = loader(shard.as_ref());
        let (state, registry) = self.update_registry(&mut lease, shard.as_ref(), &history);
        // Validate before mutating the cached run. Registry lookups see the target
        // branch, while this set also covers earlier admissions in the same batch.
        let mut admissions = BTreeSet::new();
        let mut attachments = BTreeSet::new();
        let mut selected = Vec::new();
        let mut cancel_requested = state.execution_info().cancel_requested;
        let mut ids = BTreeSet::new();
        for event in events {
            if !namespace.is_global() && event.version != 0 {
                return Err(Error::invalid_argument(
                    "nonlocal version in local namespace",
                ));
            }
            if shard.cluster_name_for_failover_version(namespace.is_global(), event.version)
                == shard.current_cluster_name()
            {
                continue;
            }
            let id = (source.clone(), event.event_id, event.version);
            if state.reapplied.contains(&id) || ids.contains(&id) {
                continue;
            }
            let kind = event.event_type();
            match kind {
                EventType::WorkflowExecutionSignaled => {
                    WorkflowExecutionSignaledEventAttributes::of(&event)?;
                }
                EventType::WorkflowExecutionOptionsUpdated => {
                    let options = WorkflowExecutionOptionsUpdatedEventAttributes::of(&event)?;
                    // Reject unsupported attachments before applying any earlier batch member.
                    if options
                        .workflow_update_options
                        .iter()
                        .any(|update| !update.attached_completion_callbacks.is_empty())
                    {
                        return Err(Error::NotPorted("reapplication of update callbacks"));
                    }
                    if options.time_skipping_config_updated {
                        return Err(Error::NotPorted("time skipping"));
                    }
                    let request = &options.attached_request_id;
                    if state.is_running() && !request.is_empty() {
                        let repeated = !attachments.insert(request.clone());
                        if state.skip_attached_options(options, repeated)? {
                            continue;
                        }
                    }
                }
                EventType::WorkflowExecutionUpdateAdmitted
                | EventType::WorkflowExecutionUpdateAccepted => {
                    let update_id = if kind == EventType::WorkflowExecutionUpdateAdmitted {
                        WorkflowExecutionUpdateAdmittedEventAttributes::of(&event)?
                            .request
                            .as_ref()
                            .and_then(|request| request.meta.as_ref())
                            .map(|meta| &meta.update_id)
                            .ok_or_else(|| Error::invalid_argument("missing update metadata"))?
                    } else {
                        let attrs = WorkflowExecutionUpdateAcceptedEventAttributes::of(&event)?;
                        if state.is_running() && attrs.accepted_request.is_none() {
                            continue;
                        }
                        &attrs.protocol_instance_id
                    };
                    // Reset rebuilds a different branch without the target registry.
                    if state.is_running() {
                        let store = StoredUpdates {
                            state,
                            events: &history,
                        };
                        if !admissions.insert(update_id.clone())
                            || registry.find(&store, update_id).await.is_some()
                        {
                            continue;
                        }
                    }
                }
                EventType::WorkflowExecutionCancelRequested => {
                    if !state.is_running() || cancel_requested {
                        continue;
                    }
                    WorkflowExecutionCancelRequestedEventAttributes::of(&event)?;
                    cancel_requested = true;
                }
                EventType::WorkflowExecutionTerminated => {
                    if !state.is_running() {
                        continue;
                    }
                    let attrs = WorkflowExecutionTerminatedEventAttributes::of(&event)?;
                    if matches!(
                        attrs.identity.as_str(),
                        "history-service" | "history-resetter"
                    ) {
                        continue;
                    }
                }
                _ => return Err(Error::NotPorted("unsupported reapplication event")),
            }
            if !source.is_empty() {
                ids.insert(id);
            }
            selected.push(event);
        }
        if selected.is_empty() {
            lease.release()?;
        } else if state.is_running() {
            let schedule = !super::super::signal::waits_for_first_task(state);
            for event in selected {
                apply_remote_event(state, &event)?;
            }
            state.reapplied.extend(ids);
            if state.is_running() {
                Self::persist_request(shard.as_ref(), lease, schedule).await?;
            } else {
                self.close_terminated(&shard, lease).await?;
            }
        } else {
            let base = Branch::of(state)?;
            let mut last = state
                .execution_info()
                .last_completed_workflow_task_started_event_id;
            if last == 0 {
                let mut pages = Pages::new(shard.as_ref(), &base.token, 1..base.next_event_id);
                while let Some(page) = pages.next().await? {
                    for event in page.history.iter().flat_map(|batch| &batch.events) {
                        if matches!(
                            event.event_type(),
                            EventType::WorkflowTaskScheduled | EventType::WorkflowTaskStarted
                        ) {
                            last = event.event_id;
                        }
                    }
                }
            }
            if last == 0 {
                lease.release()?;
                return Ok(Default::default());
            }
            let mut workflow = state.workflow_key();
            let base_run_id = std::mem::replace(&mut workflow.run_id, Uuid::new_v4().to_string());
            let reset = Reset {
                point: ResetPoint {
                    base_run_id,
                    last: VersionHistoryItem {
                        event_id: last,
                        version: state.event_version(last)?,
                    },
                    version: namespace.failover_version(),
                    allow_pending_children: false,
                    reason: "events-reapplication".to_owned(),
                },
                base,
                workflow,
                request_id: if keys::ENABLE_RESET_WORKFLOW_REQUEST_ID_DEDUPLICATION
                    .get(&self.dynamic)
                    .value(namespace.name())
                {
                    Uuid::new_v4().to_string()
                } else {
                    start_request_id(state)
                },
                excluded: BTreeSet::new(),
                updates: Vec::new(),
                extra_events: selected,
            };
            let runs = Runs {
                base: lease,
                other: None,
                current_is_missing: false,
            };
            Box::pin(self.reset(&shard, &namespace, runs, reset)).await?;
        }
        Ok(Default::default())
    }
}
