//! Active-side signal recovery for stale remote history branches.
use super::*;
use crate::history_builder::EventAttributes;
use temporal_persistence::serialization::deserialize_events;
use temporal_proto::temporal::api::enums::v1::EncodingType;
use temporal_proto::temporal::api::history::v1::WorkflowExecutionSignaledEventAttributes;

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
        let state = loaded(&mut lease);
        let mut signals = Vec::new();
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
            if state.reapplied.contains(&id) || (!source.is_empty() && !ids.insert(id)) {
                continue;
            }
            if event.event_type() != EventType::WorkflowExecutionSignaled {
                return Err(Error::NotPorted("reapplying non-signal events"));
            }
            WorkflowExecutionSignaledEventAttributes::of(&event)?;
            signals.push(event);
        }
        if signals.is_empty() {
            lease.release()?;
        } else if state.is_running() {
            let schedule = !super::super::signal::waits_for_first_task(state);
            for event in signals {
                state.reapply_event(&event, &BTreeSet::new())?;
            }
            state.reapplied.extend(ids);
            Self::persist_request(shard.as_ref(), lease, schedule).await?;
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
                request_id: Uuid::new_v4().to_string(),
                excluded: BTreeSet::new(),
                updates: Vec::new(),
                extra_signals: signals,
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
