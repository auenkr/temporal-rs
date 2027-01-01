//! A new run that begins with the first events of another one (`ndc/state_rebuilder.go` and
//! `ndc/workflow_resetter.go`). Reading and writing the runs is up to the engine.

use temporal_chasm::hsm;
use temporal_common::failure;
use temporal_proto::temporal::api::enums::v1::{
    ResetReapplyExcludeType as Exclude, RetryState, UpdateAdmittedEventOrigin,
    WorkflowTaskFailedCause,
};
use temporal_proto::temporal::api::history::v1::{
    ActivityTaskFailedEventAttributes, ChildWorkflowExecutionCanceledEventAttributes,
    ChildWorkflowExecutionCompletedEventAttributes, ChildWorkflowExecutionFailedEventAttributes,
    ChildWorkflowExecutionStartedEventAttributes, ChildWorkflowExecutionTerminatedEventAttributes,
    ChildWorkflowExecutionTimedOutEventAttributes,
    StartChildWorkflowExecutionFailedEventAttributes,
    StartChildWorkflowExecutionInitiatedEventAttributes, WorkflowExecutionCanceledEventAttributes,
    WorkflowExecutionCompletedEventAttributes, WorkflowExecutionFailedEventAttributes,
    WorkflowExecutionOptionsUpdatedEventAttributes, WorkflowExecutionSignaledEventAttributes,
    WorkflowExecutionTimedOutEventAttributes, WorkflowExecutionUpdateAcceptedEventAttributes,
    WorkflowExecutionUpdateAdmittedEventAttributes,
};
use temporal_proto::temporal::server::api::history::v1::VersionHistoryItem;
use temporal_proto::temporal::server::api::workflow::v1::BaseExecutionInfo;

use super::*;
use crate::constants::{EMPTY_EVENT_ID, TRANSIENT_EVENT_ID};
use crate::history_builder::EventAttributes;
use crate::workflow::event_loader::EventLoader;

const IDENTITY: &str = "history-service";

/// Where a run is reset, and how the new one goes on.
#[derive(Clone, Debug)]
pub struct ResetPoint {
    pub base_run_id: String,
    /// The last event that the runs share.
    pub last: VersionHistoryItem,
    /// Of the events that the new run adds.
    pub version: i64,
    pub reason: String,
    pub allow_pending_children: bool,
}

impl MutableState {
    /// The current run points at the one that replaced it.
    pub fn mark_as_reset(&mut self) {
        self.execution_info.workflow_was_reset = true;
    }

    /// Load legacy name-only references before applying a batch. A failed lookup must
    /// not cause a partially applied batch to be replayed on the same mutable state.
    pub(crate) async fn load_reset_namespaces(
        &mut self,
        registry: &temporal_namespace::Registry,
        events: &[HistoryEvent],
    ) -> Result<()> {
        use temporal_proto::temporal::api::history::v1::history_event::Attributes::*;
        for event in events {
            let (name, id) = match event.attributes.as_ref() {
                Some(WorkflowExecutionStartedEventAttributes(a)) => (
                    &a.parent_workflow_namespace,
                    &a.parent_workflow_namespace_id,
                ),
                Some(StartChildWorkflowExecutionInitiatedEventAttributes(a)) => {
                    (&a.namespace, &a.namespace_id)
                }
                Some(RequestCancelExternalWorkflowExecutionInitiatedEventAttributes(a)) => {
                    (&a.namespace, &a.namespace_id)
                }
                Some(SignalExternalWorkflowExecutionInitiatedEventAttributes(a)) => {
                    (&a.namespace, &a.namespace_id)
                }
                _ => continue,
            };
            if name.is_empty() || !id.is_empty() {
                continue;
            }
            let key = NamespaceKey::Name(name.clone());
            if !self.namespaces.contains_key(&key) {
                let namespace = registry.by_name(name).await?;
                self.provide_namespace(key, Ok(namespace))?;
            }
        }
        Ok(())
    }

    /// Ends `StateRebuilder.Rebuild`, after the events up to `last` were applied to a new state.
    /// `transaction_id` is that of the last batch.
    pub async fn finish_replay(
        &mut self,
        branch_token: Vec<u8>,
        last: VersionHistoryItem,
        transaction_id: i64,
        events: &EventLoader,
    ) -> Result<()> {
        let histories = self.execution_info.version_histories.as_mut();
        let histories =
            histories.ok_or_else(|| Error::internal("version histories index is out of range."))?;
        let history = version_history::current_mut(histories)?;
        history.branch_token = branch_token.into();
        if version_history::last_item(history)? != last {
            return Err(Error::invalid_argument(format!(
                "StateRebuilder unable to Rebuild mutable state to event ID: {}, version: {}, \
                 this event must be at the boundary",
                last.event_id, last.version
            )));
        }

        // Only the state counts. The tasks are generated again below.
        // Passive close clears the lookup cache. Keep the same bindings when
        // regenerating pending child, cancellation and signal transfer tasks.
        let replay_namespaces = std::mem::take(&mut self.namespaces);
        self.provide_own_namespace()?;
        self.close_transaction_as_snapshot(TransactionPolicy::Passive, None)?;
        self.execution_info.last_first_event_txn_id = transaction_id;
        self.namespaces = replay_namespaces;
        self.provide_own_namespace()?;
        self.refresh_tasks(events, false).await
    }

    pub(crate) fn provide_own_namespace(&mut self) -> Result<()> {
        let namespace = Arc::clone(&self.namespace);
        let key = NamespaceKey::Id(namespace.id().to_owned());
        self.provide_namespace(key, Ok(namespace))
    }

    /// The part of `prepareResetWorkflow` after the replay: what was in progress at the reset
    /// point ends.
    pub async fn prepare_reset(&mut self, point: &ResetPoint, events: &EventLoader) -> Result<()> {
        self.set_base_run(BaseExecutionInfo {
            run_id: point.base_run_id.clone(),
            lowest_common_ancestor_event_id: point.last.event_id,
            lowest_common_ancestor_event_version: point.last.version,
        });
        self.restart_timeouts(events).await?;
        if self.current_version() > point.version {
            return Err(Error::internal(
                "WorkflowResetter encountered version mismatch.",
            ));
        }
        self.update_current_version(point.version, false)?;
        if !point.allow_pending_children && !self.pending.children().items().is_empty() {
            return Err(Error::invalid_argument(
                "WorkflowResetter encountered pending child workflows.",
            ));
        }
        self.fail_workflow_task_for_reset(point)?;
        self.fail_activities_for_reset(&point.reason)
    }

    fn fail_workflow_task_for_reset(&mut self, point: &ResetPoint) -> Result<()> {
        let Some(mut task) = self.pending_workflow_task() else {
            return Err(Error::invalid_argument(format!(
                "Can only reset workflow to event ID in range [WorkflowTaskScheduled +1, \
                 WorkflowTaskStarted + 1]: {}",
                point.last.event_id + 1
            )));
        };
        if task.started_event_id == EMPTY_EVENT_ID {
            // Nobody gets this task, so its version does not matter.
            let start = WorkflowTaskStart {
                scheduled_event_id: task.scheduled_event_id,
                request_id: task.request_id,
                task_queue: task.task_queue,
                identity: IDENTITY.to_owned(),
                skip_versioning_check: true,
                target_revision_number: -1,
                session_info: self.session_info(),
                ..Default::default()
            };
            (_, task) = self.add_workflow_task_started(start)?;
        }
        let failure = WorkflowTaskFailure {
            cause: WorkflowTaskFailedCause::ResetWorkflow,
            failure: Some(failure::reset_workflow(&point.reason, None)),
            identity: IDENTITY.to_owned(),
            base_run_id: point.base_run_id.clone(),
            new_run_id: self.execution_state.run_id.clone(),
            fork_event_version: point.last.version,
            ..Default::default()
        };
        self.add_workflow_task_failed(&mut task, failure).map(drop)
    }

    fn fail_activities_for_reset(&mut self, reason: &str) -> Result<()> {
        let now = self.execution_state.start_time;
        let ids: Vec<i64> = self.pending.activities().items().keys().copied().collect();
        for id in ids {
            let Some(activity) = self.pending.activity(id) else {
                continue;
            };
            match activity.started_event_id {
                EMPTY_EVENT_ID => self.update_activity(id, |activity| {
                    activity.scheduled_time = now;
                    activity.first_scheduled_time = now;
                })?,
                TRANSIENT_EVENT_ID => {
                    return Err(Error::internal(
                        "WorkflowResetter encountered transient activity.",
                    ));
                }
                started_event_id => {
                    let details = activity.last_heartbeat_details.clone();
                    let attributes = ActivityTaskFailedEventAttributes {
                        failure: Some(failure::reset_workflow(reason, details)),
                        scheduled_event_id: id,
                        started_event_id,
                        identity: activity.started_identity.clone(),
                        retry_state: RetryState::NonRetryableFailure as i32,
                        ..Default::default()
                    };
                    self.add_activity_task_failed(attributes, None)?;
                }
            }
        }
        Ok(())
    }

    /// `reapplyEvents` for a reset: adds what happened after the reset point again, unless its
    /// type (`ResetReapplyExcludeType`) is excluded.
    ///
    /// The new run is neither canceled nor terminated because the old one was.
    pub fn reapply_event(&mut self, event: &HistoryEvent, excluded: &BTreeSet<i32>) -> Result<()> {
        let excludes = |kind: Exclude| excluded.contains(&(kind as i32));
        match event.event_type() {
            EventType::WorkflowExecutionSignaled if !excludes(Exclude::Signal) => {
                let signal = WorkflowExecutionSignaledEventAttributes::of(event)?;
                let attributes = WorkflowExecutionSignaledEventAttributes {
                    signal_name: signal.signal_name.clone(),
                    input: signal.input.clone(),
                    identity: signal.identity.clone(),
                    header: signal.header.clone(),
                    request_id: signal.request_id.clone(),
                    ..Default::default()
                };
                self.add_workflow_execution_signaled(attributes, event.links.clone())?;
            }
            EventType::WorkflowExecutionUpdateAdmitted if !excludes(Exclude::Update) => {
                let update = WorkflowExecutionUpdateAdmittedEventAttributes::of(event)?;
                let request = update.request.clone().unwrap_or_default();
                self.add_workflow_execution_update_admitted(request, update.origin())?;
            }
            EventType::WorkflowExecutionUpdateAccepted if !excludes(Exclude::Update) => {
                let update = WorkflowExecutionUpdateAcceptedEventAttributes::of(event)?;
                // Without a request, the update has an admitted event.
                if let Some(request) = update.accepted_request.clone() {
                    let origin = UpdateAdmittedEventOrigin::Reapply;
                    self.add_workflow_execution_update_admitted(request, origin)?;
                }
            }
            EventType::WorkflowExecutionOptionsUpdated => self.reapply_options(event)?,
            kind if hsm::nexus::triggers_workflow_task(kind).is_some() => {
                match self.change_machines(|tree| {
                    hsm::nexus::cherry_pick(tree, event, excludes(Exclude::Nexus))
                }) {
                    Ok(()) => {
                        // Reset schedules one workflow task after all reapplied events.
                        self.history.reappend(event);
                    }
                    Err(
                        hsm::Error::NotFound(_)
                        | hsm::Error::InvalidTransition(_)
                        | hsm::Error::NotCherryPickable(_),
                    ) => {}
                    Err(error) => return Err(error.into()),
                }
            }
            _ => self.reapply_child_event(event)?,
        }
        Ok(())
    }

    pub(crate) fn skip_attached_options(
        &self,
        options: &WorkflowExecutionOptionsUpdatedEventAttributes,
        attached_in_batch: bool,
    ) -> Result<bool> {
        let callbacks = options.attached_completion_callbacks.len();
        let request = &options.attached_request_id;
        if callbacks == 0 || request.is_empty() {
            return Ok(false);
        }
        if !attached_in_batch && !self.has_request_id(request) {
            return Ok(false);
        }
        if options.versioning_override.is_some() || options.unset_versioning_override {
            return Err(Error::internal(format!(
                "unable to reapply WorkflowExecutionOptionsUpdated event: {callbacks} completion \
                 callbacks are already attached but the event contains additional workflow option \
                 updates"
            )));
        }
        Ok(true)
    }

    fn reapply_options(&mut self, event: &HistoryEvent) -> Result<()> {
        let options = WorkflowExecutionOptionsUpdatedEventAttributes::of(event)?;
        if self.skip_attached_options(options, false)? {
            return Ok(());
        }
        self.record_options(options.clone(), event.links.clone())
            .map(drop)
    }

    /// Only children that the kept events started are known.
    fn reapply_child_event(&mut self, event: &HistoryEvent) -> Result<()> {
        macro_rules! close {
            ($type:ident, |$child:ident, $id:ident, $execution:ident| $add:expr) => {{
                let $child = $type::of(event)?;
                let $id = $child.initiated_event_id;
                if self.pending.child($id).is_some() {
                    let $execution = $child.workflow_execution.clone().unwrap_or_default();
                    $add?;
                }
            }};
        }
        match event.event_type() {
            EventType::StartChildWorkflowExecutionFailed => {
                let failed = StartChildWorkflowExecutionFailedEventAttributes::of(event)?;
                let id = failed.initiated_event_id;
                if self.pending.child(id).is_some() {
                    let initiated = StartChildWorkflowExecutionInitiatedEventAttributes {
                        workflow_id: failed.workflow_id.clone(),
                        workflow_type: failed.workflow_type.clone(),
                        control: failed.control.clone(),
                        ..Default::default()
                    };
                    self.add_start_child_workflow_failed(id, failed.cause(), &initiated)?;
                }
            }
            EventType::ChildWorkflowExecutionStarted => {
                let started = ChildWorkflowExecutionStartedEventAttributes::of(event)?;
                let id = started.initiated_event_id;
                let child = self.pending.child(id);
                if let Some(child) = child.filter(|c| c.started_event_id == EMPTY_EVENT_ID) {
                    let clock = child.clock;
                    self.add_child_workflow_started(
                        id,
                        started.workflow_execution.clone().unwrap_or_default(),
                        started.workflow_type.clone(),
                        started.header.clone(),
                        clock,
                    )?;
                }
            }
            EventType::ChildWorkflowExecutionCompleted => close!(
                ChildWorkflowExecutionCompletedEventAttributes,
                |child, id, execution| {
                    let closed = WorkflowExecutionCompletedEventAttributes {
                        result: child.result.clone(),
                        ..Default::default()
                    };
                    self.add_child_workflow_completed(id, execution, closed)
                }
            ),
            EventType::ChildWorkflowExecutionFailed => close!(
                ChildWorkflowExecutionFailedEventAttributes,
                |child, id, execution| {
                    let closed = WorkflowExecutionFailedEventAttributes {
                        failure: child.failure.clone(),
                        retry_state: child.retry_state,
                        ..Default::default()
                    };
                    self.add_child_workflow_failed(id, execution, closed)
                }
            ),
            EventType::ChildWorkflowExecutionCanceled => close!(
                ChildWorkflowExecutionCanceledEventAttributes,
                |child, id, execution| {
                    let closed = WorkflowExecutionCanceledEventAttributes {
                        details: child.details.clone(),
                        ..Default::default()
                    };
                    self.add_child_workflow_canceled(id, execution, closed)
                }
            ),
            EventType::ChildWorkflowExecutionTimedOut => close!(
                ChildWorkflowExecutionTimedOutEventAttributes,
                |child, id, execution| {
                    let closed = WorkflowExecutionTimedOutEventAttributes {
                        retry_state: child.retry_state,
                        ..Default::default()
                    };
                    self.add_child_workflow_timed_out(id, execution, &closed)
                }
            ),
            EventType::ChildWorkflowExecutionTerminated => close!(
                ChildWorkflowExecutionTerminatedEventAttributes,
                |child, id, execution| self.add_child_workflow_terminated(id, execution)
            ),
            _ => {}
        }
        Ok(())
    }
}

impl MutableState {
    /// Discard replay-generated writes, then regenerate tasks for the same run.
    pub(crate) async fn finish_rebuild(
        &mut self,
        old: &WorkflowExecutionInfo,
        token: bytes::Bytes,
        txn: i64,
        events: &EventLoader,
    ) -> Result<()> {
        let info = &mut *self.execution_info;
        info.transition_history.clone_from(&old.transition_history);
        info.previous_transition_history
            .clone_from(&old.previous_transition_history);
        info.last_transition_history_break_point = old.last_transition_history_break_point;
        let history = version_history::current_mut(
            info.version_histories
                .as_mut()
                .ok_or_else(|| Error::internal("missing replay history"))?,
        )?;
        history.branch_token = token;
        let items = std::mem::take(&mut history.items);
        if items.is_empty() {
            return Err(Error::internal("empty replay history"));
        }
        let namespaces = std::mem::take(&mut self.namespaces);
        self.provide_own_namespace()?;
        self.close_transaction_as_snapshot(TransactionPolicy::Active, None)?;
        let info = &mut *self.execution_info;
        version_history::current_mut(
            info.version_histories
                .as_mut()
                .expect("rebuilt version history"),
        )?
        .items = items;
        info.last_first_event_txn_id = txn;
        self.namespaces = namespaces;
        self.provide_own_namespace()?;
        self.refresh_tasks(events, false).await?;
        if self.administrative_rebuild {
            self.refresh_forward_timer();
        }
        let now = self.shard.now();
        let info = &mut *self.execution_info;
        info.state_transition_count = old.state_transition_count - 1;
        info.execution_stats.get_or_insert_default().storage_usage =
            old.execution_stats.as_ref().and_then(|s| s.storage_usage);
        info.mutable_state_rebuild_time = Some(crate::time::to_proto_timestamp(now));
        Ok(())
    }
}
