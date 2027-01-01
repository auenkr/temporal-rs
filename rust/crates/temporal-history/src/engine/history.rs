//! Read the current branch from a snapshot of the run, including closed runs.
use super::*;
use prost::Message;
use temporal_common::headers::{self, client_name};
use temporal_dynamicconfig::keys;
use temporal_persistence::manager::history::ReadHistoryBranchRequest;
use temporal_persistence::version_history;
use temporal_proto::temporal::api::{
    enums::v1::{HistoryEventFilterType, WorkflowExecutionStatus},
    history::v1::{History, HistoryEvent},
    workflowservice::v1 as frontend,
};
use temporal_proto::temporal::server::api::token::v1::HistoryContinuation;

impl WorkflowApi {
    fn history_poll_deadline(
        &self,
        namespace: &str,
        caller_deadline: Option<crate::time::Time>,
    ) -> tokio::time::Instant {
        let mut timeout = keys::HISTORY_LONG_POLL_EXPIRATION_INTERVAL
            .get(&self.dynamic)
            .value(namespace)
            .to_std();
        if let Some(end) = caller_deadline {
            let remaining = crate::time::sub(end, chrono::Utc::now()).to_std();
            timeout = timeout.min(remaining.saturating_sub(std::time::Duration::from_secs(1)));
        }
        tokio::time::Instant::now() + timeout
    }

    pub async fn get_workflow_execution_history(
        &self,
        input: api::GetWorkflowExecutionHistoryRequest,
    ) -> Result<api::GetWorkflowExecutionHistoryResponse> {
        self.get_workflow_execution_history_with_deadline(input, None)
            .await
    }

    pub(crate) async fn get_workflow_execution_history_with_deadline(
        &self,
        input: api::GetWorkflowExecutionHistoryRequest,
        caller_deadline: Option<crate::time::Time>,
    ) -> Result<api::GetWorkflowExecutionHistoryResponse> {
        let mut req = input
            .request
            .ok_or_else(|| Error::invalid_argument("Missing history request"))?;
        let close = req.history_event_filter_type() == HistoryEventFilterType::CloseEvent;
        let mut key = key(input.namespace_id, req.execution.take())?;
        let mut token = HistoryContinuation::decode(&req.next_page_token[..])
            .map_err(|_| Error::invalid_argument("Invalid NextPageToken."))?;
        let continuation = !req.next_page_token.is_empty();
        // An exhausted long poll refreshes mutable state separately in Go.
        let refresh =
            req.wait_new_event && token.is_workflow_running && token.persistence_token.is_empty();
        let validate_branch = continuation
            && !refresh
            && keys::ENABLE_PAGINATION_TOKEN_BRANCH_VALIDATION
                .get(&self.dynamic)
                .get();
        if continuation {
            if !key.run_id.is_empty() && token.run_id != key.run_id {
                return Err(Error::invalid_argument(
                    "RunId in the request does not match the NextPageToken.",
                ));
            }
            if validate_branch && token.branch_token.is_empty() {
                return Err(Error::invalid_argument("Invalid NextPageToken."));
            }
            if token.run_id.is_empty() {
                return Err(Error::invalid_argument("Invalid history run"));
            }
            key.run_id.clone_from(&token.run_id);
        }
        let shard = self.shard()?;
        let mut deadline = None;
        loop {
            let mut lease = self
                .cache
                .acquire_run(
                    shard.as_ref(),
                    key.clone(),
                    workflow_archetype_id(),
                    Priority::High,
                )
                .await?
                .load_ready(shard.clone(), (self.settings)(&key.namespace_id))
                .await?;
            let state = lease.state().expect("loaded");
            key.run_id = state.workflow_key().run_id;
            let mut branch = state.current_branch_token()?.to_vec();
            if validate_branch && token.branch_token[..] != branch[..] {
                branch = self.page_branch(branch, &token.branch_token)?;
                token.branch_token = branch.clone().into();
            }
            let next = state.next_event_id();
            let running = state.is_running();
            let info = state.execution_info();
            let last_batch = info.last_first_event_id;
            let histories = info
                .version_histories
                .as_ref()
                .ok_or_else(|| Error::internal("missing version histories"))?;
            let item = version_history::last_item(version_history::current(histories)?)?;
            let transition = info.transition_history.last().cloned();
            if continuation
                && (token.branch_token[..] != branch[..]
                    || token.next_event_id > next
                    || token.first_event_id < 1
                    || token.next_event_id < token.first_event_id)
            {
                return Err(Error::invalid_argument("Invalid history continuation"));
            }
            if !continuation {
                token.run_id.clone_from(&key.run_id);
                token.branch_token = branch.clone().into();
                token.first_event_id = 1;
            } else if token.persistence_token.is_empty() {
                token.first_event_id = token.next_event_id;
            }
            if token.persistence_token.is_empty() {
                token.next_event_id = next;
                token.is_workflow_running = running;
                token.version_history_item = Some(item);
                token.versioned_transition = transition;
            }
            let waiting = running && (close || token.first_event_id == token.next_event_id);
            // Go requests EndEventID on a fresh close-only read even when
            // WaitNewEvent is false. Only explicit long polls retain a cursor.
            if waiting && (req.wait_new_event || (close && !continuation)) {
                let end = *deadline.get_or_insert_with(|| {
                    self.history_poll_deadline(state.namespace().name(), caller_deadline)
                });
                if tokio::time::Instant::now() < end {
                    // Subscribe under the lease to close the read-to-watch race.
                    let mut watch = self.cache.notifier.watch(key.clone());
                    lease.release()?;
                    let _ = tokio::time::timeout_at(end, watch.next()).await;
                    continue;
                }
            }
            lease.release()?;
            let mut events = Vec::new();
            if !waiting && token.first_event_id < token.next_event_id {
                // Superseded transactions can leave a storage page with no
                // visible events. Fill the public page as Go ReadFullPageEvents does.
                let page = shard
                    .services()
                    .execution_manager
                    .read_full_page_events(&mut ReadHistoryBranchRequest {
                        shard_id: shard.shard_id(),
                        branch_token: branch.clone(),
                        min_event_id: if close {
                            last_batch
                        } else {
                            token.first_event_id
                        },
                        max_event_id: token.next_event_id,
                        page_size: req.maximum_page_size.clamp(1, 1000),
                        next_page_token: token.persistence_token.to_vec(),
                    })
                    .await?;
                events = page.history_events;
                token.persistence_token = page.next_page_token.into();
                if close {
                    events = events.pop().into_iter().collect();
                    token.persistence_token = Default::default();
                } else if token.persistence_token.is_empty() {
                    let request = api::GetMutableStateRequest {
                        namespace_id: key.namespace_id.clone(),
                        execution: Some(WorkflowExecution {
                            workflow_id: key.workflow_id.clone(),
                            run_id: key.run_id.clone(),
                        }),
                        current_branch_token: branch.into(),
                        version_history_item: Some(item),
                        versioned_transition: transition,
                        ..Default::default()
                    };
                    Box::pin(self.append_latest_events(&req, request, &mut token, &mut events))
                        .await?;
                }
            }
            let mut response = frontend::GetWorkflowExecutionHistoryResponse::default();
            if !token.persistence_token.is_empty()
                || (req.wait_new_event && token.is_workflow_running)
            {
                response.next_page_token = token.encode_to_vec().into();
            }
            return Ok(api::GetWorkflowExecutionHistoryResponse {
                response: Some(response),
                history: Some(History { events }),
            });
        }
    }

    /// Completes the last page: with the events that were written while the client read the pages
    /// before, and with those of a transient or speculative workflow task, which are not written.
    async fn append_latest_events(
        &self,
        req: &frontend::GetWorkflowExecutionHistoryRequest,
        request: api::GetMutableStateRequest,
        token: &mut HistoryContinuation,
        events: &mut Vec<HistoryEvent>,
    ) -> Result<()> {
        let branch_token = request.current_branch_token.to_vec();
        let state = self.get_mutable_state(request, None).await?;
        let running = state.workflow_status() == WorkflowExecutionStatus::Running;
        if state.next_event_id > token.next_event_id {
            let shard = self.shard()?;
            let mut read = ReadHistoryBranchRequest {
                shard_id: shard.shard_id(),
                branch_token,
                min_event_id: token.next_event_id,
                max_event_id: state.next_event_id,
                page_size: req.maximum_page_size.clamp(1, 1000),
                next_page_token: Vec::new(),
            };
            // Pinned Go fetchGapEvents appends one full page when a run closes
            // during ordinary pagination. A fresh read can see the later close.
            let closed_during_paging = !req.wait_new_event
                && !req.next_page_token.is_empty()
                && token.is_workflow_running
                && !running;
            let manager = &shard.services().execution_manager;
            loop {
                let page = manager.read_full_page_events(&mut read).await?;
                events.extend(page.history_events);
                if closed_during_paging || page.next_page_token.is_empty() {
                    break;
                }
                read.next_page_token = page.next_page_token;
            }
            token.next_event_id = state.next_event_id;
            token.is_workflow_running = running;
        }
        let client = headers::get(&headers::scope::current(), headers::CLIENT_NAME);
        let wanted = keys::SEND_TRANSIENT_OR_SPECULATIVE_WORKFLOW_TASK_EVENTS
            .get(&self.dynamic)
            .value(&req.namespace)
            // As in Go, the CLI and the UI show only what is written.
            && !matches!(&*client, client_name::CLI | client_name::UI);
        let unwritten = state.transient_or_speculative_tasks.unwrap_or_default();
        let follows = (token.next_event_id..)
            .zip(&unwritten.history_suffix)
            .all(|(id, event)| event.event_id == id);
        if wanted && running && follows {
            events.extend(unwritten.history_suffix);
        }
        Ok(())
    }
}

impl WorkflowApi {
    pub async fn get_mutable_state(
        &self,
        req: api::GetMutableStateRequest,
        caller_deadline: Option<crate::time::Time>,
    ) -> Result<api::GetMutableStateResponse> {
        use temporal_chasm::transition_history::{StalenessError, check_staleness};
        use temporal_proto::temporal::api::{
            common::v1::WorkflowType, enums::v1::TaskQueueKind, taskqueue::v1::TaskQueue,
        };
        use temporal_proto::temporal::server::api::{
            enums::v1::WorkflowTaskType, errordetails::v1::CurrentBranchChangedFailure,
        };
        validate_namespace(&req.namespace_id)?;
        let mut key = key(req.namespace_id, req.execution)?;
        let shard = self.shard()?;
        let mut deadline = None;
        let mut item = req.version_history_item;
        loop {
            let mut lease = self
                .cache
                .acquire_run(
                    shard.as_ref(),
                    key.clone(),
                    workflow_archetype_id(),
                    Priority::High,
                )
                .await?
                .load_ready(shard.clone(), (self.settings)(&key.namespace_id))
                .await?;
            let state = lease.state().expect("loaded");
            let info = state.execution_info();
            let execution = state.execution_state();
            key.run_id.clone_from(&execution.run_id);
            let branch = state.current_branch_token()?;
            let changed = || {
                ServiceError::current_branch_changed(CurrentBranchChangedFailure {
                    current_branch_token: branch.to_vec().into(),
                    request_branch_token: req.current_branch_token.clone(),
                    current_versioned_transition: info.transition_history.last().cloned(),
                    request_versioned_transition: req.versioned_transition,
                })
            };
            if let Some(reference) = &req.versioned_transition {
                match check_staleness(&info.transition_history, reference) {
                    Err(StalenessError::StaleReference(_)) => return Err(changed().into()),
                    Err(StalenessError::StaleState(_)) => {
                        return Err(Error::unavailable("mutable state is stale"));
                    }
                    _ => {}
                }
            }
            let histories = info
                .version_histories
                .as_ref()
                .ok_or_else(|| Error::internal("missing version histories"))?;
            let current = version_history::current(histories)?;
            if let Some(reference) = &item {
                if !version_history::contains_item(current, reference) {
                    return Err(changed().into());
                }
            } else {
                // Keep the original branch reference across notifier wakeups.
                item = Some(version_history::last_item(current)?);
            }
            let transient = state
                .pending_workflow_task()
                .filter(|task| {
                    state.is_transient_workflow_task() || task.kind == WorkflowTaskType::Speculative
                })
                .map(|task| state.transient_workflow_task_info(&task, ""));
            let response = api::GetMutableStateResponse {
                execution: Some(WorkflowExecution {
                    workflow_id: key.workflow_id.clone(),
                    run_id: key.run_id.clone(),
                }),
                workflow_type: Some(WorkflowType {
                    name: info.workflow_type_name.clone(),
                }),
                next_event_id: state.next_event_id(),
                previous_started_event_id: info.last_completed_workflow_task_started_event_id,
                last_first_event_id: info.last_first_event_id,
                last_first_event_txn_id: info.last_first_event_txn_id,
                task_queue: Some(TaskQueue {
                    name: info.task_queue.clone(),
                    kind: TaskQueueKind::Normal as i32,
                    ..Default::default()
                }),
                sticky_task_queue: Some(TaskQueue {
                    name: info.sticky_task_queue.clone(),
                    kind: TaskQueueKind::Sticky as i32,
                    normal_name: info.task_queue.clone(),
                }),
                sticky_task_queue_schedule_to_start_timeout: info.sticky_schedule_to_start_timeout,
                current_branch_token: branch.to_vec().into(),
                workflow_state: execution.state,
                workflow_status: execution.status,
                version_histories: info.version_histories.clone(),
                is_sticky_task_queue_enabled: state.is_sticky_task_queue_set(),
                first_execution_run_id: info.first_execution_run_id.clone(),
                most_recent_worker_version_stamp: info.most_recent_worker_version_stamp.clone(),
                assigned_build_id: info.assigned_build_id.clone(),
                inherited_build_id: info.inherited_build_id.clone(),
                transition_history: info.transition_history.clone(),
                versioning_info: info.versioning_info.clone(),
                transient_or_speculative_tasks: transient,
                nexus_serialization_context: info.propagated_nexus_serialization_context.clone(),
                session_state: info.session_state,
            };
            if req.expected_next_event_id >= state.next_event_id()
                && execution.status()
                    == temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus::Running
            {
                let end = *deadline.get_or_insert_with(|| {
                    self.history_poll_deadline(state.namespace().name(), caller_deadline)
                });
                if tokio::time::Instant::now() < end {
                    let mut watch = self.cache.notifier.watch(key.clone());
                    lease.release()?;
                    // Like Go, return the last validated snapshot without reopening a closing shard.
                    tokio::select! {
                        biased;
                        () = shard.wait_for_shutdown() => return Ok(response),
                        _ = tokio::time::timeout_at(end, watch.next()) => continue,
                    }
                }
            }
            lease.release()?;
            return Ok(response);
        }
    }
}
