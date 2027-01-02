//! Start a workflow using the same current-record condition as Go. The
//! database decides which competing starter won, even across shard handoff.
use super::command_attributes::{capped, task_timeout};
use super::signal::Signal;
use super::*;
use crate::constants::EMPTY_VERSION;
use crate::history_builder::EventAttributes as _;
use crate::time::{Duration, Time, from_proto_duration, sub, to_proto_duration};
use crate::workflow::update::AbortReason;
use temporal_common::{enums::GoEnum, payload, retry_policy, timestamp};
use temporal_dynamicconfig::keys;
use temporal_namespace::Namespace;
use temporal_persistence::PersistenceError;
use temporal_persistence::error::CurrentWorkflowConditionFailed;
use temporal_persistence::types::CreateWorkflowMode;
use temporal_proto::temporal::api::common::v1::{Link, link};
use temporal_proto::temporal::api::enums::v1::{
    EventType, ResourceExhaustedCause, ResourceExhaustedScope, WorkflowExecutionStatus as Status,
    WorkflowIdConflictPolicy as Conflict, WorkflowIdReusePolicy as Reuse,
};
use temporal_proto::temporal::api::errordetails::v1::WorkflowExecutionAlreadyStartedFailure;
use temporal_proto::temporal::api::history::v1::{
    WorkflowExecutionOptionsUpdatedEventAttributes, WorkflowExecutionStartedEventAttributes,
};
use temporal_proto::temporal::api::workflowservice::v1::StartWorkflowExecutionRequest;
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState as State;
use temporal_validation::size;
use uuid::Uuid;

/// What to do with the current run of the workflow ID.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Duplicate {
    /// It is closed and a new run may follow.
    Follow,
    UseExisting,
    Terminate,
}

pub(super) fn event_link(namespace: &str, workflow_id: &str, run_id: &str) -> Link {
    history_link(
        namespace,
        workflow_id,
        run_id,
        1,
        EventType::WorkflowExecutionStarted,
    )
}

pub(super) fn history_link(
    namespace: &str,
    workflow_id: &str,
    run_id: &str,
    event_id: i64,
    event_type: EventType,
) -> Link {
    let reference =
        link::workflow_event::Reference::EventRef(link::workflow_event::EventReference {
            event_id,
            event_type: event_type as i32,
        });
    workflow_link(namespace, workflow_id, run_id, reference)
}

/// `GenerateRequestIDRefLink`.
pub(super) fn request_id_link(
    namespace: &str,
    workflow_id: &str,
    run_id: &str,
    request_id: &str,
    event_type: EventType,
) -> Link {
    let reference =
        link::workflow_event::Reference::RequestIdRef(link::workflow_event::RequestIdReference {
            request_id: request_id.to_owned(),
            event_type: event_type as i32,
        });
    workflow_link(namespace, workflow_id, run_id, reference)
}

fn workflow_link(
    namespace: &str,
    workflow_id: &str,
    run_id: &str,
    reference: link::workflow_event::Reference,
) -> Link {
    Link {
        variant: Some(link::Variant::WorkflowEvent(link::WorkflowEvent {
            namespace: namespace.to_owned(),
            workflow_id: workflow_id.to_owned(),
            run_id: run_id.to_owned(),
            reference: Some(reference),
        })),
    }
}

/// `NewWorkflowVersionCheck`: a new run must not have an older version than the previous one.
pub(super) fn check_version(
    shard: &dyn ShardContext,
    namespace: &Namespace,
    previous: i64,
) -> Result<()> {
    if previous == EMPTY_VERSION || previous <= namespace.failover_version() {
        return Ok(());
    }
    let active = shard.cluster_name_for_failover_version(namespace.is_global(), previous);
    let current = shard.current_cluster_name();
    if active != current {
        return Err(ServiceError::namespace_not_active(namespace.name(), &current, &active).into());
    }
    // Only the namespace cache of this host is behind.
    Err(Error::unavailable(format!(
        "namespace {} information on this host is out of date, retry later",
        namespace.name()
    )))
}

fn already_started(message: String, current: &CurrentWorkflowConditionFailed) -> Error {
    let start_request_id = current
        .request_ids
        .iter()
        .find(|(_, info)| info.event_type == EventType::WorkflowExecutionStarted as i32)
        .map(|(id, _)| id.clone())
        .unwrap_or_default();
    ServiceError::workflow_execution_already_started(
        message,
        WorkflowExecutionAlreadyStartedFailure {
            run_id: current.run_id.clone(),
            first_execution_run_id: current.first_execution_run_id.clone(),
            start_request_id,
        },
    )
    .into()
}

/// `GetFirstRunID`.
pub(super) async fn first_run_id(shard: &dyn ShardContext, state: &MutableState) -> Result<String> {
    let known = &state.execution_state().first_execution_run_id;
    if !known.is_empty() {
        return Ok(known.clone());
    }
    let event = super::updates::loader(shard).start_event(state).await?;
    let start = WorkflowExecutionStartedEventAttributes::of(&event)?;
    Ok(start.first_execution_run_id.clone())
}

impl WorkflowApi {
    /// `GetActiveNamespace`.
    pub(super) async fn active_namespace(
        shard: &Arc<dyn ShardContext>,
        id: &str,
    ) -> Result<Arc<Namespace>> {
        validate_namespace(id)?;
        let namespace = shard.services().namespaces.by_id(id).await?;
        let cluster = shard.current_cluster_name();
        if !namespace.is_active_in(&cluster) {
            return Err(ServiceError::namespace_not_active(
                namespace.name(),
                &cluster,
                namespace.active_cluster_name(),
            )
            .into());
        }
        Ok(namespace)
    }

    /// Applies defaults and limits to a request, and checks it.
    pub(super) fn prepare_start(
        &self,
        namespace: &str,
        request: &mut StartWorkflowExecutionRequest,
    ) -> Result<()> {
        #[allow(deprecated)]
        let terminate = Reuse::TerminateIfRunning;
        if request.workflow_id_reuse_policy() == terminate {
            request.set_workflow_id_conflict_policy(Conflict::TerminateExisting);
            request.set_workflow_id_reuse_policy(Reuse::AllowDuplicate);
        }
        let execution = from_proto_duration(request.workflow_execution_timeout.as_ref());
        let requested = from_proto_duration(request.workflow_run_timeout.as_ref());
        let run = capped(requested, execution);
        if run != requested {
            request.workflow_run_timeout = Some(to_proto_duration(run));
        }
        let requested = from_proto_duration(request.workflow_task_timeout.as_ref());
        let default = keys::DEFAULT_WORKFLOW_TASK_TIMEOUT
            .get(&self.dynamic)
            .value(namespace);
        let task = task_timeout(requested, run, default);
        if task != requested {
            request.workflow_task_timeout = Some(to_proto_duration(task));
        }
        // An eager start is always optional for the server.
        request.request_eager_execution = false;

        if request.request_id.is_empty() {
            return Err(Error::invalid_argument("Missing request ID."));
        }
        for (name, timeout) in [
            ("Execution", &mut request.workflow_execution_timeout),
            ("Run", &mut request.workflow_run_timeout),
            ("Task", &mut request.workflow_task_timeout),
        ] {
            timestamp::validate_and_cap(timeout.as_mut()).map_err(|error| {
                Error::invalid_argument(format!("invalid Workflow{name}TimeoutSeconds: {error}"))
            })?;
        }
        let queue = request.task_queue.as_ref().map_or("", |queue| &queue.name);
        if queue.is_empty() {
            return Err(Error::invalid_argument("Missing Taskqueue."));
        }
        let kind = request.workflow_type.as_ref().map_or("", |kind| &kind.name);
        if kind.is_empty() {
            return Err(Error::invalid_argument("Missing WorkflowType."));
        }
        let max = keys::MAX_ID_LENGTH_LIMIT.get(&self.dynamic).get();
        for (name, value) in [
            ("Namespace", request.namespace.as_str()),
            ("WorkflowId", request.workflow_id.as_str()),
            ("TaskQueue", queue),
            ("WorkflowType", kind),
        ] {
            if exceeds(value.len(), max) {
                return Err(Error::invalid_argument(format!(
                    "{name} exceeds length limit."
                )));
            }
        }
        retry_policy::validate(request.retry_policy.as_mut())?;
        self.check_blob_size(namespace, size::optional_payloads(request.input.as_ref()))?;
        let memo = request.memo.as_ref().map_or(0, size::memo);
        let limit = keys::MEMO_SIZE_LIMIT_ERROR
            .get(&self.dynamic)
            .value(namespace);
        if exceeds(memo, limit) {
            return Err(Error::invalid_argument("Memo size exceeds limit."));
        }
        Ok(())
    }

    pub(super) fn check_blob_size(&self, namespace: &str, size: usize) -> Result<()> {
        let limit = keys::BLOB_SIZE_LIMIT_ERROR
            .get(&self.dynamic)
            .value(namespace);
        if exceeds(size, limit) {
            return Err(Error::invalid_argument("Blob data size exceeds limit."));
        }
        Ok(())
    }

    /// `NewWorkflowWithSignal`. The signal comes before the first workflow task.
    pub(super) fn new_run(
        &self,
        shard: &Arc<dyn ShardContext>,
        namespace: &Arc<Namespace>,
        input: &api::StartWorkflowExecutionRequest,
        run_id: &str,
        signal: Option<Signal>,
    ) -> Result<MutableState> {
        let request = input.start_request.as_ref();
        let execution = WorkflowExecution {
            workflow_id: request.map_or_else(String::new, |r| r.workflow_id.clone()),
            run_id: run_id.to_owned(),
        };
        let initial = input
            .time_skipping_state_propagation
            .and_then(|p| p.initial_skipped_duration);
        let mut state = MutableState::new(
            shard.clone(),
            (self.settings)(&input.namespace_id),
            namespace.clone(),
            &execution.workflow_id,
            run_id,
            crate::time::add(shard.now(), from_proto_duration(initial.as_ref())),
        );
        let event = state.add_workflow_execution_started(&execution, input)?;
        if let Some(signal) = signal {
            signal.add(&mut state)?;
        }
        if input.parent_execution_info.is_none() {
            state.add_first_workflow_task_scheduled(None, &event, false)?;
        }
        state.create_history_branch()?;
        Ok(state)
    }

    /// Makes `state` the current run, after the closed `previous` one with its last write version.
    pub(super) async fn create_run(
        &self,
        shard: &Arc<dyn ShardContext>,
        state: MutableState,
        previous: Option<&(String, i64)>,
    ) -> Result<()> {
        let mut lease = self
            .cache
            .acquire(
                state.workflow_key(),
                workflow_archetype_id(),
                Priority::High,
            )
            .await?;
        lease.install(state)?;
        Self::create_locked(shard, lease, previous).await
    }

    pub(super) async fn create_locked(
        shard: &Arc<dyn ShardContext>,
        lease: Lease,
        previous: Option<&(String, i64)>,
    ) -> Result<()> {
        let (previous_run_id, previous_last_write_version) = previous.cloned().unwrap_or_default();
        let write = Write::Create {
            mode: if previous.is_some() {
                CreateWorkflowMode::UpdateCurrent
            } else {
                CreateWorkflowMode::BrandNew
            },
            previous_run_id,
            previous_last_write_version,
            check_run_already_exists: false,
        };
        lease
            .persist(
                shard.as_ref(),
                write,
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()
    }

    /// Terminates the locked run and starts `next` in one transaction.
    pub(super) async fn replace_run(
        &self,
        shard: &Arc<dyn ShardContext>,
        lease: Lease,
        next: MutableState,
    ) -> Result<()> {
        let run_id = next.workflow_key().run_id;
        let namespace = next.namespace().clone();
        self.replace_locked(
            shard,
            lease,
            &namespace,
            &run_id,
            Write::ContinueAsNew(Box::new(next)),
        )
        .await
    }

    pub(super) async fn replace_locked(
        &self,
        shard: &Arc<dyn ShardContext>,
        mut lease: Lease,
        namespace: &Namespace,
        run_id: &str,
        write: Write,
    ) -> Result<()> {
        let details = payload::encode(&format!("terminated by new runID: {run_id}"))
            .map_err(|error| Error::internal(error.to_string()))?;
        let state = lease.state().expect("loaded");
        state.terminate_workflow(
            "TerminateIfRunning WorkflowIdReusePolicy",
            Some(payload::payloads([details])),
            "history-service",
            false,
            Vec::new(),
        )?;
        check_version(shard.as_ref(), namespace, state.last_write_version()?)?;
        let mut lease = lease
            .persist(
                shard.as_ref(),
                write,
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?;
        let events = super::updates::loader(shard.as_ref());
        let (_, updates) = self.update_registry(&mut lease, shard.as_ref(), &events);
        updates.abort(AbortReason::WorkflowCompleted);
        lease.release()
    }

    /// `ResolveDuplicateWorkflowID`, or the error to return.
    pub(super) fn resolve_duplicate(
        &self,
        now: Time,
        namespace: &str,
        workflow_id: &str,
        current: &CurrentWorkflowConditionFailed,
        reuse: i32,
        conflict: i32,
    ) -> Result<Duplicate> {
        match State::try_from(current.state) {
            Ok(State::Created | State::Running) => match Conflict::try_from(conflict) {
                Ok(Conflict::Fail) => Err(already_started(
                    format!(
                        "Workflow execution is already running. WorkflowId: {workflow_id}, RunId: {}.",
                        current.run_id
                    ),
                    current,
                )),
                Ok(Conflict::UseExisting) => Ok(Duplicate::UseExisting),
                Ok(Conflict::TerminateExisting) => {
                    self.check_start_rate(now, namespace, workflow_id, current, "restarts")?;
                    Ok(Duplicate::Terminate)
                }
                _ => Err(Error::internal(format!(
                    "Failed to process start workflow id conflict policy: {}.",
                    Conflict::go_name_of(conflict)
                ))),
            },
            Ok(State::Completed) => {
                self.resolve_reuse(now, namespace, workflow_id, current, reuse)?;
                Ok(Duplicate::Follow)
            }
            state => Err(Error::internal(format!(
                "Failed to process workflow, workflow has invalid state: {state:?}."
            ))),
        }
    }

    /// `ResolveWorkflowIDReusePolicy`: whether a run may follow a closed one.
    pub(super) fn resolve_reuse(
        &self,
        now: Time,
        namespace: &str,
        workflow_id: &str,
        current: &CurrentWorkflowConditionFailed,
        reuse: i32,
    ) -> Result<()> {
        let failed = matches!(
            Status::try_from(current.status),
            Ok(Status::Failed | Status::Canceled | Status::Terminated | Status::TimedOut)
        );
        let run_id = &current.run_id;
        match Reuse::try_from(reuse) {
            Ok(Reuse::AllowDuplicate) => {}
            Ok(Reuse::AllowDuplicateFailedOnly) if failed => {}
            Ok(Reuse::AllowDuplicateFailedOnly) => {
                return Err(already_started(
                    format!(
                        "Workflow execution already finished successfully. WorkflowId: {workflow_id}, RunId: {run_id}. Workflow Id reuse policy: allow duplicate workflow Id if last run failed."
                    ),
                    current,
                ));
            }
            Ok(Reuse::RejectDuplicate) => {
                return Err(already_started(
                    format!(
                        "Workflow execution already finished. WorkflowId: {workflow_id}, RunId: {run_id}. Workflow Id reuse policy: reject duplicate workflow Id."
                    ),
                    current,
                ));
            }
            _ => {
                return Err(Error::internal(format!(
                    "Failed to process start workflow id reuse policy: {}.",
                    Reuse::go_name_of(reuse)
                )));
            }
        }
        self.check_start_rate(now, namespace, workflow_id, current, "starts")
    }

    /// Refuses to start a workflow ID again too soon.
    fn check_start_rate(
        &self,
        now: Time,
        namespace: &str,
        workflow_id: &str,
        current: &CurrentWorkflowConditionFailed,
        what: &str,
    ) -> Result<()> {
        let enabled = keys::ENABLE_WORKFLOW_ID_REUSE_START_TIME_VALIDATION
            .get(&self.dynamic)
            .value(namespace);
        let Some(start) = current.start_time.filter(|_| enabled) else {
            return Ok(());
        };
        let interval = keys::WORKFLOW_ID_REUSE_MINIMAL_INTERVAL
            .get(&self.dynamic)
            .value(namespace);
        let since = sub(now, start);
        if interval.is_zero() || since < Duration::ZERO || interval < since {
            return Ok(());
        }
        Err(ServiceError::resource_exhausted(
            ResourceExhaustedCause::BusyWorkflow,
            ResourceExhaustedScope::Namespace,
            format!(
                "Too many {what} for workflow {workflow_id}. Time since last start: {} ms",
                since.0 / 1_000_000
            ),
        )
        .into())
    }

    /// Attaches what the request asks for to the running workflow. Returns false if it has closed.
    async fn attach_to_existing(
        &self,
        shard: &Arc<dyn ShardContext>,
        key: WorkflowKey,
        request: &StartWorkflowExecutionRequest,
    ) -> Result<bool> {
        let Some(options) = &request.on_conflict_options else {
            return Ok(true);
        };
        let mut lease = self.request_lease(shard, key).await?;
        let state = lease.state().expect("loaded");
        if !state.is_running() {
            lease.release()?;
            return Ok(false);
        }
        let mut attributes = WorkflowExecutionOptionsUpdatedEventAttributes::default();
        if options.attach_request_id {
            attributes.attached_request_id = request.request_id.clone();
        }
        if options.attach_completion_callbacks {
            attributes.attached_completion_callbacks = request.completion_callbacks.clone();
        }
        let links = if options.attach_links {
            request.links.clone()
        } else {
            Vec::new()
        };
        state.add_workflow_execution_options_updated(attributes, links)?;
        self.persist_update(shard, lease).await?;
        Ok(true)
    }

    pub async fn start_workflow_execution(
        &self,
        mut input: api::StartWorkflowExecutionRequest,
    ) -> Result<api::StartWorkflowExecutionResponse> {
        let shard = self.shard()?;
        let namespace = Self::active_namespace(&shard, &input.namespace_id).await?;
        let request = input
            .start_request
            .as_mut()
            .ok_or_else(|| Error::invalid_argument("Missing start request."))?;
        self.prepare_start(namespace.name(), request)?;
        let mut reactivation = None;
        if input.parent_execution_info.is_some()
            && let Some(value) = &request.versioning_override
        {
            use temporal_worker_versioning::overrides;
            overrides::validate_structure(value)?;
            if overrides::target_version(value).is_some() {
                let versions = self
                    .reset_versions
                    .as_ref()
                    .ok_or_else(|| Error::unavailable("missing Matching membership client"))?;
                let queue = request
                    .task_queue
                    .as_ref()
                    .ok_or_else(|| Error::invalid_argument("Missing child task queue."))?;
                reactivation = versions
                    .validate(namespace.id(), &queue.name, value)
                    .await?;
            }
        }
        let request = input.start_request.as_ref().expect("validated above");
        let workflow_id = request.workflow_id.clone();
        let request_id = request.request_id.clone();
        let on_conflict = request.on_conflict_options;
        let conflict = request.workflow_id_conflict_policy;
        let reuse = request.workflow_id_reuse_policy;
        let run_key = |run_id: &str| WorkflowKey::new(&input.namespace_id, &workflow_id, run_id);
        let permit = self.scheduler_registration(&input).await?;
        let pointer = self
            .cache
            .acquire(run_key(""), workflow_archetype_id(), Priority::High)
            .await?;
        let started = |run_id: String| api::StartWorkflowExecutionResponse {
            link: Some(event_link(namespace.name(), &workflow_id, &run_id)),
            first_execution_run_id: run_id.clone(),
            run_id,
            started: true,
            status: Status::Running as i32,
            ..Default::default()
        };
        // The replay fixture requires a Go-created target. Only the grant
        // fixture can create one, after claiming an exact source decision.
        #[cfg(feature = "eval-scheduler-chain")]
        if workflow_id.starts_with("chain-reverse-retry-replay-")
            || workflow_id.starts_with(super::scheduler_grant::PREFIX)
        {
            let grant = workflow_id.starts_with(super::scheduler_grant::PREFIX);
            let current = match shard
                .get_current_execution(temporal_persistence::types::WorkflowKeyRequest {
                    namespace_id: input.namespace_id.clone(),
                    workflow_id: workflow_id.clone(),
                    run_id: String::new(),
                    archetype_id: workflow_archetype_id(),
                    shard_id: shard.shard_id(),
                })
                .await
            {
                Ok(current) => current,
                Err(Error::Persistence(PersistenceError::NotFound(_))) if grant => {
                    shard.assert_ownership().await?;
                    let run_id = super::scheduler_grant::claim(&input).await?;
                    shard.assert_ownership().await?;
                    let state = self.new_run(&shard, &namespace, &input, &run_id, None)?;
                    self.create_run(&shard, state, None).await?;
                    pointer.release()?;
                    eprintln!("scheduler grant created {request_id} {run_id}");
                    if super::scheduler_grant::committed_fixture()
                        && std::env::var("EVALS_CLAIM_PHASE").as_deref() == Ok("hold")
                    {
                        std::future::pending::<()>().await;
                    }
                    let mut response = started(run_id);
                    response.clock = Some(shard.new_vector_clock()?);
                    return Ok(response);
                }
                Err(Error::Persistence(PersistenceError::NotFound(_))) => {
                    return Err(Error::not_found("missing scheduler replay target"));
                }
                Err(err) => return Err(err),
            };
            let mut lease = self.request_lease(&shard, run_key(&current.run_id)).await?;
            let state = lease.state().expect("loaded");
            let matches = state.execution_state().run_id == current.run_id
                && first_run_id(shard.as_ref(), state).await? == current.run_id
                && state
                    .scheduler_registration_matches(&request_id, &request.completion_callbacks)?;
            lease.release()?;
            pointer.release()?;
            if !matches {
                return Err(Error::invalid_argument("scheduler registration mismatch"));
            }
            if grant {
                super::scheduler_grant::verify_claim(
                    self,
                    &input,
                    &workflow_id,
                    &request_id,
                    &current.run_id,
                )
                .await?;
                eprintln!("scheduler grant replay {request_id} {}", current.run_id);
            }
            shard.assert_ownership().await?;
            let mut response = started(current.run_id);
            response.clock = Some(shard.new_vector_clock()?);
            return Ok(response);
        }
        let run_id = Uuid::new_v4().to_string();
        let mut previous = None;
        let mut initial_branch = None;
        let mut response = loop {
            let mut state = if let Some(id) = &permit {
                super::scheduler::REGISTRATION.sync_scope(id.clone(), || {
                    self.new_run(&shard, &namespace, &input, &run_id, None)
                })?
            } else {
                self.new_run(&shard, &namespace, &input, &run_id, None)?
            };
            if let Some(token) = initial_branch.take() {
                state.set_current_branch_token(token)?;
            } else {
                initial_branch = Some(bytes::Bytes::copy_from_slice(state.current_branch_token()?));
            }
            let mut current = match self.create_run(&shard, state, previous.as_ref()).await {
                Ok(()) => break started(run_id),
                Err(Error::Persistence(PersistenceError::CurrentWorkflowConditionFailed(
                    current,
                ))) if previous.is_none() && !current.run_id.is_empty() => current,
                Err(error) => return Err(error),
            };
            let current_key = run_key(&current.run_id);
            if current.first_execution_run_id.is_empty()
                && let Ok(mut lease) = self.request_lease(&shard, current_key.clone()).await
            {
                // Records of older servers do not have it.
                let state = lease.state().expect("loaded");
                if let Ok(first) = first_run_id(shard.as_ref(), state).await {
                    current.first_execution_run_id = first;
                }
                lease.release()?;
            }
            let attached = |run_id: &str| {
                request_id_link(
                    namespace.name(),
                    &workflow_id,
                    run_id,
                    &request_id,
                    EventType::WorkflowExecutionOptionsUpdated,
                )
            };
            if let Some(info) = current.request_ids.get(&request_id) {
                let created = info.event_type == EventType::WorkflowExecutionStarted as i32;
                break api::StartWorkflowExecutionResponse {
                    link: Some(if created {
                        event_link(namespace.name(), &workflow_id, &current.run_id)
                    } else {
                        attached(&current.run_id)
                    }),
                    run_id: current.run_id.clone(),
                    first_execution_run_id: current.first_execution_run_id.clone(),
                    started: created,
                    status: current.status,
                    ..Default::default()
                };
            }
            check_version(shard.as_ref(), &namespace, current.last_write_version)?;
            let now = shard.now();
            match self.resolve_duplicate(
                now,
                namespace.name(),
                &workflow_id,
                &current,
                reuse,
                conflict,
            )? {
                Duplicate::Follow => {}
                Duplicate::UseExisting => {
                    let request = input.start_request.as_ref().expect("checked");
                    if self
                        .attach_to_existing(&shard, current_key, request)
                        .await?
                    {
                        break api::StartWorkflowExecutionResponse {
                            link: Some(if on_conflict.is_some_and(|o| o.attach_request_id) {
                                attached(&current.run_id)
                            } else {
                                event_link(namespace.name(), &workflow_id, &current.run_id)
                            }),
                            run_id: current.run_id.clone(),
                            first_execution_run_id: current.first_execution_run_id.clone(),
                            status: Status::Running as i32,
                            ..Default::default()
                        };
                    }
                    self.resolve_reuse(now, namespace.name(), &workflow_id, &current, reuse)?;
                }
                Duplicate::Terminate => {
                    let mut lease = self.request_lease(&shard, current_key).await?;
                    let state = lease.state().expect("loaded");
                    if !state.is_running() {
                        // The whole request is retried.
                        lease.release()?;
                        return Err(Error::unavailable(
                            "Termination failed: workflow execution already completed",
                        ));
                    }
                    if let Some(parent) = &input.parent_execution_info
                        && input.child_workflow_only
                    {
                        let parent = parent.execution.as_ref().map_or("", |e| &e.workflow_id);
                        if state.execution_info().parent_workflow_id != parent {
                            return Err(Error::internal(format!(
                                "Current workflow {workflow_id} is not a child of parent {parent}."
                            )));
                        }
                    }
                    let run_id = Uuid::new_v4().to_string();
                    let next = self.new_run(&shard, &namespace, &input, &run_id, None)?;
                    self.replace_run(&shard, lease, next).await?;
                    break started(run_id);
                }
            }
            previous = Some((current.run_id.clone(), current.last_write_version));
        };
        pointer.release()?;
        if response.started
            && keys::ENABLE_VERSION_REACTIVATION_SIGNALS
                .get(&self.dynamic)
                .get()
            && let Some((id, revision)) = reactivation
            && let Some(versions) = &self.reset_versions
        {
            versions.reactivate(namespace.id(), namespace.name(), id, revision);
        }
        response.clock = Some(shard.new_vector_clock()?);
        Ok(response)
    }
}

fn exceeds(size: usize, limit: i64) -> bool {
    i64::try_from(size).unwrap_or(i64::MAX) > limit
}
