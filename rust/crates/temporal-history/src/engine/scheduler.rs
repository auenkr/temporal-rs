//! Scheduler ID reservations and conflicts at the V1 to CHASM migration boundary.
use super::*;
use crate::tasks::Task;
use temporal_chasm::scheduler::{
    archetype,
    retry::{Attempt, Outcome},
};
use temporal_common::error::ErrorKind;
use temporal_persistence::{
    PersistenceError,
    types::{CreateWorkflowMode, WorkflowKeyRequest},
};
use temporal_proto::temporal::api::workflowservice::v1::{
    self as public, workflow_service_server::WorkflowService,
};
use temporal_proto::temporal::server::api::schedule::v1::BufferedStart;
#[cfg(feature = "eval-scheduler-chain")]
use temporal_proto::temporal::server::api::schedule::v1::CompletedResult;
use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::{
    CreateSentinelRequest, DescribeScheduleResponse, SchedulerMigrationState,
};

// History stdout and stderr share a file. Format the entire marker, including
// its newline, before writing so a shard log cannot split its arguments.
#[cfg(feature = "eval-scheduler-chain")]
pub(super) fn write_marker(mut output: impl std::io::Write, args: std::fmt::Arguments<'_>) {
    let line = format!("{args}\n");
    output.write_all(line.as_bytes()).expect("scheduler marker");
}

#[cfg(feature = "eval-scheduler-chain")]
macro_rules! scheduler_marker {
    ($($arg:tt)*) => {
        write_marker(std::io::stderr(), format_args!($($arg)*))
    };
}

pub(crate) enum SchedulerDispatch {
    Starts(Vec<public::StartWorkflowExecutionRequest>),
    #[cfg(feature = "eval-scheduler-chain")]
    Overlap(temporal_chasm::scheduler::outbound::OverlapRequest),
}

pub(crate) enum Operation<'a> {
    Reserve(&'a CreateSentinelRequest),
    Migrate(&'a SchedulerMigrationState),
    #[cfg(feature = "eval-scheduler-chain")]
    Trigger(&'a str, i32),
    Create(&'a SchedulerMigrationState, &'a str),
    Describe(&'a mut DescribeScheduleResponse),
    Update(temporal_chasm::scheduler::Change<'a>),
    Times(
        &'a public::ListScheduleMatchingTimesRequest,
        &'a mut public::ListScheduleMatchingTimesResponse,
    ),
    Delete,
    Reverse,
}

impl WorkflowApi {
    pub(crate) async fn schedule_reservation(
        &self,
        namespace: &str,
        id: &str,
        op: Operation<'_>,
    ) -> Result<()> {
        validate_namespace(namespace)?;
        if id.is_empty() {
            return Err(Error::invalid_argument("missing schedule ID"));
        }
        let shard = self.shard()?;
        let ns = shard.services().namespaces.by_id(namespace).await?;
        let cluster = shard.current_cluster_name();
        if !ns.is_active_in(&cluster) {
            return Err(ServiceError::namespace_not_active(
                ns.name(),
                &cluster,
                ns.active_cluster_name(),
            )
            .into());
        }
        let pointer = self
            .cache
            .acquire(
                WorkflowKey::new(namespace, id, ""),
                archetype(),
                Priority::High,
            )
            .await?;
        let current = shard
            .get_current_execution(WorkflowKeyRequest {
                namespace_id: namespace.into(),
                workflow_id: id.into(),
                run_id: String::new(),
                archetype_id: archetype(),
                shard_id: shard.shard_id(),
            })
            .await;
        let request_id = match op {
            Operation::Reserve(req) if !req.request_id.is_empty() => {
                format!("schedule-sentinel:{}", req.request_id)
            }
            Operation::Create(_, id) => id.to_owned(),
            _ => uuid::Uuid::new_v4().to_string(),
        };
        let previous = match current {
            Ok(current) => {
                let key = WorkflowKey::new(namespace, id, &current.run_id);
                let mut lease = self.any_run(&shard, &key, archetype()).await?;
                let state = lease.state().expect("loaded scheduler");
                let (sentinel, closed) = state.scheduler_flags()?;
                let running = state.is_running();
                if let Operation::Times(query, response) = op {
                    if sentinel {
                        return Err(Error::not_found(format!(
                            "scheduler not found for ID: {id}"
                        )));
                    }
                    if closed {
                        return Err(ServiceError::failed_precondition("schedule closed").into());
                    }
                    response.start_time =
                        temporal_chasm::scheduler::matching_times(&state.scheduler_root()?, query)?;
                    lease.release()?;
                    return pointer.release();
                }
                if let Operation::Update(request) = op {
                    if sentinel
                        && matches!(request, temporal_chasm::scheduler::Change::Patch { .. })
                    {
                        return Err(Error::unavailable(
                            "schedule is a sentinel; please retry after sentinel expires",
                        ));
                    }
                    if sentinel {
                        return Err(Error::not_found(format!(
                            "scheduler not found for ID: {id}"
                        )));
                    }
                    super::child::require_active(state, shard.as_ref())?;
                    if state.update_schedule(request, &shard.services().metrics)? {
                        lease
                            .persist(
                                shard.as_ref(),
                                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                                TransactionPolicy::Active,
                                None,
                                WriteEffects::default(),
                            )
                            .await?
                            .release()?;
                    } else {
                        lease.release()?;
                    }
                    return pointer.release();
                }
                if let Operation::Reverse = op {
                    if sentinel {
                        return Err(Error::unavailable(
                            "schedule is a sentinel; please retry after sentinel expires",
                        ));
                    }
                    if closed {
                        return Err(ServiceError::failed_precondition("schedule closed").into());
                    }
                    super::child::require_active(state, shard.as_ref())?;
                    if state.begin_reverse_migration(&shard.services().metrics)? {
                        lease
                            .persist(
                                shard.as_ref(),
                                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                                TransactionPolicy::Active,
                                None,
                                WriteEffects::default(),
                            )
                            .await?
                            .release()?;
                    } else {
                        lease.release()?;
                    }
                    return pointer.release();
                }
                #[cfg(feature = "eval-scheduler-chain")]
                if let Operation::Trigger(request_id, policy) = op {
                    if !running || sentinel {
                        return Err(Error::not_found(format!(
                            "scheduler not found for ID: {id}"
                        )));
                    }
                    super::child::require_active(state, shard.as_ref())?;
                    let before =
                        super::scheduler_grant::permit::Before::load(state, shard.as_ref())?;
                    if state.trigger_schedule(request_id, policy, &shard.services().metrics)? {
                        if let Some(before) = before {
                            before.compare(state)?.witness().await?;
                        }
                        lease
                            .persist(
                                shard.as_ref(),
                                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                                TransactionPolicy::Active,
                                None,
                                WriteEffects::default(),
                            )
                            .await?
                            .release()?;
                    } else {
                        lease.release()?;
                    }
                    return pointer.release();
                }
                if let Operation::Delete = op {
                    if closed {
                        return Err(ServiceError::failed_precondition("schedule closed").into());
                    }
                    if sentinel || !running {
                        return Err(Error::not_found(format!(
                            "scheduler not found for ID: {id}"
                        )));
                    }
                    super::child::require_active(state, shard.as_ref())?;
                    state.close_schedule(&shard.services().metrics)?;
                    lease
                        .persist(
                            shard.as_ref(),
                            Write::Update(UpdateWorkflowMode::UpdateCurrent),
                            TransactionPolicy::Active,
                            None,
                            WriteEffects::default(),
                        )
                        .await?
                        .release()?;
                    return pointer.release();
                }
                let repeated = state.has_request_id(&request_id);
                if let Operation::Describe(response) = op {
                    if closed && !sentinel {
                        return Err(ServiceError::failed_precondition("schedule closed").into());
                    }
                    if sentinel || !running {
                        return Err(Error::not_found(format!(
                            "scheduler not found for ID: {id}"
                        )));
                    }
                    state.describe_schedule(response, &shard.services().metrics)?;
                    lease.release()?;
                    return pointer.release();
                }
                if running || repeated {
                    lease.release()?;
                    pointer.release()?;
                    return match op {
                        Operation::Create(..) if repeated && !sentinel => Ok(()),
                        Operation::Reserve(_) if sentinel || repeated => Ok(()),
                        Operation::Migrate(_) if sentinel => Err(Error::unavailable(
                            "schedule is a sentinel; please retry after sentinel expires",
                        )),
                        _ => Err(ServiceError::already_exists(format!(
                            "schedule {id:?} is already registered"
                        ))
                        .into()),
                    };
                }
                let version = state.last_write_version()?;
                lease.release()?;
                Some((current.run_id, version))
            }
            Err(Error::Persistence(PersistenceError::NotFound(_))) => None,
            Err(e) => return Err(e),
        };
        let run_id = uuid::Uuid::new_v4().to_string();
        let mut state = MutableState::new(
            shard.clone(),
            (self.settings)(namespace),
            ns,
            id,
            &run_id,
            shard.now(),
        );
        match op {
            Operation::Reserve(req) => {
                state.reserve_schedule(req, &request_id, &shard.services().metrics)?
            }
            Operation::Migrate(input) => {
                state.initialize_schedule(input, None, &shard.services().metrics)?
            }
            Operation::Create(input, request_id) => {
                state.initialize_schedule(input, Some(request_id), &shard.services().metrics)?
            }
            #[cfg(feature = "eval-scheduler-chain")]
            Operation::Trigger(..) => {
                return Err(Error::not_found(format!(
                    "scheduler not found for ID: {id}"
                )));
            }
            Operation::Describe(_)
            | Operation::Delete
            | Operation::Reverse
            | Operation::Times(..)
            | Operation::Update(_) => {
                return Err(Error::not_found(format!(
                    "scheduler not found for ID: {id}"
                )));
            }
        }
        let mut lease = self
            .cache
            .acquire(state.workflow_key(), archetype(), Priority::High)
            .await?;
        lease.install(state)?;
        let mode = if previous.is_some() {
            CreateWorkflowMode::UpdateCurrent
        } else {
            CreateWorkflowMode::BrandNew
        };
        let (previous_run_id, previous_last_write_version) = previous.unwrap_or_default();
        let write = Write::Create {
            mode,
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
            .release()?;
        pointer.release()
    }

    pub(super) async fn process_scheduler_timer(&self, task: &Task) -> Result<()> {
        let shard = self.shard()?;
        if task.workflow_key.run_id.is_empty() {
            return Err(Error::invalid_argument("scheduler timer requires a run ID"));
        }
        // The settings of the run are looked up by the name of a cached namespace.
        let namespaces = &shard.services().namespaces;
        namespaces.by_id(&task.workflow_key.namespace_id).await?;
        let mut lease = self
            .any_run(&shard, &task.workflow_key, archetype())
            .await?;
        let state = lease.state().expect("loaded scheduler");
        super::child::require_active(state, shard.as_ref())?;
        #[cfg(feature = "eval-scheduler-chain")]
        if let Ok(invoker) = state.scheduler_invoker_state()
            && invoker
                .buffered_starts
                .iter()
                .any(|b| !b.run_id.is_empty() && b.completed.is_none() && b.has_callback)
            && invoker
                .buffered_starts
                .iter()
                .any(|b| b.run_id.is_empty() && b.attempt == -1 && b.completed.is_none())
        {
            let idle = matches!(
                state.resolve_scheduler_transfer(&shard.services().metrics),
                Ok(None)
            );
            scheduler_marker!(
                "scheduler shadow waiting {idle} {}",
                task.workflow_key.run_id
            );
        }
        #[cfg(feature = "eval-scheduler-chain")]
        let before = super::scheduler_grant::permit::Before::load(state, shard.as_ref())?;
        if !state.process_scheduler_timer(task.visibility_time, &shard.services().metrics)? {
            return lease.release();
        }
        #[cfg(feature = "eval-scheduler-chain")]
        if let Some(before) = before {
            before.compare(state)?.witness().await?;
        }
        lease
            .persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()
    }
}

impl WorkflowApi {
    /// Runs the start RPCs outside the scheduler lease, at the same time as in Go, and records
    /// all outcomes together. That rebuilds the requests from the exact persisted run.
    async fn start_scheduled_workflows(
        &self,
        shard: &Arc<dyn ShardContext>,
        task: &Task,
        attempts: Vec<(Attempt, public::StartWorkflowExecutionRequest)>,
        frontend: &dyn WorkflowService,
    ) -> Result<()> {
        shard.assert_ownership().await?;
        let calls: Vec<_> = attempts
            .into_iter()
            .map(|(attempt, request)| {
                Self::start_scheduled_workflow(shard, attempt, request, frontend)
            })
            .collect();
        let mut abandoned = None;
        let mut outcomes = Vec::new();
        for outcome in futures_util::future::join_all(calls).await {
            match outcome {
                Ok(outcome) => outcomes.push(outcome),
                Err(err) => abandoned = Some(err),
            }
        }
        shard.assert_ownership().await?;
        let mut lease = self.any_run(shard, &task.workflow_key, archetype()).await?;
        let state = lease.state().expect("loaded scheduler");
        super::child::require_active(state, shard.as_ref())?;
        if state.is_running()
            && state.record_scheduler_outcomes(outcomes, &shard.services().metrics)?
        {
            lease
                .persist(
                    shard.as_ref(),
                    Write::Update(UpdateWorkflowMode::UpdateCurrent),
                    TransactionPolicy::Active,
                    None,
                    WriteEffects::default(),
                )
                .await?
                .release()?;
        } else {
            lease.release()?;
        }
        abandoned.map_or(Ok(()), |err| Err(err.into()))
    }

    async fn send_scheduler_start(
        shard: &Arc<dyn ShardContext>,
        request: &public::StartWorkflowExecutionRequest,
        frontend: &dyn WorkflowService,
    ) -> Result<BufferedStart, ServiceError> {
        let response = frontend
            .start_workflow_execution(tonic::Request::new(request.clone()))
            .await
            .map_err(ServiceError::from)?;
        #[cfg(feature = "eval-scheduler-chain")]
        if request.workflow_id.starts_with("chain-reverse-retry-")
            && std::env::var("EVALS_LOSE_START_RESPONSE").as_deref() == Ok("1")
        {
            scheduler_marker!(
                "scheduler lost start response {} {}",
                request.request_id,
                response.get_ref().run_id
            );
            return Err(ServiceError::unavailable("injected lost start response"));
        }
        Ok(BufferedStart {
            request_id: request.request_id.clone(),
            workflow_id: request.workflow_id.clone(),
            run_id: response.into_inner().run_id,
            start_time: Some(temporal_common::timestamp::to_proto_timestamp(shard.now())),
            ..Default::default()
        })
    }

    async fn start_scheduled_workflow(
        shard: &Arc<dyn ShardContext>,
        attempt: Attempt,
        request: public::StartWorkflowExecutionRequest,
        frontend: &dyn WorkflowService,
    ) -> Result<Outcome, ServiceError> {
        let result = if attempt.exhausted() {
            Err(None)
        } else {
            match Self::send_scheduler_start(shard, &request, frontend).await {
                Ok(run) => Ok(run),
                // The call was abandoned here, which says nothing about the start.
                Err(err) if matches!(err.kind(), ErrorKind::Cancelled) => return Err(err),
                Err(err) => Err(attempt.retry_at(&err)),
            }
        };
        Ok(Outcome {
            request,
            attempt: attempt.number,
            result,
        })
    }

    pub async fn process_scheduler_outbound(
        &self,
        task: &Task,
        frontend: Option<&dyn WorkflowService>,
        #[cfg(feature = "eval-scheduler-chain")] history: Option<
            &dyn temporal_client::HistoryClient,
        >,
    ) -> Result<()> {
        let crate::tasks::TaskKind::Chasm(c) = &task.kind else {
            return Err(Error::NotPorted("scheduler task"));
        };
        if task.workflow_key.run_id.is_empty() || c.info.archetype_id != archetype() {
            return Err(Error::invalid_argument("missing scheduler run"));
        }
        let shard = self.shard()?;
        let mut lease = self
            .any_run(&shard, &task.workflow_key, archetype())
            .await?;
        let state = lease.state().expect("loaded scheduler");
        super::child::require_active(state, shard.as_ref())?;
        let dispatch = state.scheduler_dispatch(c, &shard.services().metrics)?;
        #[cfg(feature = "eval-scheduler-chain")]
        if matches!(&dispatch, SchedulerDispatch::Starts(starts) if starts.is_empty())
            && std::env::var("EVALS_SCHEDULER_QUEUE").is_ok_and(|probe| {
                probe.strip_prefix("replay:") == Some(task.workflow_key.run_id.as_str())
            })
        {
            scheduler_marker!(
                "scheduler queue empty {} {}",
                task.workflow_key.run_id,
                task.task_id
            );
        }
        #[cfg(not(feature = "eval-scheduler-chain"))]
        let SchedulerDispatch::Starts(pending) = dispatch;
        #[cfg(feature = "eval-scheduler-chain")]
        let mut pending = match dispatch {
            SchedulerDispatch::Starts(starts) => starts,
            SchedulerDispatch::Overlap(request) => {
                use temporal_chasm::scheduler::outbound::OverlapRequest;
                lease.release()?;
                let history =
                    history.ok_or(Error::NotPorted("scheduler overlap requires History"))?;
                shard.assert_ownership().await?;
                let namespace_id = task.workflow_key.namespace_id.clone();
                match &request {
                    OverlapRequest::Cancel(cancel) => {
                        history
                            .request_cancel_workflow_execution(tonic::Request::new(
                                api::RequestCancelWorkflowExecutionRequest {
                                    namespace_id,
                                    cancel_request: Some(cancel.clone()),
                                    ..Default::default()
                                },
                            ))
                            .await
                            .map_err(ServiceError::from)?;
                    }
                    OverlapRequest::Terminate(terminate) => {
                        history
                            .terminate_workflow_execution(tonic::Request::new(
                                api::TerminateWorkflowExecutionRequest {
                                    namespace_id,
                                    terminate_request: Some(terminate.clone()),
                                    ..Default::default()
                                },
                            ))
                            .await
                            .map_err(ServiceError::from)?;
                    }
                }
                shard.assert_ownership().await?;
                let mut lease = self
                    .any_run(&shard, &task.workflow_key, archetype())
                    .await?;
                let state = lease.state().expect("loaded scheduler");
                super::child::require_active(state, shard.as_ref())?;
                if !state.acknowledge_scheduler_overlap(&request, &shard.services().metrics)? {
                    return lease.release();
                }
                return lease
                    .persist(
                        shard.as_ref(),
                        Write::Update(UpdateWorkflowMode::UpdateCurrent),
                        TransactionPolicy::Active,
                        None,
                        WriteEffects::default(),
                    )
                    .await?
                    .release();
            }
        };
        #[cfg(feature = "eval-scheduler-chain")]
        if let Some(tracked) = pending.pop_if(|r| !r.completion_callbacks.is_empty()) {
            #[cfg(feature = "eval-scheduler-chain")]
            if c.destination.is_empty() {
                let owner = &task.workflow_key;
                let matched = state
                    .resolve_scheduler_transfer(&shard.services().metrics)
                    .is_ok_and(|resolved| {
                        resolved.is_some_and(|p| {
                            state.scheduler_invoker_state().is_ok_and(|invoker| {
                                p.check_controls(owner, c, &tracked, (*invoker).clone())
                            })
                        })
                    });
                scheduler_marker!("scheduler shadow transfer {matched} {}", tracked.request_id);
                if matched && let Some(version) = c.info.task_versioned_transition {
                    scheduler_marker!(
                        "scheduler resolved {} {} {} {} {} {}",
                        tracked.request_id,
                        owner.run_id,
                        task.task_id,
                        version.namespace_failover_version,
                        version.transition_count,
                        c.info.task_versioned_transition_offset
                    );
                }
            }
            #[cfg(feature = "eval-scheduler-chain")]
            let retry = (c.destination.is_empty()
                && task
                    .workflow_key
                    .workflow_id
                    .starts_with("chain-reverse-retry-"))
            .then(|| state.scheduler_attempt(&tracked.request_id))
            .transpose()?;
            lease.release()?;
            return self
                .dispatch_tracked_start(&shard, task, c, tracked, frontend, retry)
                .await;
        }
        let attempts = pending
            .into_iter()
            .map(|request| Ok((state.scheduler_attempt(&request.request_id)?, request)))
            .collect::<Result<Vec<_>>>()?;
        lease.release()?;
        if attempts.is_empty() {
            return Ok(());
        }
        let frontend = frontend.ok_or(Error::NotPorted("scheduler transfer requires Frontend"))?;
        self.start_scheduled_workflows(&shard, task, attempts, frontend)
            .await
    }

    // Rebuild from storage after dropping the queue lease. This is a source
    // check only. The snapshot cannot authorize a later target-shard write.
    #[cfg(feature = "eval-scheduler-chain")]
    async fn persisted_scheduler_start(
        &self,
        shard: &Arc<dyn ShardContext>,
        key: &WorkflowKey,
        queued: &crate::tasks::Chasm,
        request: &public::StartWorkflowExecutionRequest,
        attempt: i64,
    ) -> Result<(
        i64,
        Option<public::StartWorkflowExecutionRequest>,
        Option<CompletedResult>,
    )> {
        let mut lookup = WorkflowKeyRequest {
            namespace_id: key.namespace_id.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
            archetype_id: archetype(),
            shard_id: shard.shard_id(),
        };
        let namespace = shard.services().namespaces.by_id(&key.namespace_id).await?;
        let record = shard.get_workflow_execution(lookup.clone()).await?;
        let version = record.db_record_version;
        let mut state = MutableState::from_record(
            shard.clone(),
            (self.settings)(&key.namespace_id),
            namespace,
            record.state,
            version,
        )?;
        super::child::require_active(&state, shard.as_ref())?;
        // A result can be stored before the run ID is known.
        let completed = state
            .scheduler_invoker_state()?
            .buffered_starts
            .iter()
            .find(|start| start.request_id == request.request_id)
            .and_then(|start| start.completed);
        let bound = state
            .resolve_scheduler_transfer(&shard.services().metrics)?
            .and_then(|transfer| transfer.bind(key, queued, request));
        lookup.run_id.clear();
        let current = shard.get_current_execution(lookup).await?;
        shard.assert_ownership().await?;
        if current.run_id != key.run_id
            || (bound.is_some() && state.scheduler_attempt(&request.request_id)?.number != attempt)
        {
            return Ok((version, None, completed));
        }
        Ok((version, bound, completed))
    }

    // An earlier owner may have created this target and lost the response. Its
    // attempt number cannot rule that out, so only history decides. Without a
    // match nothing is created or recorded and the start stays pending.
    #[cfg(feature = "eval-scheduler-chain")]
    async fn reconcile_scheduler_start(
        &self,
        shard: &Arc<dyn ShardContext>,
        key: &WorkflowKey,
        queued: &crate::tasks::Chasm,
        transfer: i64,
        request: &public::StartWorkflowExecutionRequest,
        attempt: i64,
    ) -> Result<(BufferedStart, super::scheduler_grant::Proof)> {
        use super::scheduler_grant::{handoff, reconcile, reject_unmatched};
        if !temporal_chasm::scheduler::isolated_target(request) {
            return Err(Error::NotPorted("tracked start outside scheduler fixture"));
        }
        let range = shard.range_id();
        let (version, bound, completed) = self
            .persisted_scheduler_start(shard, key, queued, request, attempt)
            .await?;
        let mut bound =
            bound.ok_or_else(|| Error::unavailable("scheduler transfer no longer bound"))?;
        // Frontend stores the normal queue kind.
        bound
            .task_queue
            .as_mut()
            .ok_or_else(|| Error::invalid_argument("missing scheduler queue"))?
            .kind = temporal_proto::temporal::api::enums::v1::TaskQueueKind::Normal as i32;
        // Opt-in. Without it a refusal leaves no record.
        let source = handoff::enabled().then(|| handoff::Source {
            shard: shard.as_ref(),
            key,
            range,
            version,
            generation: handoff::generation(queued, transfer),
            request: &bound,
            completed: completed.as_ref(),
        });
        let result = match reconcile(shard.as_ref(), &key.namespace_id, &bound).await {
            Ok(proof) if source.is_some() && !proof.agrees(completed.as_ref()) => Err(
                Error::unavailable("scheduler result disagrees with target history"),
            ),
            result => result,
        };
        let proof = match result {
            Ok(proof) => {
                let cases =
                    reject_unmatched(shard.as_ref(), &key.namespace_id, &bound, true).await?;
                if let Some(source) = &source {
                    source.prove(&proof.run_id).await?;
                }
                scheduler_marker!(
                    "scheduler reconcile proven {} {} {} {cases}",
                    request.request_id,
                    proof.run_id,
                    if proof.completion.is_some() {
                        "closed"
                    } else {
                        "open"
                    }
                );
                proof
            }
            Err(err) => {
                let reason = match &err {
                    Error::Persistence(PersistenceError::NotFound(_)) => "missing",
                    Error::Service(err)
                        if err.to_string().contains("unmatched scheduler target") =>
                    {
                        "unmatched"
                    }
                    _ => "unproven",
                };
                scheduler_marker!(
                    "scheduler reconcile refused {} {reason} {attempt}",
                    request.request_id
                );
                let evidence = match &source {
                    Some(source) => source.refuse(reason).await?,
                    None => None,
                };
                evidence.ok_or_else(|| {
                    Error::unavailable(format!("scheduler target is {reason}: {err}"))
                })?
            }
        };
        let started = BufferedStart {
            request_id: request.request_id.clone(),
            workflow_id: request.workflow_id.clone(),
            run_id: proof.run_id.clone(),
            start_time: Some(temporal_common::timestamp::to_proto_timestamp(shard.now())),
            ..Default::default()
        };
        Ok((started, proof))
    }

    // Sends a start only with a permit that shows it was never sent. Anything
    // else is left to history, and stays pending if history cannot prove it.
    // None means that the start was dropped.
    #[cfg(feature = "eval-scheduler-chain")]
    async fn send_permitted_start(
        &self,
        shard: &Arc<dyn ShardContext>,
        key: &WorkflowKey,
        queued: &crate::tasks::Chasm,
        transfer: i64,
        request: &public::StartWorkflowExecutionRequest,
        frontend: &dyn WorkflowService,
    ) -> Result<Option<(BufferedStart, Option<super::scheduler_grant::Proof>)>> {
        use super::scheduler_grant::{handoff, permit};
        if !temporal_chasm::scheduler::isolated_target(request) {
            return Err(Error::NotPorted("tracked start outside scheduler fixture"));
        }
        let range = shard.range_id();
        // A later attempt would mean that an owner has already sent it.
        let (version, bound, _) = self
            .persisted_scheduler_start(shard, key, queued, request, 1)
            .await?;
        let bound =
            bound.ok_or_else(|| Error::unavailable("scheduler transfer no longer bound"))?;
        let source = permit::Source {
            shard: shard.shard_id(),
            key,
            range,
            version,
            generation: handoff::generation(queued, transfer),
            request: &bound,
        };
        let call = match source.issue().await? {
            permit::Decision::Send | permit::Decision::RetryConflict => true,
            permit::Decision::Drop => false,
            permit::Decision::Refuse(reason) if !handoff::enabled() => {
                return Err(Error::unavailable(format!(
                    "scheduler start may have been sent: {reason}"
                )));
            }
            // With the durable record, a refused start can be resolved too.
            permit::Decision::Reconcile | permit::Decision::Refuse(_) => {
                let (started, proof) = self
                    .reconcile_scheduler_start(shard, key, queued, transfer, request, 1)
                    .await?;
                return Ok(Some((started, Some(proof))));
            }
        };
        if call {
            if permit::lost_before_call(key) {
                Self::block_scheduler_dispatch(request)?;
            }
            shard.assert_ownership().await?;
            let err = match Self::send_scheduler_start(shard, &bound, frontend).await {
                Ok(started) => return Ok(Some((started, None))),
                Err(err) => err,
            };
            // Only this answer proves that the call created nothing. After any
            // other error the start is ambiguous, and the permit is gone.
            if !matches!(err.kind(), ErrorKind::WorkflowExecutionAlreadyStarted(other)
                if !other.start_request_id.is_empty()
                    && other.start_request_id != request.request_id)
            {
                return Err(Error::unavailable(err.to_string()));
            }
            permit::settle(key, &request.request_id, None, false).await?;
        }
        shard.assert_ownership().await?;
        let mut lease = self.any_run(shard, key, archetype()).await?;
        let state = lease.state().expect("loaded scheduler");
        super::child::require_active(state, shard.as_ref())?;
        let metrics = &shard.services().metrics;
        let before = permit::Before::load(state, shard.as_ref())?;
        let version = state.update_condition().1;
        let dropped = Outcome {
            request: request.clone(),
            attempt: 1,
            result: Err(None),
        };
        if state.scheduler_requests(queued, metrics)?.as_slice() != std::slice::from_ref(request)
            || !state.record_scheduler_outcomes(vec![dropped], metrics)?
        {
            lease.release()?;
            return Err(Error::unavailable("scheduler request changed"));
        }
        if let Some(before) = before {
            before.compare(state)?.witness().await?;
        }
        permit::break_commit(key, shard.shard_id(), version, "drop").await?;
        lease
            .persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()?;
        scheduler_marker!(
            "scheduler permit dropped {} occupied {range}",
            request.request_id
        );
        Ok(None)
    }

    #[cfg(feature = "eval-scheduler-chain")]
    fn block_scheduler_dispatch(request: &public::StartWorkflowExecutionRequest) -> Result<()> {
        if std::env::var("EVALS_BLOCK_SCHEDULER_DISPATCH").as_deref() != Ok("1") {
            return Ok(());
        }
        scheduler_marker!(
            "scheduler blocked dispatch {} {}",
            request.request_id,
            request.workflow_id
        );
        Err(Error::unavailable("injected scheduler dispatch barrier"))
    }

    /// Whether a planned handoff of this schedule to Go is safe, as the run,
    /// range and record version it was checked at. The caller has to compare
    /// them again after this process has stopped.
    #[cfg(feature = "eval-scheduler-chain")]
    pub(crate) async fn scheduler_handoff(
        &self,
        namespace: &str,
        id: &str,
    ) -> Result<std::result::Result<String, String>> {
        use super::scheduler_grant::{RECONCILE_PREFIX, handoff, permit};
        validate_namespace(namespace)?;
        if !id.starts_with(RECONCILE_PREFIX)
            && !permit::required(&WorkflowKey::new(namespace, id, ""))
        {
            return Err(Error::invalid_argument("unexpected scheduler handoff"));
        }
        let shard = self.shard()?;
        shard.assert_ownership().await?;
        let range = shard.range_id();
        let mut lookup = WorkflowKeyRequest {
            namespace_id: namespace.into(),
            workflow_id: id.into(),
            run_id: String::new(),
            archetype_id: archetype(),
            shard_id: shard.shard_id(),
        };
        lookup.run_id = shard.get_current_execution(lookup.clone()).await?.run_id;
        let key = WorkflowKey::new(namespace, id, &lookup.run_id);
        let entry = shard.services().namespaces.by_id(namespace).await?;
        let record = shard.get_workflow_execution(lookup).await?;
        let version = record.db_record_version;
        let state = MutableState::from_record(
            shard.clone(),
            (self.settings)(namespace),
            entry,
            record.state,
            version,
        )?;
        super::child::require_active(&state, shard.as_ref())?;
        let starts = &state.scheduler_invoker_state()?.buffered_starts;
        let blocked = handoff::blocked(&key, shard.shard_id(), range, version, starts).await?;
        shard.assert_ownership().await?;
        Ok(match blocked {
            Some(reason) => Err(reason),
            None => Ok(format!("{} {range} {version}", key.run_id)),
        })
    }

    #[cfg(feature = "eval-scheduler-chain")]
    async fn dispatch_tracked_start(
        &self,
        shard: &Arc<dyn ShardContext>,
        task: &Task,
        c: &crate::tasks::Chasm,
        request: public::StartWorkflowExecutionRequest,
        frontend: Option<&dyn WorkflowService>,
        retry: Option<Attempt>,
    ) -> Result<()> {
        use temporal_chasm::component_ref::{ComponentRef, ExecutionKey};
        use temporal_chasm::scheduler::{dispatch, isolated_target, outbound::DESTINATION};
        let key = &task.workflow_key;
        let root = ComponentRef::root(
            ExecutionKey {
                namespace_id: key.namespace_id.clone(),
                business_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
            },
            archetype(),
        );
        let expected =
            temporal_chasm::nexus::generate_callback(root.serialize(), &request.request_id, true);
        if request.request_id.is_empty() || request.completion_callbacks.as_slice() != [expected] {
            return Err(Error::invalid_argument(
                "scheduler callback does not match owning task",
            ));
        }
        if !super::scheduler_grant::permit::lost_before_call(key) {
            Self::block_scheduler_dispatch(&request)?;
        }
        // The lease is released across the RPC. Check the current owner on
        // each side, retaining the range-conditional write as the final fence.
        shard.assert_ownership().await?;
        let mut proof = None;
        let reconciling = retry.filter(|_| {
            key.workflow_id
                .starts_with(super::scheduler_grant::RECONCILE_PREFIX)
        });
        let result = if let Some(attempt) = reconciling {
            let (started, proven) = self
                .reconcile_scheduler_start(shard, key, c, task.task_id, &request, attempt.number)
                .await?;
            proof = Some(proven);
            started
        } else if super::scheduler_grant::permit::required(key) {
            if !c.destination.is_empty() {
                return Err(Error::NotPorted(
                    "permitted start outside the transfer queue",
                ));
            }
            let frontend =
                frontend.ok_or(Error::NotPorted("scheduler transfer requires Frontend"))?;
            let Some((started, proven)) = self
                .send_permitted_start(shard, key, c, task.task_id, &request, frontend)
                .await?
            else {
                return Ok(());
            };
            if started.run_id.is_empty() {
                return Err(Error::unavailable("empty scheduler start run"));
            }
            if proven.is_none() {
                scheduler_marker!(
                    "scheduler configured Frontend start {} {}",
                    started.request_id,
                    started.run_id
                );
            }
            proof = proven;
            started
        } else if c.destination.is_empty() {
            let frontend =
                frontend.ok_or(Error::NotPorted("scheduler transfer requires Frontend"))?;
            if !isolated_target(&request) {
                return Err(Error::NotPorted("tracked start outside scheduler fixture"));
            }
            let started = if let Some(attempt) = retry {
                let number = attempt.number;
                let source_range = shard.range_id();
                let (version, bound, _) = self
                    .persisted_scheduler_start(shard, key, c, &request, number)
                    .await?;
                let Some(mut bound) = bound else {
                    return Err(Error::unavailable("scheduler transfer no longer bound"));
                };
                if key.workflow_id.starts_with(super::scheduler_grant::PREFIX) && number == 2 {
                    let existing = if super::scheduler_grant::adopting() {
                        bound
                            .task_queue
                            .as_mut()
                            .ok_or_else(|| Error::invalid_argument("missing scheduler queue"))?
                            .kind =
                            temporal_proto::temporal::api::enums::v1::TaskQueueKind::Normal as i32;
                        let cases = super::scheduler_grant::reject_unmatched(
                            shard.as_ref(),
                            &key.namespace_id,
                            &bound,
                            false,
                        )
                        .await?;
                        let run = super::scheduler_grant::adopt(
                            shard.as_ref(),
                            &key.namespace_id,
                            &mut bound,
                        )
                        .await?;
                        scheduler_marker!(
                            "scheduler adoption checked {} {} {}",
                            bound.request_id,
                            run,
                            cases
                        );
                        Some(run)
                    } else {
                        None
                    };
                    if super::scheduler_grant::recovering() {
                        // The old claim alone must not permit creation. A stale
                        // transfer must also fail to rearm it.
                        let probe = tonic::Request::new(bound.clone());
                        match frontend.start_workflow_execution(probe).await {
                            Err(err)
                                if err.code() == tonic::Code::InvalidArgument
                                    && err.message() == "inactive scheduler claim" => {}
                            Err(err) => return Err(Error::unavailable(err.to_string())),
                            Ok(_) => return Err(Error::internal("inactive claim accepted")),
                        }
                        for (snapshot, transfer) in [
                            (version, task.task_id.saturating_sub(1)),
                            (
                                super::scheduler_grant::stale_source_version().await?,
                                task.task_id,
                            ),
                        ] {
                            if self
                                .issue_scheduler_grant(
                                    key,
                                    bound.clone(),
                                    (snapshot, source_range),
                                    transfer,
                                    c,
                                    existing.as_deref(),
                                )
                                .await
                                .is_ok()
                            {
                                return Err(Error::internal("stale scheduler transfer accepted"));
                            }
                        }
                        scheduler_marker!(
                            "scheduler recovery fenced {} {}",
                            bound.request_id,
                            task.task_id
                        );
                    }
                    self.issue_scheduler_grant(
                        key,
                        bound.clone(),
                        (version, source_range),
                        task.task_id,
                        c,
                        existing.as_deref(),
                    )
                    .await?;
                    let mut altered = bound.clone();
                    altered.input = None;
                    match frontend
                        .start_workflow_execution(tonic::Request::new(altered))
                        .await
                    {
                        Err(err)
                            if err.code() == tonic::Code::InvalidArgument
                                && err.message() == "scheduler grant mismatch" => {}
                        _ => {
                            return Err(Error::internal("scheduler grant negative control failed"));
                        }
                    }
                    if existing.is_some() {
                        // The receiver must refuse creation as well, even
                        // while a live decision exists for the real target.
                        let mut missing = bound.clone();
                        missing.workflow_id.push_str("-missing");
                        let mut replaced = bound.clone();
                        replaced.request_id.push_str("-other");
                        replaced.completion_callbacks =
                            vec![temporal_chasm::nexus::generate_callback(
                                root.serialize(),
                                &replaced.request_id,
                                true,
                            )];
                        for (probe, message) in [
                            (missing, "scheduler grant mismatch"),
                            (replaced, "scheduler registration mismatch"),
                        ] {
                            match frontend
                                .start_workflow_execution(tonic::Request::new(probe))
                                .await
                            {
                                Err(err)
                                    if err.code() == tonic::Code::InvalidArgument
                                        && err.message() == message => {}
                                _ => {
                                    return Err(Error::internal(
                                        "unmatched scheduler target accepted",
                                    ));
                                }
                            }
                        }
                        scheduler_marker!("scheduler adoption refused {} 2", bound.request_id);
                    }
                    if !super::scheduler_grant::recovering() {
                        scheduler_marker!(
                            "scheduler grant rejected altered input {}",
                            bound.request_id
                        );
                    }
                }
                if std::env::var("EVALS_CLAIM_PHASE").as_deref() != Ok("hold") {
                    if super::scheduler_grant::recovering() {
                        scheduler_marker!(
                            "scheduler recovery attempt {} {} {}",
                            request.request_id,
                            number,
                            attempt.time.timestamp_micros()
                        );
                    }
                    scheduler_marker!(
                        "scheduler source bound {} {} {} {}",
                        key.run_id,
                        request.request_id,
                        number,
                        version
                    );
                }
                let mut outcome =
                    Self::start_scheduled_workflow(shard, attempt, bound, frontend).await?;
                // Adoption sends Go's stored callback and queue kind. Record
                // the result against the source request verified above.
                outcome.request = request.clone();
                match outcome.result {
                    Ok(started) => started,
                    Err(_) => {
                        shard.assert_ownership().await?;
                        let mut lease = self.any_run(shard, key, archetype()).await?;
                        let state = lease.state().expect("loaded scheduler");
                        super::child::require_active(state, shard.as_ref())?;
                        let metrics = &shard.services().metrics;
                        if state.scheduler_requests(c, metrics)?.as_slice()
                            != std::slice::from_ref(&request)
                            || !state.record_scheduler_outcomes(vec![outcome], metrics)?
                        {
                            return lease.release();
                        }
                        lease
                            .persist(
                                shard.as_ref(),
                                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                                TransactionPolicy::Active,
                                None,
                                WriteEffects::default(),
                            )
                            .await?
                            .release()?;
                        let (next, stale, _) = self
                            .persisted_scheduler_start(shard, key, c, &request, number)
                            .await?;
                        if next <= version || stale.is_some() {
                            return Err(Error::internal("scheduler source binding survived retry"));
                        }
                        scheduler_marker!(
                            "scheduler source revoked {} {} {} {}",
                            key.run_id,
                            request.request_id,
                            number,
                            next
                        );
                        return Ok(());
                    }
                }
            } else {
                Self::send_scheduler_start(shard, &request, frontend)
                    .await
                    .map_err(|err| Error::unavailable(err.to_string()))?
            };
            if started.run_id.is_empty() {
                return Err(Error::unavailable("empty scheduler start run"));
            }
            eprintln!(
                "scheduler configured Frontend start {} {}",
                started.request_id, started.run_id
            );
            started
        } else {
            dispatch(DESTINATION, &request)
                .await
                .map_err(|err| Error::unavailable(err.to_string()))?
        };
        if let Some(path) = std::env::var_os("EVALS_HOLD_SCHEDULER_REPLY") {
            scheduler_marker!(
                "scheduler held reply {} {} {}",
                result.request_id,
                result.workflow_id,
                result.run_id
            );
            scheduler_marker!(
                "scheduler held range {} {}",
                request.request_id,
                shard.range_id()
            );
            let path = std::path::Path::new(&path);
            tokio::time::timeout(std::time::Duration::from_secs(100), async {
                while !path.exists() {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            })
            .await
            .map_err(|_| Error::unavailable("scheduler acknowledgment barrier timed out"))?;
        }
        if std::env::var("EVALS_DROP_SCHEDULER_REPLY").as_deref() == Ok("1") {
            scheduler_marker!(
                "scheduler dropped reply {} {} {}",
                result.request_id,
                result.workflow_id,
                result.run_id
            );
            return Err(Error::unavailable("injected lost scheduler reply"));
        }
        if let Err(err) = shard.assert_ownership().await {
            if std::env::var_os("EVALS_HOLD_SCHEDULER_REPLY").is_some() {
                scheduler_marker!("scheduler stale rejection {} {}", request.request_id, err);
            }
            return Err(err);
        }
        if super::scheduler_grant::permit::required(key) {
            let run = Some(result.run_id.as_str());
            super::scheduler_grant::permit::settle(key, &request.request_id, run, proof.is_some())
                .await?;
        }
        let mut lease = self.any_run(shard, &task.workflow_key, archetype()).await?;
        let state = lease.state().expect("loaded scheduler");
        super::child::require_active(state, shard.as_ref())?;
        let Some(current) = state
            .scheduler_requests(c, &shard.services().metrics)?
            .pop()
        else {
            return lease.release();
        };
        if current != request {
            return Err(Error::unavailable("scheduler request changed"));
        }
        if let Some(proof) = &proof {
            // The registration has to come from this generation of the
            // schedule, and an early callback has to agree with history.
            if let Some(stored) = &proof.reference.execution_last_update {
                temporal_chasm::transition_history::check_staleness(
                    &state.execution_info().transition_history,
                    stored,
                )
                .map_err(|err| Error::unavailable(err.to_string()))?;
            }
            let invoker = state.scheduler_invoker_state()?;
            let agreed = invoker
                .buffered_starts
                .iter()
                .find(|start| start.request_id == request.request_id)
                .is_some_and(|start| proof.agrees(start.completed.as_ref()));
            if !agreed {
                return Err(Error::unavailable(
                    "scheduler result disagrees with target history",
                ));
            }
        }
        let version = state.update_condition().1;
        state.acknowledge_scheduler_start(result, &shard.services().metrics)?;
        super::scheduler_grant::permit::break_commit(key, shard.shard_id(), version, "record")
            .await?;
        let mut lease = lease
            .persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?;
        if c.destination.is_empty() {
            let state = lease.state().expect("persisted scheduler");
            let retired = state
                .resolve_scheduler_transfer(&shard.services().metrics)
                .is_ok_and(|next| next.is_none_or(|p| p.request_id() != request.request_id));
            scheduler_marker!("scheduler shadow retired {retired} {}", request.request_id);
            // Revalidate the actual physical task under the same lease after
            // commit. Never issue another RPC for this stale delivery.
            let stale = matches!(
                state.scheduler_dispatch(c, &shard.services().metrics),
                Ok(SchedulerDispatch::Starts(starts)) if starts.is_empty()
            );
            scheduler_marker!(
                "scheduler stale transfer {stale} {} {}",
                request.request_id,
                task.task_id
            );
        }
        lease.release()
    }
}

impl WorkflowApi {
    pub fn is_scheduler_reattach(task: &Task) -> bool {
        matches!(&task.kind, crate::tasks::TaskKind::Chasm(c)
            if c.info.archetype_id == archetype() && c.info.path.is_empty()
            && c.destination.is_empty() && !task.workflow_key.run_id.is_empty()
            && c.info.type_id == temporal_chasm::type_id::generate_type_id("scheduler.callbacks"))
    }

    pub async fn check_scheduler_reattach(&self, task: &Task) -> Result<()> {
        let shard = self.shard()?;
        let mut lease = self
            .any_run(&shard, &task.workflow_key, archetype())
            .await?;
        let state = lease.state().expect("loaded scheduler");
        super::child::require_active(state, shard.as_ref())?;
        // Match Go SchedulerCallbacksTaskHandler.Validate on redelivery.
        let invoker = state.scheduler_invoker_state()?;
        if invoker
            .buffered_starts
            .iter()
            .any(|b| !b.has_callback && !b.run_id.is_empty() && b.completed.is_none())
        {
            return Err(Error::NotPorted("scheduler callback reattachment"));
        }
        lease.release()
    }

    pub fn is_schedule_export(task: &Task) -> bool {
        matches!(&task.kind, crate::tasks::TaskKind::Chasm(c)
            if c.info.archetype_id == archetype() && c.info.path.is_empty()
            && c.info.type_id == temporal_chasm::type_id::generate_type_id("scheduler.migrateToWorkflow"))
    }

    pub async fn export_schedule(
        &self,
        task: &Task,
        history: &dyn temporal_client::HistoryClient,
    ) -> Result<()> {
        let crate::tasks::TaskKind::Chasm(c) = &task.kind else {
            return Err(Error::invalid_argument("missing scheduler task"));
        };
        let key = &task.workflow_key;
        if !Self::is_schedule_export(task) || key.run_id.is_empty() {
            return Err(Error::invalid_argument("invalid scheduler export"));
        }
        let shard = self.shard()?;
        let mut lease = self.any_run(&shard, key, archetype()).await?;
        let state = lease.state().expect("loaded scheduler");
        super::child::require_active(state, shard.as_ref())?;
        let pending = state.scheduler_requests(c, &shard.services().metrics)?;
        lease.release()?;
        let Some(request) = pending.into_iter().next() else {
            return Ok(());
        };
        // The same logical task may be redelivered after starting V1 but before
        // closing CHASM. Reuse the source run ID across shard ownership changes.
        let mut start = request.clone();
        start.request_id.clone_from(&key.run_id);
        let req = temporal_validation::start::history_request(
            key.namespace_id.clone(),
            start,
            None,
            None,
            shard.now(),
        );
        shard.assert_ownership().await?;
        if let Err(status) = history
            .start_workflow_execution(tonic::Request::new(req))
            .await
        {
            let err = ServiceError::from(status);
            if !matches!(
                err.kind(),
                temporal_common::error::ErrorKind::WorkflowExecutionAlreadyStarted(_)
            ) {
                return Err(err.into());
            }
        }
        shard.assert_ownership().await?;
        let mut lease = self.any_run(&shard, key, archetype()).await?;
        let state = lease.state().expect("loaded scheduler");
        super::child::require_active(state, shard.as_ref())?;
        let Some(current) = state
            .scheduler_requests(c, &shard.services().metrics)?
            .pop()
        else {
            return lease.release();
        };
        if current != request {
            return Err(Error::unavailable("scheduler export changed"));
        }
        state.finish_reverse_migration(&shard.services().metrics)?;
        lease
            .persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()
    }
}

#[cfg(all(test, feature = "eval-scheduler-chain"))]
#[test]
fn stale_rejection_is_one_log_record() {
    use std::io::Write as _;

    // Model a competing stdout log after every stderr write to the same file.
    #[derive(Default)]
    struct SharedLog(Vec<u8>);
    impl std::io::Write for SharedLog {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.extend_from_slice(bytes);
            self.0.extend_from_slice(b"Shard engine stopped\n");
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let request = String::from("sched-buffer-0eff6e74-77c6-4ed2-a12b-fd29a3a88376");
    let reason = String::from("Failed to lock shard. Previous range ID: 27; new range ID: 28");
    let expected = format!("scheduler stale rejection {request} {reason}\n");
    let mut old = SharedLog::default();
    write!(old, "scheduler stale rejection {request}").unwrap();
    writeln!(old, " {reason}").unwrap();
    assert!(!old.0.starts_with(expected.as_bytes()));
    let mut log = SharedLog::default();
    write_marker(
        &mut log,
        format_args!("scheduler stale rejection {request} {reason}"),
    );
    assert_eq!(
        log.0,
        format!("{expected}Shard engine stopped\n").as_bytes()
    );
}

tokio::task_local! {pub(super) static REGISTRATION: String;}
pub(crate) fn admitted(id: &str) -> bool {
    REGISTRATION
        .try_with(|current| current == id)
        .unwrap_or(false)
}

// Reconstruct from the exact source run before taking the target pointer lock.
// No process-local issuer state travels with a workflow start. The target's
// normal current-execution condition and request ID handle concurrent delivery.
impl WorkflowApi {
    pub(super) async fn scheduler_registration(
        &self,
        input: &api::StartWorkflowExecutionRequest,
    ) -> Result<Option<String>> {
        use prost::Message;
        use temporal_chasm::{component_ref::ComponentRef, scheduler::active};
        use temporal_proto::temporal::{
            api::{
                common::v1::callback::Variant,
                enums::v1::{TaskQueueKind, WorkflowIdConflictPolicy},
            },
            server::{
                api::{
                    enums::v1::WorkflowExecutionState,
                    persistence::v1::chasm_node_metadata::Attributes,
                },
                chasm::lib::scheduler::proto::v1::{
                    InvokerState, LastCompletionResult, SchedulerState,
                },
            },
        };
        let invalid = || Error::invalid_argument("scheduler registration mismatch");
        let Some(r) = input.start_request.as_ref() else {
            return Ok(None);
        };
        let [callback] = r.completion_callbacks.as_slice() else {
            return Ok(None);
        };
        let Some(Variant::Nexus(nexus)) = &callback.variant else {
            return Ok(None);
        };
        if nexus.url != temporal_chasm::nexus::NEXUS_COMPLETION_HANDLER_URL
            || cfg!(feature = "eval-scheduler-start")
        {
            return Ok(None);
        }
        let token = crate::workflow::mutable_state::callbacks::scheduler_token(
            &input.namespace_id,
            &r.request_id,
            &nexus.header,
        )?;
        let reference = ComponentRef::deserialize(&token.component_ref)?;
        let key = &reference.key;
        if key.business_id.is_empty() || uuid::Uuid::parse_str(&key.run_id).is_err() {
            return Err(invalid());
        }
        // The server supplies its shared client bean. Use the local cluster's
        // routed History client, including shard ownership redirects.
        let history = self
            .replication_clients
            .as_ref()
            .ok_or_else(|| Error::unavailable("missing History client"))?
            .history();
        let query = api::DescribeMutableStateRequest {
            namespace_id: key.namespace_id.clone(),
            archetype_id: archetype(),
            execution: Some(WorkflowExecution {
                workflow_id: key.business_id.clone(),
                run_id: key.run_id.clone(),
            }),
            skip_force_reload: false,
        };
        let response = history
            .describe_mutable_state(tonic::Request::new(query))
            .await
            .map_err(ServiceError::from)?
            .into_inner();
        let state = response.database_mutable_state.ok_or_else(invalid)?;
        let execution = state.execution_state.as_ref().ok_or_else(invalid)?;
        let info = state.execution_info.as_ref().ok_or_else(invalid)?;
        if execution.run_id != key.run_id
            || execution.state() != WorkflowExecutionState::Running
            || info.namespace_id != key.namespace_id
            || info.workflow_id != key.business_id
        {
            return Err(invalid());
        }
        let component = |path: &str| match state
            .chasm_nodes
            .get(path)?
            .metadata
            .as_ref()?
            .attributes
            .as_ref()?
        {
            Attributes::ComponentAttributes(a) => Some(a),
            _ => None,
        };
        let root = component("").ok_or_else(invalid)?;
        let inv = component("Invoker").ok_or_else(invalid)?;
        let execute = temporal_chasm::type_id::generate_type_id("scheduler.execute");
        if root.type_id != archetype()
            || inv.type_id != temporal_chasm::type_id::generate_type_id("scheduler.invoker")
            || !inv.side_effect_tasks.iter().any(|t| {
                t.type_id == execute
                    && t.versioned_transition.is_some()
                    && temporal_chasm::live::side_effect_category(t)
                        == temporal_chasm::backend::SideEffectCategory::Transfer
            })
        {
            return Err(invalid());
        }
        let data = |path: &str| {
            state
                .chasm_nodes
                .get(path)
                .and_then(|n| n.data.as_ref())
                .map(|d| &d.data[..])
                .ok_or_else(invalid)
        };
        let scheduler = SchedulerState::decode(data("")?).map_err(|_| invalid())?;
        let invoker = InvokerState::decode(data("Invoker")?).map_err(|_| invalid())?;
        let last =
            LastCompletionResult::decode(data("LastCompletionResult")?).map_err(|_| invalid())?;
        let mut starts = invoker
            .buffered_starts
            .iter()
            .filter(|b| b.request_id == r.request_id);
        let b = starts.next().ok_or_else(invalid)?;
        if starts.next().is_some()
            || !temporal_chasm::scheduler::retry::eligible(&invoker, b)
            || !invoker.cancel_workflows.is_empty()
            || !invoker.terminate_workflows.is_empty()
        {
            return Err(invalid());
        }
        let mut request = active::tracked_request(&scheduler, b, key, Some(&last))?;
        // Go structuredRef includes the execution watermark. Only accept a
        // transition in this source history and reconstruct the full token.
        if let Some(transition) = reference.execution_last_update {
            temporal_chasm::transition_history::check_staleness(
                &info.transition_history,
                &transition,
            )
            .map_err(|_| invalid())?;
            let mut checked = ComponentRef::root(key.clone(), archetype());
            checked.execution_last_update = Some(transition);
            request.completion_callbacks = vec![temporal_chasm::nexus::generate_callback(
                checked.serialize(),
                &b.request_id,
                true,
            )];
        }
        request.set_workflow_id_conflict_policy(WorkflowIdConflictPolicy::Fail);
        request.task_queue.as_mut().ok_or_else(invalid)?.kind = TaskQueueKind::Normal as i32;
        self.prepare_start(&request.namespace.clone(), &mut request)?;
        let expected = api::StartWorkflowExecutionRequest {
            namespace_id: key.namespace_id.clone(),
            continued_failure: request.continued_failure.take(),
            last_completion_result: request.last_completion_result.take(),
            start_request: Some(request),
            attempt: 1,
            first_workflow_task_backoff: Some(Default::default()),
            ..Default::default()
        };
        if &expected != input {
            return Err(invalid());
        }
        Ok(Some(r.request_id.clone()))
    }
}
