//! Scheduler ID reservations and conflicts at the V1 to CHASM migration boundary.
use super::*;
use crate::tasks::Task;
use temporal_chasm::scheduler::archetype;
use temporal_persistence::{
    PersistenceError,
    types::{CreateWorkflowMode, WorkflowKeyRequest},
};
use temporal_proto::temporal::api::workflowservice::v1 as public;
use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::{
    CreateSentinelRequest, DescribeScheduleResponse, SchedulerMigrationState,
};

pub(crate) fn paused_create(
    namespace: &str,
    schedule: &temporal_proto::temporal::api::schedule::v1::Schedule,
) -> bool {
    use temporal_proto::temporal::api::schedule::v1::schedule_action::Action;
    if !cfg!(feature = "eval-paused-create")
        || !namespace
            .strip_prefix("evals-migration-")
            .is_some_and(|suffix| {
                uuid::Uuid::parse_str(suffix)
                    .is_ok_and(|id| !id.is_nil() && id.to_string() == suffix)
            })
        || !temporal_chasm::scheduler::isolated_hourly(schedule)
        || schedule
            .state
            .as_ref()
            .is_none_or(|s| s.remaining_actions != 0)
        || schedule
            .policies
            .as_ref()
            .is_some_and(|p| *p != Default::default())
    {
        return false;
    }
    let Some(Action::StartWorkflow(target)) =
        schedule.action.as_ref().and_then(|a| a.action.as_ref())
    else {
        return false;
    };
    !target.workflow_id.is_empty()
        && target
            .workflow_type
            .as_ref()
            .is_some_and(|t| !t.name.is_empty())
        && target
            .task_queue
            .as_ref()
            .is_some_and(|q| !q.name.is_empty())
        && target.versioning_override.is_none()
}

pub(crate) enum Operation<'a> {
    Reserve(&'a CreateSentinelRequest),
    Migrate(&'a SchedulerMigrationState),
    #[cfg(feature = "eval-scheduler-chain")]
    Trigger(&'a str, i32),
    Create(&'a SchedulerMigrationState, &'a str),
    Describe(&'a mut DescribeScheduleResponse),
    Update(&'a public::UpdateScheduleRequest),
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
        // Do not trust a caller-provided eval namespace name for another ID.
        if let Operation::Create(input, _) = &op
            && let Some(state) = &input.scheduler_state
            && let Some(schedule) = &state.schedule
            && paused_create(&state.namespace, schedule)
            && state.namespace != ns.name()
        {
            return Err(Error::invalid_argument("scheduler namespace mismatch"));
        }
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
                    if state.trigger_schedule(request_id, policy, &shard.services().metrics)? {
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
        let mut lease = self
            .any_run(&shard, &task.workflow_key, archetype())
            .await?;
        let state = lease.state().expect("loaded scheduler");
        super::child::require_active(state, shard.as_ref())?;
        if !state.process_scheduler_timer(task.visibility_time, &shard.services().metrics)? {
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
            .release()
    }
}

impl WorkflowApi {
    /// Run the start RPC outside the scheduler lease. Both reads validate the
    /// logical task and rebuild the request from the exact persisted run.
    pub async fn process_scheduler_outbound(
        &self,
        task: &Task,
        frontend: Option<&dyn temporal_proto::temporal::api::workflowservice::v1::workflow_service_server::WorkflowService>,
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
        let pending = state.scheduler_request(c, &shard.services().metrics)?;
        lease.release()?;
        let Some(request) = pending else {
            return Ok(());
        };
        let result = if request.completion_callbacks.is_empty() {
            use temporal_proto::temporal::server::api::schedule::v1::BufferedStart;
            let frontend =
                frontend.ok_or(Error::NotPorted("scheduler transfer requires Frontend"))?;
            shard.assert_ownership().await?;
            let run = frontend
                .start_workflow_execution(tonic::Request::new(request.clone()))
                .await
                .map_err(ServiceError::from)?
                .into_inner();
            shard.assert_ownership().await?;
            BufferedStart {
                request_id: request.request_id.clone(),
                workflow_id: request.workflow_id.clone(),
                run_id: run.run_id,
                start_time: Some(temporal_common::timestamp::to_proto_timestamp(shard.now())),
                ..Default::default()
            }
        } else {
            #[cfg(not(feature = "eval-scheduler-chain"))]
            return Err(Error::NotPorted("tracked scheduler transfer"));
            #[cfg(feature = "eval-scheduler-chain")]
            {
                use temporal_chasm::scheduler::{dispatch, outbound::DESTINATION};
                if std::env::var("EVALS_BLOCK_SCHEDULER_DISPATCH").as_deref() == Ok("1") {
                    eprintln!(
                        "scheduler blocked dispatch {} {}",
                        request.request_id, request.workflow_id
                    );
                    return Err(Error::unavailable("injected scheduler dispatch barrier"));
                }
                // The lease is released across the RPC. Check the current owner on
                // each side, retaining the range-conditional write as the final fence.
                shard.assert_ownership().await?;
                let result = dispatch(DESTINATION, &request)
                    .await
                    .map_err(|err| Error::unavailable(err.to_string()))?;
                if let Some(path) = std::env::var_os("EVALS_HOLD_SCHEDULER_REPLY") {
                    eprintln!(
                        "scheduler held reply {} {} {}",
                        result.request_id, result.workflow_id, result.run_id
                    );
                    eprintln!(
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
                    .map_err(|_| {
                        Error::unavailable("scheduler acknowledgment barrier timed out")
                    })?;
                }
                if std::env::var("EVALS_DROP_SCHEDULER_REPLY").as_deref() == Ok("1") {
                    eprintln!(
                        "scheduler dropped reply {} {} {}",
                        result.request_id, result.workflow_id, result.run_id
                    );
                    return Err(Error::unavailable("injected lost scheduler reply"));
                }
                if let Err(err) = shard.assert_ownership().await {
                    if std::env::var_os("EVALS_HOLD_SCHEDULER_REPLY").is_some() {
                        eprintln!("scheduler stale rejection {} {}", request.request_id, err);
                    }
                    return Err(err);
                }
                result
            }
        };
        let mut lease = self
            .any_run(&shard, &task.workflow_key, archetype())
            .await?;
        let state = lease.state().expect("loaded scheduler");
        super::child::require_active(state, shard.as_ref())?;
        let Some(current) = state.scheduler_request(c, &shard.services().metrics)? else {
            return lease.release();
        };
        if current != request {
            return Err(Error::unavailable("scheduler request changed"));
        }
        state.acknowledge_scheduler_start(result, &shard.services().metrics)?;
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
        let pending = state.scheduler_request(c, &shard.services().metrics)?;
        lease.release()?;
        let Some(request) = pending else {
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
        let Some(current) = state.scheduler_request(c, &shard.services().metrics)? else {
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

#[cfg(test)]
mod paused_create_tests {
    use super::paused_create;
    use temporal_proto::temporal::api::{
        common::v1::WorkflowType,
        schedule::v1::{
            IntervalSpec, Schedule, ScheduleAction, ScheduleSpec, ScheduleState,
            schedule_action::Action,
        },
        taskqueue::v1::TaskQueue,
        workflow::v1::NewWorkflowExecutionInfo,
    };

    #[test]
    fn paused_create_requires_opt_in_namespace_and_inert_hourly_shape() {
        let ns = "evals-migration-a61785a6-9192-4dfb-a5f6-f551196b8e53";
        let mut schedule = Schedule {
            state: Some(ScheduleState {
                paused: true,
                ..Default::default()
            }),
            spec: Some(ScheduleSpec {
                interval: vec![IntervalSpec {
                    interval: Some(prost_types::Duration {
                        seconds: 3600,
                        nanos: 0,
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            action: Some(ScheduleAction {
                action: Some(Action::StartWorkflow(NewWorkflowExecutionInfo {
                    workflow_id: "target".into(),
                    workflow_type: Some(WorkflowType {
                        name: "waiting".into(),
                    }),
                    task_queue: Some(TaskQueue {
                        name: "unpolled".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
            }),
            ..Default::default()
        };
        assert_eq!(
            paused_create(ns, &schedule),
            cfg!(feature = "eval-paused-create")
        );
        for other in [
            "default",
            "evals-migration-",
            "evals-migration-invalid",
            "evals-migration-00000000-0000-0000-0000-000000000000",
        ] {
            assert!(!paused_create(other, &schedule));
        }
        schedule.state.as_mut().unwrap().paused = false;
        assert!(!paused_create(ns, &schedule));
        schedule.state.as_mut().unwrap().paused = true;
        schedule.state.as_mut().unwrap().limited_actions = true;
        assert!(!paused_create(ns, &schedule));
        schedule.state.as_mut().unwrap().limited_actions = false;
        schedule.spec.as_mut().unwrap().interval[0]
            .interval
            .as_mut()
            .unwrap()
            .seconds = 60;
        assert!(!paused_create(ns, &schedule));
        schedule.spec.as_mut().unwrap().interval[0]
            .interval
            .as_mut()
            .unwrap()
            .seconds = 3600;
        schedule.action = None;
        assert!(!paused_create(ns, &schedule));
    }
}
