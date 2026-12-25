//! Scheduler ID reservations and conflicts at the V1 to CHASM migration boundary.
use super::*;
use crate::tasks::Task;
use temporal_chasm::scheduler::archetype;
use temporal_persistence::{
    PersistenceError,
    types::{CreateWorkflowMode, WorkflowKeyRequest},
};
use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::{
    CreateSentinelRequest, SchedulerMigrationState,
};

pub(crate) enum Operation<'a> {
    Reserve(&'a CreateSentinelRequest),
    Migrate(&'a SchedulerMigrationState),
    #[cfg(feature = "eval-scheduler-chain")]
    Import(&'a str, &'a SchedulerMigrationState),
    Describe,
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
        #[cfg(feature = "eval-scheduler-chain")]
        if let Operation::Import(run, input) = op {
            if run.is_empty() || !ns.name().starts_with("evals-") {
                return Err(Error::invalid_argument("isolated scheduler run required"));
            }
            let key = WorkflowKey::new(namespace, id, run);
            let mut lease = self.any_run(&shard, &key, archetype()).await?;
            let state = lease.state().expect("loaded scheduler");
            super::child::require_active(state, shard.as_ref())?;
            if !state.is_running() || state.scheduler_sentinel()? {
                return Err(Error::not_found("scheduler not found"));
            }
            if !state.import_scheduler_start(input, &shard.services().metrics)? {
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
            _ => uuid::Uuid::new_v4().to_string(),
        };
        let previous = match current {
            Ok(current) => {
                let key = WorkflowKey::new(namespace, id, &current.run_id);
                let mut lease = self.any_run(&shard, &key, archetype()).await?;
                let state = lease.state().expect("loaded scheduler");
                let sentinel = state.scheduler_sentinel()?;
                let running = state.is_running();
                let repeated = state.has_request_id(&request_id);
                if running || repeated || matches!(op, Operation::Describe) {
                    lease.release()?;
                    pointer.release()?;
                    return match op {
                        Operation::Describe if sentinel => Err(Error::not_found(format!(
                            "scheduler not found for ID: {id}"
                        ))),
                        Operation::Describe => {
                            Err(Error::NotPorted("describe real CHASM schedule"))
                        }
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
                state.migrate_paused_schedule(input, &shard.services().metrics)?
            }
            #[cfg(feature = "eval-scheduler-chain")]
            Operation::Import(..) => unreachable!(),
            Operation::Describe => {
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
