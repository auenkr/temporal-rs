//! Limiter executions have their own archetype and no workflow history events.
use super::*;
use temporal_chasm::concurrency::{self, archetype};
use temporal_dynamicconfig::keys::flow_control;
use temporal_persistence::{
    PersistenceError, Stored,
    types::{CreateWorkflowMode, WorkflowKeyRequest},
};
use temporal_proto::temporal::server::chasm::lib::flowcontrol::proto::v1::{
    ConcurrencyServiceBatchRequest as Batch, ConcurrencyServiceBatchResponse as Response,
    ConcurrencyState,
};

impl WorkflowApi {
    async fn lock_limiter(
        &self,
        namespace: &str,
        key: &str,
        create: bool,
    ) -> Result<(Lease, Lease, Write)> {
        self.lock_component(namespace, key, create, archetype())
            .await
    }

    pub(super) async fn lock_component(
        &self,
        namespace: &str,
        key: &str,
        create: bool,
        archetype_id: u32,
    ) -> Result<(Lease, Lease, Write)> {
        validate_namespace(namespace)?;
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
        let current = WorkflowKey::new(namespace, key, "");
        let pointer = self
            .cache
            .acquire(current, archetype_id, Priority::High)
            .await?;
        let request = WorkflowKeyRequest {
            namespace_id: namespace.to_owned(),
            workflow_id: key.to_owned(),
            run_id: String::new(),
            archetype_id,
            shard_id: shard.shard_id(),
        };
        let settings = (self.settings)(namespace);
        match shard.get_current_execution(request).await {
            Ok(current) => {
                let key = WorkflowKey::new(namespace, key, &current.run_id);
                let lease = self
                    .cache
                    .acquire(key, archetype_id, Priority::High)
                    .await?
                    .load_ready(shard, settings)
                    .await?;
                Ok((
                    pointer,
                    lease,
                    Write::Update(UpdateWorkflowMode::UpdateCurrent),
                ))
            }
            Err(Error::Persistence(PersistenceError::NotFound(_))) if create => {
                let run = uuid::Uuid::new_v4().to_string();
                let state = MutableState::new(shard.clone(), settings, ns, key, &run, shard.now());
                let mut lease = self
                    .cache
                    .acquire(state.workflow_key(), archetype_id, Priority::High)
                    .await?;
                lease.install(state)?;
                Ok((
                    pointer,
                    lease,
                    Write::Create {
                        mode: CreateWorkflowMode::BrandNew,
                        previous_run_id: String::new(),
                        previous_last_write_version: 0,
                        check_run_already_exists: false,
                    },
                ))
            }
            Err(Error::Persistence(PersistenceError::NotFound(_))) => Err(Error::not_found(
                format!("concurrency_limiter not found for ID: {key}"),
            )),
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn limiter_batch(&self, request: &Batch) -> Result<Response> {
        let shard = self.shard()?;
        let (pointer, mut lease, write) = self
            .lock_limiter(
                &request.namespace_id,
                &request.key,
                !request.reserve_slots.is_empty(),
            )
            .await?;
        let state = lease.state().expect("loaded limiter");
        let mut limiter = if matches!(write, Write::Create { .. }) {
            Stored::new(concurrency::initial(request))
        } else {
            state.limiter()?
        };
        let timeout = flow_control::RESERVE_TIMEOUT.get(&self.dynamic).get();
        let before = concurrency::available(&limiter);
        let response = concurrency::apply(&mut limiter, request, state.now(), timeout);
        let next = if response.available_slots_hint > before {
            self.wake_limiter(&mut limiter, state)
        } else {
            None
        };
        state.store_limiter(&limiter, next)?;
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
        pointer.release()?;
        self.limiter_waiters
            .notify(&request.namespace_id, &request.key);
        Ok(response)
    }

    pub(crate) async fn read_limiter(
        &self,
        namespace: &str,
        key: &str,
    ) -> Result<(Stored<ConcurrencyState>, i64)> {
        let (pointer, mut lease, _) = self.lock_limiter(namespace, key, false).await?;
        let state = lease.state().expect("loaded limiter");
        let result = (state.limiter()?, state.now().timestamp());
        lease.release()?;
        pointer.release()?;
        Ok(result)
    }
}

impl WorkflowApi {
    fn wake_limiter(
        &self,
        limiter: &mut ConcurrencyState,
        state: &MutableState,
    ) -> Option<crate::time::Time> {
        let key = state.workflow_key();
        let options = flow_control::STAGED_WAKE.get(&self.dynamic).get();
        let priorities = self
            .limiter_waiters
            .priorities(&key.namespace_id, &key.workflow_id);
        concurrency::wake(limiter, options.max_stage, priorities)
            .then(|| crate::time::add(state.now(), options.interval))
    }

    pub async fn process_chasm_timer(&self, task: &crate::tasks::Task) -> Result<()> {
        if matches!(task.kind, crate::tasks::TaskKind::ChasmPure { archetype_id }
            if archetype_id == temporal_chasm::type_id::generate_type_id("namespacereplication.namespacereplication"))
        {
            return self.process_namespace_backoff(task).await;
        }
        if matches!(task.kind, crate::tasks::TaskKind::ChasmPure { archetype_id } if archetype_id == crate::workflow::mutable_state::worker_group::archetype())
        {
            return self.expire_worker_group(task).await;
        }
        if matches!(task.kind, crate::tasks::TaskKind::ChasmPure { archetype_id } if archetype_id == crate::workflow::mutable_state::standalone::archetype())
        {
            return self.process_standalone_timer(task).await;
        }
        if matches!(task.kind, crate::tasks::TaskKind::ChasmPure { archetype_id } if archetype_id==temporal_chasm::scheduler::archetype())
        {
            return self.process_scheduler_timer(task).await;
        }
        if !matches!(task.kind, crate::tasks::TaskKind::ChasmPure { archetype_id } if archetype_id == archetype())
        {
            return self.process_callback_backoff(task).await;
        }
        let key = &task.workflow_key;
        let shard = self.shard()?;
        let (pointer, mut lease, write) = self
            .lock_limiter(&key.namespace_id, &key.workflow_id, false)
            .await?;
        let state = lease.state().expect("loaded limiter");
        let Some(due) = state.limiter_timer().filter(|due| {
            key.run_id == state.execution_state().run_id && *due <= task.visibility_time
        }) else {
            lease.release()?;
            return pointer.release();
        };
        let now = state.now();
        if now < due {
            return Err(Error::unavailable("limiter wake timer not due"));
        }
        let mut limiter = state.limiter()?;
        let next = if !limiter.wake_all && concurrency::available(&limiter) > 0 {
            concurrency::advance_stage(&mut limiter, now);
            self.wake_limiter(&mut limiter, state)
        } else {
            None
        };
        state.store_limiter(&limiter, next)?;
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
        pointer.release()?;
        self.limiter_waiters
            .notify(&key.namespace_id, &key.workflow_id);
        Ok(())
    }
}
