//! Serialize renewal with the current-run pointer. Expiry locks only the timer's run.
use super::*;
use crate::time::Duration;
use crate::workflow::mutable_state::worker_group::archetype;
use temporal_dynamicconfig::keys::{self, worker};
use temporal_persistence::{
    PersistenceError,
    types::{CreateWorkflowMode, WorkflowKeyRequest},
};

impl WorkflowApi {
    pub(crate) async fn record_worker_heartbeat(&self, namespace: &str, id: &str) -> Result<()> {
        let shard = self.shard()?;
        let ns = Self::active_namespace(&shard, namespace).await?;
        if id.is_empty() {
            return Err(Error::invalid_argument("missing worker grouping key"));
        }
        let pointer = self
            .cache
            .acquire(
                WorkflowKey::new(namespace, id, ""),
                archetype(),
                Priority::High,
            )
            .await?;
        let timeout = worker::MIN_WORKER_HEARTBEAT_TIMEOUT
            .get(&self.dynamic)
            .value(ns.name());
        let current = shard
            .get_current_execution(WorkflowKeyRequest {
                namespace_id: namespace.into(),
                workflow_id: id.into(),
                run_id: String::new(),
                archetype_id: archetype(),
                shard_id: shard.shard_id(),
            })
            .await;
        let (mode, previous_run_id, previous_last_write_version) = match current {
            Ok(current) => {
                let key = WorkflowKey::new(namespace, id, &current.run_id);
                let mut lease = self.any_run(&shard, &key, archetype()).await?;
                let state = lease.state().expect("loaded");
                if state.is_running() {
                    state.renew_worker_group(timeout)?;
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
                let version = state.last_write_version()?;
                lease.release()?;
                (CreateWorkflowMode::UpdateCurrent, current.run_id, version)
            }
            Err(Error::Persistence(PersistenceError::NotFound(_))) => {
                (CreateWorkflowMode::BrandNew, String::new(), 0)
            }
            Err(err) => return Err(err),
        };
        let mut state = MutableState::new(
            shard.clone(),
            (self.settings)(namespace),
            ns,
            id,
            &uuid::Uuid::new_v4().to_string(),
            shard.now(),
        );
        state.renew_worker_group(timeout)?;
        let mut lease = self
            .cache
            .acquire(state.workflow_key(), archetype(), Priority::High)
            .await?;
        lease.install(state)?;
        lease
            .persist(
                shard.as_ref(),
                Write::Create {
                    mode,
                    previous_run_id,
                    previous_last_write_version,
                    check_run_already_exists: false,
                },
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()?;
        pointer.release()
    }

    pub(super) async fn expire_worker_group(&self, task: &crate::tasks::Task) -> Result<()> {
        let shard = self.shard()?;
        let key = &task.workflow_key;
        let ns = Self::active_namespace(&shard, &key.namespace_id).await?;
        let mut lease = self.any_run(&shard, key, archetype()).await?;
        let state = lease.state().expect("loaded");
        if !state.is_running() {
            return lease.release();
        }
        let configured = worker::WORKER_GROUP_RETENTION
            .get(&self.dynamic)
            .value(ns.name());
        let retention = if configured <= Duration::ZERO {
            ns.retention()
        } else if ns.is_global() {
            configured.max(
                keys::NAMESPACE_MIN_RETENTION_GLOBAL
                    .get(&self.dynamic)
                    .get(),
            )
        } else {
            configured.max(keys::NAMESPACE_MIN_RETENTION_LOCAL.get(&self.dynamic).get())
        };
        if !state.close_worker_group(task.visibility_time, retention)? {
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
