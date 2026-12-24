//! Soft delete and restore use the notification version read before the namespace.
//! A retry of an unchanged record still republishes it to lagging peers.
use super::*;
use temporal_common::{enums::GoEnum, primitives::SYSTEM_NAMESPACE_ID};
use temporal_proto::temporal::{
    api::enums::v1::NamespaceRestoreState as State,
    server::api::persistence::v1::NamespaceRestoreInfo,
};

fn key(name: &str, id: &str) -> GetNamespaceRequest {
    GetNamespaceRequest {
        name: name.into(),
        id: id.into(),
    }
}

fn check_handover(detail: &NamespaceDetail) -> Result<(), ServiceError> {
    if detail
        .replication_config
        .as_ref()
        .is_some_and(|r| r.state() == ReplicationState::Handover)
    {
        return Err(ServiceError::invalid_argument(
            "cannot update namespace state while its replication state in REPLICATION_STATE_HANDOVER",
        ));
    }
    Ok(())
}

impl NamespaceHandler {
    async fn persist_lifecycle(
        &self,
        record: &mut metadata::Namespace,
        changed: bool,
    ) -> Result<(), ServiceError> {
        if changed {
            record.detail.config_version += 1;
            record.detail.failover_end_time = None;
        }
        self.apply(Change {
            operation: NamespaceOperation::Update,
            namespace: record,
            previous_clusters: &[],
            clusters_changed: false,
            replicate_only: !changed,
        })
        .await
    }

    pub(crate) async fn soft_delete(
        &self,
        name: &str,
        id: &str,
    ) -> Result<Option<String>, ServiceError> {
        if !self.settings.soft_delete.get() {
            return Err(ServiceError::permission_denied(
                "Namespace soft delete is disabled on this cluster.",
                "",
            ));
        }
        let mut record = self.read_for_write(&key(name, id)).await?;
        let detail: &mut NamespaceDetail = &mut record.detail;
        let current = self.parts.clusters.current_cluster_name();
        let active = detail
            .replication_config
            .as_ref()
            .map_or(current, |r| &r.active_cluster_name);
        let info = detail.info.get_or_insert_default();
        let mut changed = false;
        if let Some(restore) = info
            .restore_info
            .as_mut()
            .filter(|r| r.state() == State::Running)
        {
            if current != active {
                return Ok(Some(active.to_owned()));
            }
            restore.set_state(State::Failed);
            restore.close_time = Some(timestamp::to_proto_timestamp(chrono::Utc::now()));
            changed = true;
        }
        if info.state() != NamespaceState::SoftDeleted {
            if info.state() != NamespaceState::Registered {
                return Err(invalid_state_update());
            }
            if info.id == SYSTEM_NAMESPACE_ID {
                return Err(ServiceError::failed_precondition(
                    "The system namespace can't be soft-deleted.",
                ));
            }
            info.set_state(NamespaceState::SoftDeleted);
            check_handover(detail)?;
            changed = true;
        }
        self.persist_lifecycle(&mut record, changed).await?;
        Ok(None)
    }

    pub(crate) async fn prepare_restore(
        &self,
        name: &str,
        id: &str,
    ) -> Result<metadata::Namespace, ServiceError> {
        let record = self.read_for_write(&key(name, id)).await?;
        let info = record
            .detail
            .info
            .as_ref()
            .ok_or_else(|| ServiceError::internal("Missing namespace info"))?;
        if info.id == SYSTEM_NAMESPACE_ID {
            return Err(ServiceError::failed_precondition(
                "The system namespace can't be restored.",
            ));
        }
        if !matches!(
            info.state(),
            NamespaceState::Registered | NamespaceState::SoftDeleted
        ) {
            return Err(ServiceError::failed_precondition(format!(
                "Namespace {} is in state {}; only a SoftDeleted or Registered namespace can be restored.",
                info.name,
                info.state().go_name()
            )));
        }
        let current = self.parts.clusters.current_cluster_name();
        if let Some(r) = &record.detail.replication_config
            && r.active_cluster_name != current
        {
            return Err(ServiceError::namespace_not_active(
                &info.name,
                current,
                &r.active_cluster_name,
            ));
        }
        Ok(record)
    }

    pub(crate) async fn record_restore(
        &self,
        record: &mut metadata::Namespace,
    ) -> Result<String, ServiceError> {
        let current = self.parts.clusters.current_cluster_name();
        let info = record.detail.info.get_or_insert_default();
        let existing = info.restore_info.as_ref().filter(|r| {
            info.state() == NamespaceState::Registered
                && r.state() == State::Running
                && r.host_cluster == current
        });
        if let Some(r) = existing {
            let id = r.restore_id.clone();
            self.persist_lifecycle(record, false).await?;
            return Ok(id);
        }
        if info.state() != NamespaceState::Registered {
            check_handover(&record.detail)?;
        }
        let id = uuid::Uuid::new_v4().to_string();
        let info = record.detail.info.get_or_insert_default();
        info.set_state(NamespaceState::Registered);
        info.restore_info = Some(NamespaceRestoreInfo {
            restore_id: id.clone(),
            host_cluster: current.into(),
            state: State::Running.into(),
            start_time: Some(timestamp::to_proto_timestamp(chrono::Utc::now())),
            close_time: None,
        });
        self.persist_lifecycle(record, true).await?;
        Ok(id)
    }

    pub(crate) fn convergence_wait(&self) -> std::time::Duration {
        self.settings.convergence.get().to_std()
    }

    pub(crate) async fn close_restore(
        &self,
        id: &str,
        restore_id: &str,
        state: State,
    ) -> Result<(), ServiceError> {
        if !matches!(state, State::Completed | State::Failed) {
            return Err(ServiceError::invalid_argument(
                "A restore can only be closed as Completed or Failed.",
            ));
        }
        let mut record = self.read_for_write(&key("", id)).await?;
        let info = record.detail.info.get_or_insert_default();
        let Some(restore) = info
            .restore_info
            .as_mut()
            .filter(|r| r.restore_id == restore_id)
        else {
            return Err(ServiceError::failed_precondition(format!(
                "Restore {restore_id} is not the current restore of namespace {}.",
                info.name
            )));
        };
        if restore.state() == state {
            return self.persist_lifecycle(&mut record, false).await;
        }
        if restore.state() != State::Running {
            return Err(ServiceError::failed_precondition(format!(
                "Restore {restore_id} of namespace {} is already {:?}.",
                info.name,
                restore.state()
            )));
        }
        restore.set_state(state);
        restore.close_time = Some(timestamp::to_proto_timestamp(chrono::Utc::now()));
        self.persist_lifecycle(&mut record, true).await
    }
}
