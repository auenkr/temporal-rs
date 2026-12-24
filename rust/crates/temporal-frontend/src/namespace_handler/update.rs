//! Local SQL namespace changes. Keep unknown persisted fields in Stored.
use super::*;
use std::collections::BTreeMap;

pub(crate) const ALLOCATED: &str = "Custom search attribute field name already allocated.";

fn aliases(
    current: &mut BTreeMap<String, String>,
    changes: BTreeMap<String, String>,
) -> Result<(), ServiceError> {
    let before = current.clone();
    for (field, alias) in changes {
        if alias.is_empty() {
            current.remove(&field);
        } else if before.values().any(|existing| *existing == alias) {
            continue;
        } else if before.contains_key(&field) {
            return Err(ServiceError::invalid_argument(ALLOCATED));
        } else {
            current.insert(field, alias);
        }
    }
    Ok(())
}

impl NamespaceHandler {
    pub async fn update(
        &self,
        request: UpdateNamespaceRequest,
    ) -> Result<UpdateNamespaceResponse, ServiceError> {
        let mut record = self.read_for_write(&by_name(&request.namespace)).await?;
        if record.is_global || request.promote_namespace {
            if !self.parts.clusters.is_global_namespace_enabled() {
                return Err(ServiceError::invalid_argument(format!(
                    "global namespace is not enabled on this cluster, cannot update global namespace or promote local namespace: {}",
                    request.namespace
                )));
            }
            return Err(ServiceError::unimplemented("global namespace updates"));
        }
        let mut changed = false;
        let detail: &mut NamespaceDetail = &mut record.detail;
        let info = detail.info.get_or_insert_default();
        let config = detail.config.get_or_insert_default();
        let replication = detail.replication_config.get_or_insert_default();
        if let Some(update) = request.update_info {
            let next_state = update.state();
            if !update.description.is_empty() {
                info.description = update.description;
                changed = true;
            }
            if !update.owner_email.is_empty() {
                info.owner = update.owner_email;
                changed = true;
            }
            if !update.data.is_empty() {
                info.data.extend(update.data);
                changed = true;
            }
            if update.state != 0 && info.state != update.state {
                if replication.state() == ReplicationState::Handover {
                    return Err(ServiceError::invalid_argument(
                        "cannot update namespace state while its replication state in REPLICATION_STATE_HANDOVER",
                    ));
                }
                if !matches!(
                    (info.state(), next_state),
                    (
                        NamespaceState::Registered,
                        NamespaceState::Deprecated | NamespaceState::Deleted
                    ) | (NamespaceState::Deprecated, NamespaceState::Deleted)
                ) {
                    return Err(invalid_state_update());
                }
                info.state = update.state;
                changed = true;
            }
        }
        if let Some(mut update) = request.config {
            if let Some(retention) = update.workflow_execution_retention_ttl.as_mut() {
                self.validate_retention(Some(retention), false)?;
                config.retention = update.workflow_execution_retention_ttl;
                changed = true;
            }
            for (cluster, state, uri, next_state, next_uri, history) in [
                (
                    &self.parts.archival.history,
                    &mut config.history_archival_state,
                    &mut config.history_archival_uri,
                    update.history_archival_state,
                    update.history_archival_uri,
                    true,
                ),
                (
                    &self.parts.archival.visibility,
                    &mut config.visibility_archival_state,
                    &mut config.visibility_archival_uri,
                    update.visibility_archival_state,
                    update.visibility_archival_uri,
                    false,
                ),
            ] {
                if !cluster.is_enabled() {
                    continue;
                }
                let current = ArchivalConfigState {
                    state: archival_state(*state),
                    uri: uri.clone(),
                };
                let event = ArchivalConfigEvent {
                    state: archival_state(next_state),
                    uri: next_uri,
                    default_uri: cluster.default_uri().into(),
                };
                let (next, modified) = current.next(&event, |value| {
                    if history {
                        self.parts.archival_uris.validate_history(value)
                    } else {
                        self.parts.archival_uris.validate_visibility(value)
                    }
                })?;
                if modified {
                    *state = next.state.into();
                    *uri = next.uri;
                    changed = true;
                }
            }
            if let Some(bad) = update.bad_binaries {
                let binaries = &mut config.bad_binaries.get_or_insert_default().binaries;
                let now = timestamp::to_proto_timestamp(chrono::Utc::now());
                for (key, mut value) in bad.binaries {
                    value.create_time = Some(now);
                    binaries.insert(key, value);
                    changed = true;
                }
                let max = self.settings.max_bad_binaries.value(&request.namespace);
                if i64::try_from(binaries.len()).unwrap_or(i64::MAX) > max {
                    return Err(ServiceError::invalid_argument(format!(
                        "Total resetBinaries cannot exceed the max limit: {max}"
                    )));
                }
            }
            if !update.custom_search_attribute_aliases.is_empty() {
                aliases(
                    &mut config.custom_search_attribute_aliases,
                    update.custom_search_attribute_aliases,
                )?;
                changed = true;
            }
        }
        let checksum = request.delete_bad_binary;
        if !checksum.is_empty() {
            if config
                .bad_binaries
                .get_or_insert_default()
                .binaries
                .remove(&checksum)
                .is_none()
            {
                return Err(ServiceError::invalid_argument(format!(
                    "Bad binary checksum {checksum} doesn't exists."
                )));
            }
            changed = true;
        }
        if let Some(update) = request.replication_config {
            if !update.clusters.is_empty() {
                replication.clusters = cluster_names(&update.clusters).collect();
                changed = true;
            }
            if update.state() == ReplicationState::Handover {
                return Err(ServiceError::invalid_argument(
                    "Handover can only be set for global namespace",
                ));
            }
            if update.state != 0 && update.state != replication.state {
                replication.state = update.state;
                changed = true;
            }
            if !update.active_cluster_name.is_empty() {
                replication.active_cluster_name = update.active_cluster_name;
                replication.set_state(ReplicationState::Normal);
                changed = true;
            }
        }
        validation::validate_config(config)?;
        validation::validate_replication_config(&self.parts.clusters, replication, false)?;
        if changed {
            self.write_new_config(record.clone()).await?;
        }
        let response = self.describe_stored(record);
        Ok(UpdateNamespaceResponse {
            namespace_info: response.namespace_info,
            config: response.config,
            replication_config: response.replication_config,
            failover_version: response.failover_version,
            is_global_namespace: response.is_global_namespace,
        })
    }
}
