//! SQL namespace changes. Keep unknown persisted fields in Stored.
use super::*;
use std::collections::BTreeMap;
use temporal_common::enums::GoEnum;
use temporal_proto::temporal::server::api::persistence::v1::{
    FailoverStatus, NamespaceReplicationRamp,
};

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
        let promote = !record.is_global && request.promote_namespace;
        let global = record.is_global || promote;
        let mut failover = false;
        let has_replication = request.replication_config.is_some();
        let mut clusters_changed = false;
        let mut changed = false;
        let detail: &mut NamespaceDetail = &mut record.detail;
        let info = detail.info.get_or_insert_default();
        let config = detail.config.get_or_insert_default();
        let replication = detail.replication_config.get_or_insert_default();
        let previous = replication.clusters.clone();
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
                self.validate_retention(Some(retention), global)?;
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
                let (next, modified) = current.next(&event, |_| Ok(()))?;
                if !next.uri.is_empty() {
                    if history {
                        self.parts.archival_uris.validate_history(&next.uri).await?;
                    } else {
                        self.parts
                            .archival_uris
                            .validate_visibility(&next.uri)
                            .await?;
                    }
                }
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
                update_ramps(replication, &update)?;
                replication.clusters = cluster_names(&update.clusters).collect();
                clusters_changed = true;
                changed = true;
            }
            if update.state != 0 && update.state != replication.state {
                if !matches!(
                    info.state(),
                    NamespaceState::Registered | NamespaceState::SoftDeleted
                ) {
                    return Err(ServiceError::invalid_argument(format!(
                        "update ReplicationState is only supported when namespace is in Registered or SoftDeleted state, current state: {}",
                        info.state().go_name()
                    )));
                }
                if update.state() == ReplicationState::Handover {
                    if !record.is_global {
                        return Err(ServiceError::invalid_argument(
                            "Handover can only be set for global namespace",
                        ));
                    }
                    if replication.clusters.len() < 2 {
                        return Err(ServiceError::invalid_argument(
                            "Handover require more than one replication clusters",
                        ));
                    }
                }
                replication.state = update.state;
                changed = true;
            }
            if !update.active_cluster_name.is_empty() {
                if replication.active_cluster_name != update.active_cluster_name {
                    replication.cluster_replication_ramps.clear();
                }
                replication.active_cluster_name = update.active_cluster_name;
                replication.set_state(ReplicationState::Normal);
                failover = true;
            }
        }
        validation::validate_config(config)?;
        let clusters = &self.parts.clusters;
        validation::validate_replication_config(clusters, replication, global)?;
        if global && !clusters.is_global_namespace_enabled() {
            return Err(ServiceError::invalid_argument(format!(
                "global namespace is not enabled on this cluster, cannot update global namespace or promote local namespace: {}",
                request.namespace
            )));
        }
        if global && changed && failover {
            return Err(ServiceError::invalid_argument(
                "Cannot set active cluster to current cluster when other parameters are set.",
            ));
        }
        if global && (promote || failover) {
            detail.failover_version = clusters
                .next_failover_version(&replication.active_cluster_name, detail.failover_version);
            detail.failover_notification_version = record.notification_version;
        }
        if changed {
            detail.config_version += 1;
        }
        if global && has_replication && (changed || failover) {
            record_failover(&mut replication.failover_history, detail.failover_version);
        }
        detail.failover_end_time = None;
        record.is_global = global;
        self.apply(Change {
            operation: NamespaceOperation::Update,
            namespace: &record,
            previous_clusters: &previous,
            clusters_changed,
            replicate_only: !(promote || changed || failover),
        })
        .await?;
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

fn record_failover(history: &mut Vec<FailoverStatus>, version: i64) {
    if history.last().map_or(-1, |entry| entry.failover_version) != version {
        history.push(FailoverStatus {
            failover_time: Some(timestamp::to_proto_timestamp(chrono::Utc::now())),
            failover_version: version,
        });
    }
    history.drain(..history.len().saturating_sub(10));
}

fn update_ramps(
    replication: &mut NamespaceReplicationConfig,
    update: &replication_api::NamespaceReplicationConfig,
) -> Result<(), ServiceError> {
    let active = if update.active_cluster_name.is_empty() {
        &replication.active_cluster_name
    } else {
        &update.active_cluster_name
    };
    let ramps = &mut replication.cluster_replication_ramps;
    ramps.retain(|name, _| update.clusters.iter().any(|c| c.cluster_name == *name));
    let start = timestamp::to_proto_timestamp(chrono::Utc::now());
    for cluster in &update.clusters {
        let name = &cluster.cluster_name;
        let Some(duration) = cluster.replication_ramp_duration else {
            continue;
        };
        let existing = replication.clusters.contains(name);
        if !existing && name == active {
            continue;
        }
        timestamp::check_duration(&duration).map_err(|e| {
            ServiceError::invalid_argument(format!(
                "Invalid replication ramp duration for cluster {name:?}: {e}"
            ))
        })?;
        let duration = timestamp::from_proto_duration(Some(&duration));
        if existing {
            if duration == Duration::ZERO {
                ramps.remove(name);
            } else if ramps
                .get(name)
                .and_then(|r| r.duration)
                .map(|d| timestamp::from_proto_duration(Some(&d)))
                != Some(duration)
            {
                return Err(ServiceError::invalid_argument(format!(
                    "Replication ramp duration for existing cluster {name:?} can only be set to zero"
                )));
            }
        } else if duration > Duration::ZERO {
            ramps.insert(
                name.clone(),
                NamespaceReplicationRamp {
                    start_time: Some(start),
                    duration: Some(timestamp::to_proto_duration(duration)),
                },
            );
        }
    }
    Ok(())
}

#[test]
fn failover_history_retains_ten_distinct_transitions() {
    let mut history = Vec::new();
    for version in 1..=12 {
        record_failover(&mut history, version);
        record_failover(&mut history, version);
    }
    assert_eq!(
        history
            .iter()
            .map(|v| v.failover_version)
            .collect::<Vec<_>>(),
        (3..=12).collect::<Vec<_>>()
    );
}
