use super::*;
use crate::tasks::{Task, TaskKind};
use crate::time::{Duration, Time, ZERO, add, time_value, to_proto_timestamp};
use prost::Message;
use temporal_chasm::type_id::generate_type_id;
use temporal_persistence::PersistenceError;
use temporal_persistence::{
    Stored,
    manager::metadata::{MetadataManager, Namespace, SYSTEM_NAMESPACE_ID},
    types::GetNamespaceRequest,
};
use temporal_proto::temporal::api::failure::v1::{
    ApplicationFailureInfo, Failure, failure::FailureInfo,
};
use temporal_proto::temporal::server::chasm::lib::namespacereplication::proto::v1::ApplyLocalTask;
use temporal_proto::temporal::{
    api::enums::v1::EventType,
    server::{
        api::enums::v1::NamespaceOperation,
        chasm::lib::namespacereplication::proto::v1::{
            ComponentStatus, LocalApplyOutcome, LocalApplyStatus, NamespaceMutation,
            NamespaceMutationState,
        },
    },
};

impl WorkflowApi {
    pub fn with_namespace_metadata(mut self, metadata: MetadataManager) -> Self {
        self.namespace_metadata = Some(metadata);
        self
    }

    pub(crate) async fn apply_namespace_mutation(
        &self,
        business: &str,
        mutation: &NamespaceMutation,
    ) -> Result<()> {
        let archetype = generate_type_id("namespacereplication.namespacereplication");
        let shard = self.shard()?;
        let (pointer, mut lease, write) = self
            .lock_component(SYSTEM_NAMESPACE_ID, business, true, archetype)
            .await?;
        let state = lease.state().expect("loaded namespace mutation");
        let key = state.workflow_key();
        if matches!(write, Write::Create { .. }) {
            let component = Stored::new(NamespaceMutationState {
                mutation: Some(mutation.clone()),
                status: ComponentStatus::Running.into(),
                local_apply: Some(LocalApplyStatus {
                    outcome: LocalApplyOutcome::Pending.into(),
                    ..Default::default()
                }),
                started_at: Some(to_proto_timestamp(state.now())),
                ..Default::default()
            });
            state.attach_request_id(business, EventType::WorkflowExecutionStarted, 0);
            state.store_namespace_mutation(archetype, &component, Some(ZERO))?;
            lease = lease
                .persist(
                    shard.as_ref(),
                    write,
                    TransactionPolicy::Active,
                    None,
                    WriteEffects::default(),
                )
                .await?;
        } else {
            let component = state.namespace_mutation()?;
            if component.mutation.as_ref() != Some(mutation) {
                return Err(Error::invalid_argument(
                    "namespace mutation business ID reused",
                ));
            }
            if state.root_archetype() != archetype {
                return Err(Error::internal("unexpected namespace mutation state"));
            }
        }
        pointer.release()?;
        loop {
            let component = lease.state().expect("loaded").namespace_mutation()?;
            lease.release()?;
            let local = component
                .local_apply
                .as_ref()
                .ok_or_else(|| Error::internal("missing local apply state"))?;
            match local.outcome() {
                LocalApplyOutcome::Committed | LocalApplyOutcome::SkippedShadow => return Ok(()),
                LocalApplyOutcome::Pending => {}
                _ => return Err(local_error(local.failure.as_ref())),
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            lease = self.any_run(&shard, &key, archetype).await?;
        }
    }

    pub fn is_namespace_apply(task: &Task) -> bool {
        matches!(&task.kind, TaskKind::Chasm(chasm)
            if chasm.info.archetype_id == generate_type_id("namespacereplication.namespacereplication")
                && chasm.info.type_id == generate_type_id("namespacereplication.apply_local")
                && chasm.info.path.is_empty())
    }

    pub async fn process_namespace_apply(&self, task: &Task) -> Result<()> {
        let key = &task.workflow_key;
        if !Self::is_namespace_apply(task) || key.namespace_id != SYSTEM_NAMESPACE_ID {
            return Err(Error::invalid_argument("invalid namespace apply task"));
        }
        let TaskKind::Chasm(chasm) = &task.kind else {
            unreachable!()
        };
        let data = chasm
            .info
            .data
            .as_ref()
            .ok_or_else(|| Error::internal("missing local task"))?;
        let apply = ApplyLocalTask::decode(&data.data[..])
            .map_err(|err| Error::internal(err.to_string()))?;
        let shard = self.shard()?;
        Self::active_namespace(&shard, SYSTEM_NAMESPACE_ID).await?;
        let archetype = chasm.info.archetype_id;
        let mut lease = self.any_run(&shard, key, archetype).await?;
        let state = lease.state().expect("loaded");
        if !state.is_running() || state.root_archetype() != archetype {
            return lease.release();
        }
        let mut component = state.namespace_mutation()?;
        let mut local = component
            .local_apply
            .take()
            .ok_or_else(|| Error::internal("missing local status"))?;
        if component.status() != ComponentStatus::Running
            || local.outcome() != LocalApplyOutcome::Pending
            || local.attempt_count != apply.attempt
        {
            return lease.release();
        }
        let mutation = component
            .mutation
            .as_ref()
            .ok_or_else(|| Error::internal("missing mutation"))?;
        if !mutation.peer_cells.is_empty() || !mutation.is_global_namespace {
            return Err(Error::NotPorted("unsupported namespace apply target"));
        }
        let result = if mutation.shadow || mutation.replicate_only {
            Ok(())
        } else {
            let metadata = self
                .namespace_metadata
                .as_ref()
                .ok_or_else(|| Error::unavailable("namespace metadata unavailable"))?;
            apply_local(metadata, mutation).await
        };
        let now = state.now();
        let mut next = None;
        if let Err(error) = result {
            let expiration = temporal_dynamicconfig::keys::namespace_replication::LOCAL_RETRY_EXPIRATION_INTERVAL.get(&self.dynamic).get();
            next = record_failure(&mut local, now, expiration, error);
            if next.is_none() {
                component.status = ComponentStatus::Failed.into();
            }
        } else {
            local.outcome = if mutation.shadow {
                LocalApplyOutcome::SkippedShadow
            } else {
                LocalApplyOutcome::Committed
            }
            .into();
            local.resolved_at = Some(to_proto_timestamp(now));
            local.failure = None;
            component.status = ComponentStatus::Completed.into();
        }
        component.local_apply = Some(local);
        state.store_namespace_mutation(archetype, &component, next)?;
        self.persist_update(&shard, lease).await
    }
}

fn local_error(failure: Option<&Failure>) -> Error {
    let Some(failure) = failure else {
        return Error::internal("local apply failed");
    };
    let message = failure.message.clone();
    let Some(FailureInfo::ApplicationFailureInfo(info)) = &failure.failure_info else {
        return Error::internal(message);
    };
    match info.r#type.as_str() {
        "AlreadyExists" => ServiceError::namespace_already_exists(message).into(),
        "InvalidArgument" => Error::invalid_argument(message),
        "Unavailable" => Error::unavailable(message),
        _ => Error::internal(message),
    }
}

fn record_failure(
    local: &mut LocalApplyStatus,
    now: Time,
    expiration: Duration,
    error: Error,
) -> Option<Time> {
    use PersistenceError as P;
    let mut message = error.to_string();
    let kind = match error {
        Error::Persistence(
            P::Unavailable(_) | P::Timeout(_) | P::DeadlineExceeded(_) | P::ConditionFailed(_),
        ) => "Unavailable",
        Error::Persistence(P::NamespaceAlreadyExists(_)) => "AlreadyExists",
        Error::Persistence(P::InvalidArgument(_)) => "InvalidArgument",
        _ => "Internal",
    };
    local.outcome = LocalApplyOutcome::Failed.into();
    if kind == "Unavailable" {
        let expiration = if expiration > Duration::ZERO {
            expiration
        } else {
            Duration::from_mins(5)
        };
        let first = local
            .first_attempt_at
            .get_or_insert(to_proto_timestamp(now));
        let deadline = add(time_value(Some(first)), expiration);
        local.attempt_count = local.attempt_count.saturating_add(1);
        local.last_attempt_at = Some(to_proto_timestamp(now));
        if now >= deadline {
            message = format!(
                "local namespace mutation outcome remained unresolved after {expiration}: {message}"
            );
        }
        local.last_failure = Some(Failure {
            message: message.clone(),
            ..Default::default()
        });
        if now < deadline {
            local.outcome = LocalApplyOutcome::Pending.into();
            let seconds = (1_i64 << (local.attempt_count - 1).clamp(0, 9)).min(300);
            return Some(add(now, Duration::from_secs(seconds)).min(deadline));
        }
        local.outcome = LocalApplyOutcome::Indeterminate.into();
    }
    local.resolved_at = Some(to_proto_timestamp(now));
    local.failure = Some(Failure {
        message,
        failure_info: Some(FailureInfo::ApplicationFailureInfo(
            ApplicationFailureInfo {
                r#type: kind.into(),
                non_retryable: kind != "Unavailable",
                ..Default::default()
            },
        )),
        ..Default::default()
    });
    None
}

async fn apply_local(metadata: &MetadataManager, mutation: &NamespaceMutation) -> Result<()> {
    let detail = mutation
        .namespace_detail
        .as_ref()
        .expect("validated detail");
    let namespace = Namespace {
        detail: Stored::new(detail.clone()),
        is_global: true,
        notification_version: mutation.expected_version,
    };
    let result = match mutation.operation() {
        NamespaceOperation::Create => metadata.create_namespace(&namespace.detail, true).await,
        NamespaceOperation::Update => metadata.update_namespace(&namespace).await,
        NamespaceOperation::Unspecified => {
            return Err(Error::invalid_argument("invalid operation"));
        }
    };
    if let Err(error) = result {
        if mutation.operation() == NamespaceOperation::Update
            && metadata.get_metadata().await? <= mutation.expected_version
        {
            return Err(error.into());
        }
        let info = detail.info.as_ref().expect("validated info");
        let current = metadata
            .get_namespace(&GetNamespaceRequest {
                id: info.id.clone(),
                name: String::new(),
            })
            .await;
        if mutation.operation() == NamespaceOperation::Create {
            let current = match current {
                Err(PersistenceError::NamespaceNotFound(_)) if !info.name.is_empty() => {
                    metadata
                        .get_namespace(&GetNamespaceRequest {
                            id: String::new(),
                            name: info.name.clone(),
                        })
                        .await
                }
                other => other,
            };
            return match current {
                Ok(row)
                    if row.is_global
                        && row
                            .detail
                            .info
                            .as_ref()
                            .is_some_and(|stored| stored.id == info.id) =>
                {
                    Ok(())
                }
                Err(PersistenceError::NamespaceNotFound(_))
                    if matches!(
                        error,
                        PersistenceError::NamespaceAlreadyExists(_)
                            | PersistenceError::Unavailable(_)
                            | PersistenceError::Timeout(_)
                            | PersistenceError::DeadlineExceeded(_)
                    ) =>
                {
                    Err(PersistenceError::Unavailable(format!(
                        "local namespace mutation outcome remains unresolved: {error}"
                    ))
                    .into())
                }
                Err(read) if !matches!(read, PersistenceError::NamespaceNotFound(_)) => {
                    Err(read.into())
                }
                _ => Err(error.into()),
            };
        }
        let mut expected = detail.clone();
        expected
            .config
            .get_or_insert_default()
            .bad_binaries
            .get_or_insert_default();
        if !current.is_ok_and(|row| row.is_global && *row.detail == expected) {
            return Err(error.into());
        }
    }
    Ok(())
}
