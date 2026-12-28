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
use temporal_proto::temporal::server::chasm::lib::namespacereplication::proto::v1::{
    ApplyPeerTask, PeerApplyOutcome as Peer, PeerApplyStatus,
};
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
                peer_apply: mutation
                    .peer_cells
                    .iter()
                    .map(|cell| {
                        let peer = PeerApplyStatus {
                            outcome: Peer::Pending.into(),
                            ..Default::default()
                        };
                        (cell.clone(), peer)
                    })
                    .collect(),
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
        if !mutation.is_global_namespace {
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
            if component.peer_apply.is_empty() {
                component.status = ComponentStatus::Completed.into();
            }
        }
        component.local_apply = Some(local);
        state.store_namespace_mutation(archetype, &component, next)?;
        if component.status() == ComponentStatus::Running && next.is_none() {
            for (index, cell) in component.peer_apply.keys().enumerate() {
                state.store_namespace_peer(cell, 0, ZERO, index as i64 + 1)?;
            }
        }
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

impl WorkflowApi {
    pub(super) async fn process_namespace_backoff(&self, task: &Task) -> Result<()> {
        let key = &task.workflow_key;
        if key.namespace_id != SYSTEM_NAMESPACE_ID {
            return Err(Error::invalid_argument("invalid namespace retry task"));
        }
        let archetype = generate_type_id("namespacereplication.namespacereplication");
        let shard = self.shard()?;
        Self::active_namespace(&shard, SYSTEM_NAMESPACE_ID).await?;
        let mut lease = self.any_run(&shard, key, archetype).await?;
        let state = lease.state().expect("loaded");
        if !state.is_running() || state.root_archetype() != archetype {
            return lease.release();
        }
        let mut component = state.namespace_mutation()?;
        if component.status() != ComponentStatus::Running {
            return lease.release();
        }
        let due = state.take_namespace_backoffs(task.visibility_time)?;
        if due.is_empty() {
            return lease.release();
        }
        let mut ready = Vec::new();
        for retry in due {
            if let Some(peer) = component.peer_apply.get_mut(&retry.target_cell)
                && peer.outcome() == Peer::FailedRetriable
                && peer.attempt_count == retry.attempt
            {
                peer.outcome = Peer::Pending.into();
                ready.push(retry);
            }
        }
        state.store_namespace_mutation(archetype, &component, None)?;
        for (index, retry) in ready.iter().enumerate() {
            state.store_namespace_peer(
                &retry.target_cell,
                retry.attempt,
                ZERO,
                index as i64 + 1,
            )?;
        }
        self.persist_update(&shard, lease).await
    }

    pub fn is_namespace_peer(task: &Task) -> bool {
        use crate::tasks::Category;
        matches!(&task.kind, TaskKind::Chasm(c)
            if c.info.archetype_id == generate_type_id("namespacereplication.namespacereplication")
                && c.info.path.is_empty()
                && ((c.category == Category::OUTBOUND
                    && c.info.type_id == generate_type_id("namespacereplication.apply_peer"))
                    || (c.category == Category::TIMER
                    && c.info.type_id == generate_type_id("namespacereplication.apply_peer_backoff"))))
    }

    pub async fn process_namespace_peer(&self, task: &Task) -> Result<()> {
        use crate::tasks::Category;
        use temporal_dynamicconfig::keys::namespace_replication as config;
        let key = &task.workflow_key;
        if !Self::is_namespace_peer(task) || key.namespace_id != SYSTEM_NAMESPACE_ID {
            return Err(Error::invalid_argument("invalid namespace peer task"));
        }
        let TaskKind::Chasm(c) = &task.kind else {
            unreachable!()
        };
        let data = c
            .info
            .data
            .as_ref()
            .ok_or_else(|| Error::internal("missing peer task"))?;
        let timer = c.category == Category::TIMER;
        let apply = ApplyPeerTask::decode(&data.data[..])
            .map_err(|err| Error::internal(err.to_string()))?;
        let cell = &apply.target_cell;
        if !timer && cell != &c.destination {
            return Err(Error::invalid_argument("peer destination mismatch"));
        }
        let expected = if timer {
            Peer::FailedRetriable
        } else {
            Peer::Pending
        };
        let valid = |state: &NamespaceMutationState| {
            state.status() == ComponentStatus::Running
                && state.local_apply.as_ref().is_some_and(|local| {
                    matches!(
                        local.outcome(),
                        LocalApplyOutcome::Committed | LocalApplyOutcome::SkippedShadow
                    )
                })
                && state.peer_apply.get(cell).is_some_and(|peer| {
                    peer.outcome() == expected && peer.attempt_count == apply.attempt
                })
        };
        let shard = self.shard()?;
        Self::active_namespace(&shard, SYSTEM_NAMESPACE_ID).await?;
        let archetype = c.info.archetype_id;
        let mut lease = self.any_run(&shard, key, archetype).await?;
        let state = lease.state().expect("loaded");
        let component = state.namespace_mutation()?;
        if !state.is_running() || !valid(&component) {
            return lease.release();
        }
        let result = if timer {
            Ok(Peer::Pending)
        } else {
            lease.release()?;
            let mutation = component
                .mutation
                .as_ref()
                .ok_or_else(|| Error::internal("missing mutation"))?;
            let result = self
                .send_namespace_peer(task, &apply, mutation, shard.current_cluster_name())
                .await;
            lease = self.any_run(&shard, key, archetype).await?;
            result
        };
        let state = lease.state().expect("loaded");
        let mut component = state.namespace_mutation()?;
        if !state.is_running() || !valid(&component) {
            return lease.release();
        }
        let now = state.now();
        let peer = component.peer_apply.get_mut(cell).expect("validated peer");
        let mut due = timer.then_some(ZERO);
        if !timer {
            peer.attempt_count += 1;
            peer.first_attempt_at.get_or_insert(to_proto_timestamp(now));
            peer.last_attempt_at = Some(to_proto_timestamp(now));
        }
        peer.outcome = match result {
            Ok(outcome) => outcome,
            Err(err) => {
                peer.last_failure = Some(Failure {
                    message: err.message().into(),
                    ..Default::default()
                });
                let positive = |value: Duration, fallback| {
                    if value > Duration::ZERO {
                        value
                    } else {
                        fallback
                    }
                };
                let expiration = config::PEER_RETRY_EXPIRATION_INTERVAL
                    .get(&self.dynamic)
                    .get();
                let deadline = add(
                    time_value(peer.first_attempt_at.as_ref()),
                    positive(expiration, Duration::from_hours(168)),
                );
                if matches!(
                    err.code(),
                    tonic::Code::InvalidArgument
                        | tonic::Code::NotFound
                        | tonic::Code::Unimplemented
                ) || now >= deadline
                {
                    Peer::FailedTerminal
                } else {
                    let initial = config::PEER_RETRY_INITIAL_INTERVAL.get(&self.dynamic).get();
                    let maximum = config::PEER_RETRY_MAXIMUM_INTERVAL.get(&self.dynamic).get();
                    let initial = positive(initial, Duration::from_secs(1));
                    let maximum = positive(maximum, Duration::from_mins(5)).max(initial);
                    let factor = 1_i64 << apply.attempt.clamp(0, 62);
                    let delay = Duration::from_nanos(initial.as_nanos().saturating_mul(factor));
                    due = Some(add(now, delay.min(maximum)));
                    Peer::FailedRetriable
                }
            }
        }
        .into();
        let attempt = peer.attempt_count;
        if component
            .peer_apply
            .values()
            .all(|p| !matches!(p.outcome(), Peer::Pending | Peer::FailedRetriable))
        {
            component.status = ComponentStatus::Completed.into();
        }
        state.clear_namespace_peer(cell)?;
        state.store_namespace_mutation(archetype, &component, None)?;
        if let Some(due) = due {
            state.store_namespace_peer(cell, attempt, due, 1)?;
        }
        self.persist_update(&shard, lease).await
    }

    async fn send_namespace_peer(
        &self,
        task: &Task,
        apply: &ApplyPeerTask,
        mutation: &NamespaceMutation,
        source_cluster: String,
    ) -> std::result::Result<Peer, tonic::Status> {
        use temporal_namespace::replication::{payload, task_attributes};
        use temporal_proto::temporal::server::api::adminservice::v1::{
            ApplyNamespaceMutationRequest, apply_namespace_mutation_response::Outcome,
        };
        let target = &apply.target_cell;
        let detail = mutation
            .namespace_detail
            .as_ref()
            .expect("validated detail");
        let attributes = task_attributes(mutation.operation(), detail);
        let removed_peer = !mutation.shadow
            && mutation.operation() == NamespaceOperation::Update
            && mutation.removed_peers.as_ref().map_or_else(
                || {
                    !detail
                        .replication_config
                        .as_ref()
                        .expect("validated config")
                        .clusters
                        .contains(target)
                },
                |removed| removed.cells.contains(target),
            );
        let request = ApplyNamespaceMutationRequest {
            namespace_task_payload: payload(&attributes).into(),
            namespace_task: Some(attributes),
            shadow: mutation.shadow,
            shadow_legacy_task_payload: mutation.shadow_legacy_task_payload.clone(),
            source_cluster,
            component_business_id: task.workflow_key.workflow_id.clone(),
            component_run_id: task.workflow_key.run_id.clone(),
            attempt_count: apply.attempt + 1,
            removed_peer,
            target_cluster: target.clone(),
            ..Default::default()
        };
        let client = self
            .replication_clients
            .as_ref()
            .ok_or_else(|| tonic::Status::unavailable("missing namespace peer client"))?
            .admin(target)?;
        let mut request = tonic::Request::new(request);
        request.set_timeout(std::time::Duration::from_secs(10));
        let response = client.apply_namespace_mutation(request).await?.into_inner();
        match (mutation.shadow, response.outcome()) {
            (true, Outcome::ShadowMatch) => Ok(Peer::ShadowMatch),
            (true, Outcome::ShadowMismatch) => Ok(Peer::ShadowMismatch),
            (false, Outcome::Created | Outcome::Applied | Outcome::Duplicate) => Ok(Peer::Applied),
            (false, Outcome::NoOpStale) => Ok(Peer::NoOpStale),
            (false, Outcome::NotAdmitted) => Ok(Peer::NotAdmitted),
            _ => Err(tonic::Status::internal("unexpected namespace peer outcome")),
        }
    }
}
