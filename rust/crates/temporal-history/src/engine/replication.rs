//! Apply same-branch HistoryV2 tasks using the passive transaction path.
use super::*;
use crate::workflow::cache::Start;
use crate::workflow::event_loader::is_not_found;
use crate::workflow::mutable_state::NewRun;
use temporal_persistence::serialization::deserialize_stored_events;
use temporal_persistence::types::CreateWorkflowMode;
use temporal_persistence::version_history;
use temporal_proto::temporal::api::enums::v1::EventType;
use temporal_proto::temporal::server::api::history::v1::VersionHistory;
use temporal_proto::temporal::server::api::replication::v1::HistoryTaskAttributes;

impl WorkflowApi {
    /// An acknowledged task must be durable. A reconnect can replay a committed
    /// prefix, but a gap or a competing branch requires NDC reconciliation.
    pub async fn apply_replication_history(
        &self,
        source: &str,
        task: HistoryTaskAttributes,
    ) -> Result<()> {
        validate_namespace(&task.namespace_id)?;
        if task.workflow_id.is_empty() || uuid::Uuid::parse_str(&task.run_id).is_err() {
            return Err(Error::invalid_argument("invalid replicated workflow key"));
        }
        if task.new_run_events.is_some()
            || !task.new_run_id.is_empty()
            || task.base_execution_info.is_some()
        {
            return Err(Error::NotPorted("replicated new runs and resets"));
        }
        let key = WorkflowKey::new(task.namespace_id, task.workflow_id, task.run_id);
        let shard = self.shard()?;
        let services = shard.services();
        let ns = services.namespaces.by_id(&key.namespace_id).await?;
        if !ns.is_global()
            || ns.active_cluster_name() != source
            || !ns
                .cluster_names()
                .iter()
                .any(|name| name == services.clusters.current_cluster_name())
        {
            return Err(Error::unavailable(
                "replication source is not the active namespace owner",
            ));
        }
        let version = ns.failover_version();
        let history = VersionHistory {
            items: task.version_history_items,
            ..Default::default()
        };
        let blobs = match (task.events, task.events_batches) {
            (Some(blob), batches) if batches.is_empty() => vec![blob],
            (None, batches) if !batches.is_empty() => batches,
            _ => {
                return Err(Error::invalid_argument(
                    "expected one replication history encoding",
                ));
            }
        };
        let mut batches = Vec::new();
        let mut expected = None;
        for blob in blobs {
            let batch = deserialize_stored_events(&blob.try_into()?)?;
            if batch.is_empty() {
                return Err(Error::invalid_argument("empty replicated event batch"));
            }
            for event in &batch {
                if event.event_id <= 0
                    || event.event_id == i64::MAX
                    || expected.is_some_and(|id| id != event.event_id)
                    || event.version != version
                    || version_history::event_version(&history, event.event_id)? != version
                {
                    return Err(Error::invalid_argument(
                        "discontinuous or divergent replication history",
                    ));
                }
                expected = Some(event.event_id + 1);
            }
            batches.push(batch);
        }
        let first = &batches[0][0];
        let settings = (self.settings)(&key.namespace_id);
        let mut lease = self
            .cache
            .acquire(key.clone(), workflow_archetype_id(), Priority::High)
            .await?;
        let write = match lease.load(shard.clone(), settings.clone()).await {
            Ok(Start::Ready) => {
                let state = lease.state().expect("loaded");
                let next = state.next_event_id();
                if next > 1
                    && first.event_id >= next
                    && state.event_version(next - 1)?
                        != version_history::event_version(&history, next - 1)?
                {
                    tracing::warn!(run=%key.run_id, next, incoming=first.event_id, local=?state.event_version(next - 1), remote=?history.items, "branch divergence");
                    return Err(Error::NotPorted("replication branch conflict"));
                }
                for event in batches
                    .iter()
                    .flatten()
                    .take_while(|event| event.event_id < next)
                {
                    if state.event_version(event.event_id)? != event.version {
                        tracing::warn!(run=%key.run_id, next, incoming=first.event_id, local=?state.event_version(next - 1), remote=?history.items, "branch divergence");
                    return Err(Error::NotPorted("replication branch conflict"));
                    }
                }
                batches.retain(|batch| batch.last().expect("nonempty").event_id >= next);
                if batches.is_empty() {
                    return lease.release();
                }
                if batches[0][0].event_id != next || !state.is_running() {
                    return Err(Error::NotPorted(
                        "replication backfill or partial batch overlap",
                    ));
                }
                Write::Update(UpdateWorkflowMode::UpdateCurrent)
            }
            Ok(Start::FlushBeforeUse) => {
                return Err(Error::NotPorted("replication during failover"));
            }
            Err(error) if is_not_found(&error) => {
                if first.event_id != 1 || first.event_type() != EventType::WorkflowExecutionStarted
                {
                    return Err(Error::NotPorted("replication missing start event"));
                }
                let state = MutableState::new(
                    shard.clone(),
                    settings,
                    ns,
                    &key.workflow_id,
                    &key.run_id,
                    crate::time::time_value(first.event_time.as_ref()),
                );
                lease.install(state)?;
                Write::Create {
                    mode: CreateWorkflowMode::BrandNew,
                    previous_run_id: String::new(),
                    previous_last_write_version: 0,
                    check_run_already_exists: true,
                }
            }
            Err(error) => return Err(error),
        };
        let state = lease.state().expect("installed");
        state.apply_events(
            &uuid::Uuid::new_v4().to_string(),
            batches,
            NewRun::default(),
        )?;
        lease
            .persist(
                shard.as_ref(),
                write,
                TransactionPolicy::Passive,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()
    }
}
