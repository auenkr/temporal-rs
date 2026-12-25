//! Passive reset replication. The active cluster has already emitted the failure,
//! reapplied inputs and scheduled the next task. Only rebuild the common prefix.
use super::*;
use crate::engine::reset::ReplayPrefix;
use crate::engine::updates::loader;
use temporal_proto::temporal::api::enums::v1::WorkflowTaskFailedCause;
use temporal_proto::temporal::api::history::v1::WorkflowTaskFailedEventAttributes;
use temporal_proto::temporal::server::api::history::v1::VersionHistoryItem;
use temporal_proto::temporal::server::api::workflow::v1::BaseExecutionInfo;

fn ancestor(base: &BaseExecutionInfo) -> VersionHistoryItem {
    version_history::item(
        base.lowest_common_ancestor_event_id,
        base.lowest_common_ancestor_event_version,
    )
}

pub(super) fn validate(
    base: &BaseExecutionInfo,
    key: &WorkflowKey,
    remote: &VersionHistory,
    first: &HistoryEvent,
) -> Result<()> {
    let last = ancestor(base);
    if uuid::Uuid::parse_str(&base.run_id).is_err()
        || base.run_id == key.run_id
        || last.event_id < 1
        || last.event_id >= first.event_id
        || !version_history::contains_item(remote, &last)
    {
        return Err(Error::invalid_argument("invalid replicated reset ancestor"));
    }
    if first.event_id == last.event_id + 1 {
        match first.event_type() {
            EventType::WorkflowTaskFailed => {
                let failed = WorkflowTaskFailedEventAttributes::of(first)?;
                if failed.cause() != WorkflowTaskFailedCause::ResetWorkflow
                    || failed.base_run_id != base.run_id
                    || failed.new_run_id != key.run_id
                    || failed.fork_event_version != last.version
                {
                    return Err(Error::invalid_argument(
                        "replicated reset failure does not match fork",
                    ));
                }
            }
            // Reset before the start of a scheduled task writes a synthetic start first.
            EventType::WorkflowTaskStarted => {}
            _ => {
                return Err(Error::invalid_argument(
                    "unexpected first replicated reset event",
                ));
            }
        }
    }
    Ok(())
}

impl WorkflowApi {
    pub(super) async fn replicated_reset(
        &self,
        key: &WorkflowKey,
        remote: &VersionHistory,
        base: BaseExecutionInfo,
        first_id: i64,
        time: crate::time::Time,
    ) -> Result<(MutableState, Write)> {
        let last = ancestor(&base);
        if first_id != last.event_id + 1 {
            return Err(Error::unavailable(
                "replicated reset is missing its first batch",
            ));
        }
        let shard = self.shard()?;
        let namespace = shard.services().namespaces.by_id(&key.namespace_id).await?;
        let record = shard
            .get_workflow_execution(WorkflowKeyRequest {
                shard_id: shard.shard_id(),
                namespace_id: key.namespace_id.clone(),
                workflow_id: key.workflow_id.clone(),
                run_id: base.run_id.clone(),
                archetype_id: workflow_archetype_id(),
            })
            .await?;
        let old = MutableState::from_record(
            shard.clone(),
            (self.settings)(&key.namespace_id),
            namespace.clone(),
            record.state,
            record.db_record_version,
        )?;
        // Do not replace a running execution or rewind a different current run.
        // The current-row comparison below also fences concurrent ownership changes.
        if old.is_running()
            || old.has_buffered_events()
            || !old.execution_info().transition_history.is_empty()
        {
            return Err(Error::NotPorted(
                "replicated reset needs a closed event-based predecessor",
            ));
        }
        let histories = old
            .execution_info()
            .version_histories
            .as_ref()
            .ok_or_else(|| Error::internal("reset base missing version histories"))?;
        let prefix = version_history::copy_until_lca(remote, &last)?;
        let branch = histories
            .histories
            .iter()
            .find(|branch| {
                version_history::contains_item(branch, &last)
                    && version_history::copy_until_lca(branch, &last)
                        .is_ok_and(|local| local.items == prefix.items)
            })
            .ok_or_else(|| Error::unavailable("replicated reset missing matching base branch"))?;
        let request_id = uuid::Uuid::new_v4().to_string();
        let mut rebuilt = self
            .replay(
                &shard,
                &namespace,
                ReplayPrefix {
                    workflow: key,
                    token: &branch.branch_token,
                    last,
                    request_id: &request_id,
                    time,
                },
            )
            .await?;
        rebuilt.restart_timeouts(&loader(shard.as_ref())).await?;
        let write = Write::Create {
            mode: CreateWorkflowMode::UpdateCurrent,
            previous_run_id: base.run_id.clone(),
            previous_last_write_version: old.last_write_version()?,
            check_run_already_exists: true,
        };
        rebuilt.set_base_run(base);
        Ok((rebuilt, write))
    }
}
