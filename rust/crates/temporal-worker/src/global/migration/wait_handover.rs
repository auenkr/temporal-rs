//! Read-only handover progress check. No namespace changes or remote connections.
use super::*;
use serde::Deserialize;
use std::collections::BTreeMap;
use temporal_common::primitives::DEFAULT_WORKER_TASK_QUEUE;
use temporal_proto::temporal::server::api::historyservice::v1::{
    ShardReplicationStatus, history_service_server::HistoryService,
};
use temporal_workflow::value;

const CLASSIC: &str = "WaitHandover";
const SHARDED: &str = "ShardedWaitHandover";

pub(in crate::global) struct Wait(
    pub(in crate::global) Arc<dyn HistoryService>,
    pub(in crate::global) Option<String>,
    pub(in crate::global) Option<Arc<State>>,
);

/// Isolated registries for one activity pair. Never attach to stock pollers.
pub fn registries(
    namespace: &str,
    history: Arc<dyn HistoryService>,
) -> Result<[(&'static str, Registry); 3], String> {
    watermarks::read_registries(
        namespace,
        Arc::new(Wait(history, None, None)),
        CLASSIC,
        SHARDED,
    )
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Params {
    shard_count: i32,
    remote_cluster: String,
    namespace: String,
}

impl Params {
    fn ready(&self, shards: Vec<ShardReplicationStatus>) -> Result<bool, Error> {
        // Shard movement can produce conflicting reports. Validate every report
        // before deduplication and keep the first one on equal acknowledgement.
        let mut latest = BTreeMap::new();
        for shard in shards {
            let id = shard.shard_id;
            let Some(progress) = shard.remote_clusters.get(&self.remote_cluster) else {
                return Err(Error::application(
                    format!(
                        "GetReplicationStatus response for shard {id} does not contains remote cluster {}",
                        self.remote_cluster
                    ),
                    "",
                    false,
                ));
            };
            let ack = progress.acked_task_id;
            if latest.get(&id).is_none_or(|(prev, _)| ack > *prev) {
                let target = shard
                    .handover_namespaces
                    .get(&self.namespace)
                    .map(|info| info.handover_replication_task_id);
                latest.insert(id, (ack, target));
            }
        }
        if usize::try_from(self.shard_count).ok() != Some(latest.len()) {
            return Err(Error::application(
                format!(
                    "GetReplicationStatus returns {} shards, expecting {}",
                    latest.len(),
                    self.shard_count
                ),
                "",
                false,
            ));
        }
        // Missing namespace information can be transient until the cache refreshes.
        Ok(latest
            .into_values()
            .all(|(ack, target)| target.is_some_and(|id| id.wrapping_sub(ack) <= 0)))
    }
}

#[async_trait]
impl Activities for Wait {
    async fn execute(
        &self,
        name: &str,
        ctx: ActivityContext,
        input: Option<Payloads>,
    ) -> Result<Option<Payloads>, Error> {
        let dedicated = match name {
            CLASSIC => MIGRATION_ACTIVITY_TASK_QUEUE,
            SHARDED => MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE,
            _ => {
                return Err(Error::application(
                    "unsupported migration wait",
                    "InvalidArgument",
                    true,
                ));
            }
        };
        if ctx.info.is_local
            || ctx.info.activity_type != name
            || (ctx.info.task_queue != DEFAULT_WORKER_TASK_QUEUE
                && ctx.info.task_queue != dedicated)
            || input.as_ref().is_none_or(|p| p.payloads.len() != 1)
        {
            return Err(Error::application(
                "invalid handover wait",
                "InvalidArgument",
                true,
            ));
        }
        let params: Params = value::from_json(value::first(input.as_ref()))
            .map_err(|err| Error::application(err.to_string(), "", false))?;

        // Only an explicitly pinned state group can observe a separate subject.
        if (self.2.is_none() && params.namespace != ctx.info.namespace)
            || self
                .1
                .as_ref()
                .is_some_and(|remote| remote != &params.remote_cluster)
        {
            return Err(Error::application(
                "handover namespace mismatch",
                "InvalidArgument",
                true,
            ));
        }
        if let Some(scope) = &self.2 {
            scope.check(&ctx.info.namespace, &params.namespace).await?;
        }
        let result = wait_replication::poll_status(
            &ctx,
            self.0.as_ref(),
            &params.remote_cluster,
            CallerInfo::new(params.namespace.clone(), caller_type::API, ""),
            |shards| params.ready(shards),
        )
        .await;
        if self.1.is_some() && ctx.cancel.is_cancelled() {
            return Err(Error::canceled(None));
        }
        if result.is_ok() {
            if let Some(scope) = &self.2 {
                scope.check(&ctx.info.namespace, &params.namespace).await?;
            }
        }
        result
    }
}
#[cfg(test)]
mod tests;
