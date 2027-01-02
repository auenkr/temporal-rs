//! Isolated migration status reads. No workflows or replication writes.
use super::*;
use std::collections::BTreeMap;
use temporal_common::primitives::DEFAULT_WORKER_TASK_QUEUE;
use temporal_proto::temporal::server::api::historyservice::v1::{
    GetReplicationStatusRequest, history_service_server::HistoryService,
};
use temporal_workflow::value;
use tonic::Request;

const CLASSIC: &str = "GetMaxReplicationTaskIDs";
const SHARDED: &str = "ShardedGetMaxReplicationTaskIDs";

pub(in crate::global) struct Reader(pub(in crate::global) Arc<dyn HistoryService>);

/// Use the same eval namespace and activity dispatch checks as the full binding.
/// These partial registries must stay separate from stock queue pollers.
pub fn registries(
    namespace: &str,
    history: Arc<dyn HistoryService>,
) -> Result<[(&'static str, Registry); 3], String> {
    read_registries(namespace, Arc::new(Reader(history)), CLASSIC, SHARDED)
}

pub(super) fn read_registries(
    namespace: &str,
    reader: Arc<dyn Activities>,
    classic_name: &'static str,
    sharded_name: &'static str,
) -> Result<[(&'static str, Registry); 3], String> {
    let bindings = Bindings::new(namespace, reader.clone(), reader)?;
    let mut default = Registry::new();
    let dedicated = [
        (MIGRATION_ACTIVITY_TASK_QUEUE, classic_name),
        (MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE, sharded_name),
    ]
    .map(|(queue, name)| {
        let mut registry = Registry::new();
        let provider = if name == classic_name {
            &bindings.classic
        } else {
            &bindings.sharded
        };
        bindings.activity(&mut default, name, provider);
        bindings.activity(&mut registry, name, provider);
        (queue, registry)
    });
    let [classic, sharded] = dedicated;
    Ok([(DEFAULT_WORKER_TASK_QUEUE, default), classic, sharded])
}

#[async_trait]
impl Activities for Reader {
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
                    "unsupported migration read",
                    "InvalidArgument",
                    true,
                ));
            }
        };
        if ctx.info.is_local
            || ctx.info.activity_type != name
            || (ctx.info.task_queue != DEFAULT_WORKER_TASK_QUEUE
                && ctx.info.task_queue != dedicated)
            || input.is_some_and(|args| !args.payloads.is_empty())
        {
            return Err(Error::application(
                "invalid migration watermark request",
                "InvalidArgument",
                true,
            ));
        }
        let mut req = Request::new(GetReplicationStatusRequest::default());
        CallerInfo::system(caller_type::PREEMPTABLE).apply(req.metadata_mut());
        let response = self
            .0
            .get_replication_status(req)
            .await
            .map_err(|status| crate::service_error(&status.into()))?
            .into_inner();
        // Go sorts JSON map keys as strings and the last occurrence of each shard wins.
        let ids: BTreeMap<String, i64> = response
            .shards
            .into_iter()
            .map(|s| (s.shard_id.to_string(), s.max_replication_task_id))
            .collect();
        Ok(Some(value::single(value::json(
            &serde_json::json!({"MaxReplicationTaskIds":ids}),
        ))))
    }
}

#[cfg(test)]
mod tests;
