//! Read-only pre-handover wait. No namespace changes or remote connections.
use super::*;
use serde::Deserialize;
use std::{collections::BTreeMap, time::Duration};
use temporal_common::primitives::DEFAULT_WORKER_TASK_QUEUE;
use temporal_proto::temporal::server::api::historyservice::v1::{
    GetReplicationStatusRequest, ShardReplicationStatus, history_service_server::HistoryService,
};
use temporal_workflow::value;
use tonic::Request;

const CLASSIC: &str = "WaitReplication";
const SHARDED: &str = "ShardedWaitReplication";

pub(in crate::global) struct Wait(
    pub(in crate::global) Arc<dyn HistoryService>,
    pub(in crate::global) Option<String>,
);

/// Isolated registries for one activity pair. Never attach to stock pollers.
pub fn registries(
    namespace: &str,
    history: Arc<dyn HistoryService>,
) -> Result<[(&'static str, Registry); 3], String> {
    watermarks::read_registries(namespace, Arc::new(Wait(history, None)), CLASSIC, SHARDED)
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Params {
    namespace: String,
    shard_count: i32,
    remote_cluster: String,
    allowed_lagging: i64,
    wait_for_task_ids: Option<BTreeMap<i32, i64>>,
    allowed_lagging_tasks: i64,
}

fn nanos(time: Option<&prost_types::Timestamp>) -> i128 {
    time.map_or(0, |t| {
        i128::from(t.seconds) * 1_000_000_000 + i128::from(t.nanos)
    })
}

impl Params {
    fn ready(&self, mut shards: Vec<ShardReplicationStatus>) -> Result<bool, Error> {
        if usize::try_from(self.shard_count).ok() != Some(shards.len()) {
            return Err(Error::application(
                format!(
                    "GetReplicationStatus returns {} shards, expecting {}",
                    shards.len(),
                    self.shard_count
                ),
                "",
                false,
            ));
        }
        shards.sort_by_key(|s| s.shard_id);
        let mut ready = true;
        for shard in shards {
            let id = shard.shard_id;
            let progress=shard.remote_clusters.get(&self.remote_cluster).ok_or_else(||Error::application(format!("GetReplicationStatus response for shard {id} does not contains remote cluster {}",self.remote_cluster),"",false))?;
            let ack = progress.acked_task_id;
            let max = shard.max_replication_task_id;
            let ack_time = nanos(progress.acked_task_visibility_time.as_ref());
            if max > 0 && ack == 0 && ack_time == 0 {
                ready = false;
                continue;
            }
            let required = self
                .wait_for_task_ids
                .as_ref()
                .and_then(|m| m.get(&id))
                .copied()
                .unwrap_or_default();
            // Go time.Time.Sub saturates at the limits of time.Duration.
            let lag = (nanos(shard.max_replication_task_visibility_time.as_ref()) - ack_time)
                .clamp(i128::from(i64::MIN), i128::from(i64::MAX));
            let within = max.wrapping_sub(ack) <= self.allowed_lagging_tasks
                || lag <= i128::from(self.allowed_lagging);
            // Continue after a lagging shard so missing progress still fails the attempt.
            ready &= max == ack || (ack >= required && within);
        }
        Ok(ready)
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
                "invalid replication wait",
                "InvalidArgument",
                true,
            ));
        }
        let params: Params = value::from_json(value::first(input.as_ref()))
            .map_err(|err| Error::application(err.to_string(), "", false))?;
        if let Some(remote) = &self.1 {
            if params.namespace != ctx.info.namespace || remote != &params.remote_cluster {
                return Err(Error::application(
                    "migration wait scope mismatch",
                    "InvalidArgument",
                    true,
                ));
            }
        }
        let result = poll_status(
            &ctx,
            self.0.as_ref(),
            &params.remote_cluster,
            CallerInfo::system(caller_type::PREEMPTABLE),
            |shards| params.ready(shards),
        )
        .await;
        if self.1.is_some() && ctx.cancel.is_cancelled() {
            return Err(Error::canceled(None));
        }
        result
    }
}

pub(super) async fn poll_status(
    ctx: &ActivityContext,
    history: &dyn HistoryService,
    remote: &str,
    caller: CallerInfo,
    ready: impl Fn(Vec<ShardReplicationStatus>) -> Result<bool, Error> + Send + Sync,
) -> Result<Option<Payloads>, Error> {
    let wait = async {
        loop {
            let mut request = Request::new(GetReplicationStatusRequest {
                remote_clusters: vec![remote.to_owned()],
            });
            caller.apply(request.metadata_mut());
            let resp = history
                .get_replication_status(request)
                .await
                .map_err(|status| crate::service_error(&status.into()))?;
            if ready(resp.into_inner().shards)? {
                return Ok(None);
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            ctx.heartbeat_and_wait().await;
        }
    };
    tokio::select! {
        biased;
        () = ctx.cancel.cancelled() => Err(crate::service_error(&tonic::Status::cancelled("context canceled").into())),
        result = wait => result,
    }
}
#[cfg(test)]
mod tests;
