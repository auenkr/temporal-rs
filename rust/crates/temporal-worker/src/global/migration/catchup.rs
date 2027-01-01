//! Read the target watermark once per attempt, then poll the local History service.
use super::Activities;
use crate::migration::CatchUpParams;
use async_trait::async_trait;
use std::{collections::HashMap, sync::Arc, time::Duration};
use temporal_common::{
    error::ServiceError,
    headers::{CallerInfo, caller_type},
};
use temporal_proto::temporal::{
    api::{
        common::v1::Payloads,
        workflowservice::v1::{DescribeNamespaceRequest, workflow_service_server::WorkflowService},
    },
    server::api::historyservice::v1::{
        GetReplicationStatusRequest, GetReplicationStatusResponse,
        history_service_server::HistoryService,
    },
};
use temporal_workflow::{ActivityContext, Error, value};
use tonic::Request;

#[derive(Clone)]
pub struct Catchup {
    pub frontend: Arc<dyn WorkflowService>,
    pub history: Arc<dyn HistoryService>,
}

fn rpc(err: tonic::Status) -> Error {
    crate::service_error(&ServiceError::from(err))
}

impl Catchup {
    async fn status(
        &self,
        caller: &CallerInfo,
        cluster: &str,
    ) -> Result<GetReplicationStatusResponse, Error> {
        let mut request = Request::new(GetReplicationStatusRequest {
            remote_clusters: vec![cluster.to_owned()],
        });
        caller.apply(request.metadata_mut());
        Ok(self
            .history
            .get_replication_status(request)
            .await
            .map_err(rpc)?
            .into_inner())
    }

    async fn wait(
        &self,
        ctx: &ActivityContext,
        params: CatchUpParams,
        allowed_target: Option<&str>,
    ) -> Result<(), Error> {
        let caller = CallerInfo::background(&params.namespace, caller_type::API);
        let mut request = Request::new(DescribeNamespaceRequest {
            namespace: params.namespace,
            ..Default::default()
        });
        caller.apply(request.metadata_mut());
        let desc = self
            .frontend
            .describe_namespace(request)
            .await
            .map_err(rpc)?
            .into_inner();
        let target = if params.target_cluster.is_empty() {
            desc.replication_config
                .unwrap_or_default()
                .active_cluster_name
        } else {
            params.target_cluster
        };
        if allowed_target.is_some_and(|allowed| allowed != target.as_str()) {
            return Err(Error::application(
                "catchup target mismatch",
                "InvalidArgument",
                true,
            ));
        }
        let mut required = HashMap::new();
        for shard in self.status(&caller, &target).await?.shards {
            if let Some(progress) = shard.remote_clusters.get(&target) {
                required.insert(shard.shard_id, progress.acked_task_id);
            }
        }
        let cluster = params.catchup_cluster;
        loop {
            let mut ready = true;
            for shard in self.status(&caller, &cluster).await?.shards {
                let id = shard.shard_id;
                let Some(progress) = shard.remote_clusters.get(&cluster) else {
                    return Err(Error::application(
                        format!(
                            "GetReplicationStatus response for shard {id} does not contains remote cluster {cluster}"
                        ),
                        "",
                        true,
                    ));
                };
                let ack = progress.acked_task_id;
                // Missing target progress is ready. Still inspect every shard for
                // missing catch-up progress, even after finding a lagging shard.
                if shard.max_replication_task_id.wrapping_sub(ack) > 0
                    && required.get(&id).is_some_and(|min| ack < *min)
                {
                    ready = false;
                }
            }
            if ready {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            ctx.heartbeat_and_wait().await;
        }
    }
}

pub(in crate::global) struct ScopedCatchup {
    pub(in crate::global) reader: Catchup,
    pub(in crate::global) cluster: String,
    pub(in crate::global) target: String,
}

#[async_trait]
impl Activities for ScopedCatchup {
    async fn execute(
        &self,
        name: &str,
        ctx: ActivityContext,
        input: Option<Payloads>,
    ) -> Result<Option<Payloads>, Error> {
        use temporal_common::primitives::{
            DEFAULT_WORKER_TASK_QUEUE, MIGRATION_ACTIVITY_TASK_QUEUE,
            MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE,
        };
        let invalid = || Error::application("invalid scoped catchup", "InvalidArgument", true);
        let queue = match name {
            "WaitCatchup" => MIGRATION_ACTIVITY_TASK_QUEUE,
            "ShardedWaitCatchup" => MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE,
            _ => return Err(invalid()),
        };
        if ctx.info.is_local
            || ctx.info.activity_type != name
            || (ctx.info.task_queue != DEFAULT_WORKER_TASK_QUEUE && ctx.info.task_queue != queue)
            || input.as_ref().is_none_or(|p| p.payloads.len() != 1)
        {
            return Err(invalid());
        }
        let params: CatchUpParams =
            value::from_json(value::first(input.as_ref())).map_err(|_| invalid())?;
        if params.namespace != ctx.info.namespace
            || params.catchup_cluster != self.cluster
            || (!params.target_cluster.is_empty() && params.target_cluster != self.target)
        {
            return Err(invalid());
        }
        tokio::select! {
            biased;
            ()=ctx.cancel.cancelled()=>Err(Error::canceled(None)),
            result=self.reader.wait(&ctx,params,Some(&self.target))=>result.map(|()|None),
        }
    }
}

#[async_trait]
impl Activities for Catchup {
    async fn execute(
        &self,
        name: &str,
        ctx: ActivityContext,
        input: Option<Payloads>,
    ) -> Result<Option<Payloads>, Error> {
        if !matches!(name, "WaitCatchup" | "ShardedWaitCatchup") {
            return Err(Error::application(
                "unsupported catchup operation",
                "InvalidArgument",
                true,
            ));
        }
        let params = value::from_json(value::first(input.as_ref()))
            .map_err(|err| Error::application(err.to_string(), "", false))?;
        tokio::select! {
            biased;
            // Go surfaces the canceled History call through the service error converter.
            () = ctx.cancel.cancelled() => Err(rpc(tonic::Status::cancelled("context canceled"))),
            result = self.wait(&ctx,params,None) => result.map(|()| None),
        }
    }
}
