//! Isolated read-only migration probes. Lag fixtures can only use a loopback endpoint.
use async_trait::async_trait;
use std::sync::Arc;
use temporal_common::primitives::{
    DEFAULT_WORKER_TASK_QUEUE, MIGRATION_ACTIVITY_TASK_QUEUE, MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE,
};
use temporal_proto::temporal::api::common::v1::Payloads;
use temporal_worker::global::{
    Global,
    migration::{Activities, Catchup, Metadata, TargetCluster},
};
use temporal_workflow::{ActivityContext, Error, value};

pub(super) fn bind(global: Global, shared: &super::Shared) -> Result<Global, String> {
    let metadata = Arc::new(Metadata::new(
        shared.namespaces.clone(),
        shared.config.persistence.num_history_shards,
    )?);
    let lag = std::env::var("TEMPORAL_WORKER_MIGRATION_STATUS_PORT")
        .ok()
        .map(|raw| {
            let port = raw
                .parse::<std::num::NonZeroU16>()
                .map_err(|e| e.to_string())?;
            let endpoint =
                tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
                    .map_err(|e| e.to_string())?;
            Ok::<_, String>(Catchup {
                frontend: shared.clients.frontend(),
                history: Arc::new(StatusReader(HistoryServiceClient::new(
                    endpoint.connect_lazy(),
                ))),
            })
        })
        .transpose()?;
    global.with_migration(
        Arc::new(Probe(
            MIGRATION_ACTIVITY_TASK_QUEUE,
            metadata.clone(),
            None,
            lag.clone(),
        )),
        Arc::new(Probe(
            MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE,
            metadata,
            Some(TargetCluster {
                clusters: shared.cluster.clone(),
                local_shards: None,
            }),
            lag,
        )),
    )
}

struct Probe(
    &'static str,
    Arc<Metadata>,
    Option<TargetCluster>,
    Option<Catchup>,
);

#[async_trait]
impl Activities for Probe {
    async fn execute(
        &self,
        name: &str,
        ctx: ActivityContext,
        input: Option<Payloads>,
    ) -> Result<Option<Payloads>, Error> {
        let info = &ctx.info;
        let invalid = || Error::application("unexpected migration probe", "Fixture", true);
        let body: serde_json::Value =
            value::from_json(value::first(input.as_ref())).map_err(|_| invalid())?;
        if info.workflow_type == "migration-routing-probe"
            && !info.is_local
            && info.task_queue == self.0
        {
            if name == "ShardedWaitCatchup"
                && self.0 == MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE
                && body["Namespace"] == info.namespace
                && info.namespace.starts_with("evals-migration-")
            {
                return self
                    .3
                    .as_ref()
                    .ok_or_else(invalid)?
                    .execute(name, ctx, input)
                    .await;
            }
            if name == "ShardedDescribeTargetCluster"
                && body["TargetClusterName"]
                    .as_str()
                    .is_some_and(|s| s.is_empty() || s.starts_with("evals-migration-"))
            {
                return self
                    .2
                    .as_ref()
                    .ok_or_else(invalid)?
                    .execute(name, ctx, input)
                    .await;
            }
            if let Some(ns) = body["Namespace"].as_str()
                && (ns.is_empty() || ns.starts_with("evals-migration-data-"))
            {
                return self.1.execute(name, ctx, input).await;
            }
            let shards = match (self.0, name) {
                (MIGRATION_ACTIVITY_TASK_QUEUE, "GetMetadata") => 4,
                (MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE, "ShardedGetMetadata") => 32,
                _ => return Err(invalid()),
            };
            match (body["Namespace"].as_str(), info.attempt) {
                (Some("mock-retry"), 1) => {
                    return Err(Error::application("retry once", "RetryOnce", false));
                }
                (Some("mock-retry"), 2) | (Some("mock-success"), 1) => (),
                _ => return Err(invalid()),
            }
            return Ok(Some(value::single(value::json(&serde_json::json!({
                "NamespaceID": self.0, "ShardCount": shards
            })))));
        }
        if !info.is_local
            && info.workflow_type == "catchup"
            && info.task_queue == DEFAULT_WORKER_TASK_QUEUE
            && body["Namespace"]
                .as_str()
                .is_some_and(|s| s.starts_with("evals-migration-"))
        {
            return match name {
                "EmitNamespaceMigrationWorkflowLifecycle" => Ok(None),
                "WaitCatchup" => {
                    self.3
                        .as_ref()
                        .ok_or_else(invalid)?
                        .execute(name, ctx, input)
                        .await
                }
                _ => Err(invalid()),
            };
        }
        if info.is_local
            || info.workflow_type != "catchup"
            || info.task_queue != DEFAULT_WORKER_TASK_QUEUE
            || body["Namespace"] != "mock-tenant"
        {
            return Err(invalid());
        }
        match name {
            "EmitNamespaceMigrationWorkflowLifecycle" if info.attempt == 1 => Ok(None),
            "WaitCatchup" if body["CatchupCluster"] == "mock-west" => {
                match (body["TargetCluster"].as_str(), info.attempt) {
                    (Some("retry"), 1) => Err(Error::application("retry once", "RetryOnce", false)),
                    (Some("retry"), 2) | (Some("success"), 1) => Ok(None),
                    _ => Err(invalid()),
                }
            }
            _ => Err(invalid()),
        }
    }
}

use temporal_proto::temporal::server::api::historyservice::v1::{
    GetReplicationStatusRequest, GetReplicationStatusResponse,
    history_service_client::HistoryServiceClient, history_service_server::HistoryService,
};

struct StatusReader(HistoryServiceClient<tonic::transport::Channel>);

#[tonic::async_trait]
impl HistoryService for StatusReader {
    async fn get_replication_status(
        &self,
        request: tonic::Request<GetReplicationStatusRequest>,
    ) -> Result<tonic::Response<GetReplicationStatusResponse>, tonic::Status> {
        self.0.clone().get_replication_status(request).await
    }
}
