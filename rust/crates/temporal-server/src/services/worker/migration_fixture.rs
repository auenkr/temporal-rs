//! Isolated service probe. Only namespace and cluster metadata can use a real reader.
use async_trait::async_trait;
use std::sync::Arc;
use temporal_common::primitives::{
    DEFAULT_WORKER_TASK_QUEUE, MIGRATION_ACTIVITY_TASK_QUEUE, MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE,
};
use temporal_proto::temporal::api::common::v1::Payloads;
use temporal_worker::global::{
    Global,
    migration::{Activities, Metadata, TargetCluster},
};
use temporal_workflow::{ActivityContext, Error, value};

pub(super) fn bind(global: Global, shared: &super::Shared) -> Result<Global, String> {
    let metadata = Arc::new(Metadata::new(
        shared.namespaces.clone(),
        shared.config.persistence.num_history_shards,
    )?);
    global.with_migration(
        Arc::new(Probe(MIGRATION_ACTIVITY_TASK_QUEUE, metadata.clone(), None)),
        Arc::new(Probe(
            MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE,
            metadata,
            Some(TargetCluster(shared.cluster.clone())),
        )),
    )
}

struct Probe(&'static str, Arc<Metadata>, Option<TargetCluster>);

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
