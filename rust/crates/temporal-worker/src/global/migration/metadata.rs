//! Read-only subset of the classic and sharded migration activity sets.
use super::Activities;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use temporal_namespace::Registry;
use temporal_proto::temporal::api::common::v1::Payloads;
use temporal_workflow::{ActivityContext, Error, value};

pub struct Metadata {
    namespaces: Arc<Registry>,
    history_shards: i32,
    scoped: bool,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Request {
    namespace: String,
}

#[derive(Serialize)]
struct Response<'a> {
    #[serde(rename = "ShardCount")]
    shard_count: i32,
    #[serde(rename = "NamespaceID")]
    namespace_id: &'a str,
}

impl Metadata {
    pub fn new(namespaces: Arc<Registry>, history_shards: i32) -> Result<Self, String> {
        if history_shards <= 0 {
            return Err("migration metadata requires a positive history shard count".into());
        }
        Ok(Self {
            namespaces,
            history_shards,
            scoped: false,
        })
    }

    pub(in crate::global) fn scoped(mut self) -> Self {
        self.scoped = true;
        self
    }
}

#[async_trait]
impl Activities for Metadata {
    async fn execute(
        &self,
        name: &str,
        ctx: ActivityContext,
        input: Option<Payloads>,
    ) -> Result<Option<Payloads>, Error> {
        if !matches!(name, "GetMetadata" | "ShardedGetMetadata") {
            return Err(Error::application(
                "unsupported metadata operation",
                "InvalidArgument",
                true,
            ));
        }
        let request: Request = value::from_json(value::first(input.as_ref()))
            .map_err(|err| Error::application(err.to_string(), "", false))?;
        if self.scoped
            && (ctx.info.is_local
                || request.namespace != ctx.info.namespace
                || input.as_ref().is_none_or(|p| p.payloads.len() != 1))
        {
            return Err(Error::application(
                "invalid migration metadata scope",
                "InvalidArgument",
                true,
            ));
        }
        let entry = self
            .namespaces
            .by_name(&request.namespace)
            .await
            .map_err(|err| crate::service_error(&err))?;
        Ok(Some(value::single(value::json(&Response {
            shard_count: self.history_shards,
            namespace_id: entry.id(),
        }))))
    }
}

/// The remote registration is read from the service cache. No remote client is needed.
pub struct TargetCluster {
    pub clusters: Arc<temporal_namespace::Metadata>,
    pub local_shards: Option<i32>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct TargetRequest {
    target_cluster_name: String,
}

#[async_trait]
impl Activities for TargetCluster {
    async fn execute(
        &self,
        name: &str,
        ctx: ActivityContext,
        input: Option<Payloads>,
    ) -> Result<Option<Payloads>, Error> {
        if name != "ShardedDescribeTargetCluster"
            || ctx.info.is_local
            || input.as_ref().is_none_or(|p| p.payloads.len() != 1)
        {
            return Err(Error::application(
                "unsupported target operation",
                "InvalidArgument",
                true,
            ));
        }
        let request: TargetRequest = value::from_json(value::first(input.as_ref()))
            .map_err(|err| Error::application(err.to_string(), "", false))?;
        let target = request.target_cluster_name;
        let quoted = temporal_common::go::strconv::quote(&target);
        let count = match self.local_shards {
            Some(local) => self
                .clusters
                .shard_count_with_startup_default(&target, local),
            None => self
                .clusters
                .all_cluster_info()
                .get(&target)
                .map(|info| info.shard_count),
        }
        .ok_or_else(|| {
            Error::application(
                format!("target cluster {quoted} not registered in cluster metadata"),
                "TargetClusterNotRegistered",
                true,
            )
        })?;
        if count <= 0 {
            return Err(Error::application(
                format!(
                    "target cluster {quoted} has non-positive ShardCount ({count}) in cluster metadata"
                ),
                "InvalidTargetShardCount",
                true,
            ));
        }
        Ok(Some(value::single(value::json(
            &serde_json::json!({"ShardCount": count}),
        ))))
    }
}
