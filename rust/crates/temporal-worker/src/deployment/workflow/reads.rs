//! Read-only deployment activities. The provider owns version and Matching lookups.
use super::*;
mod discovery;
pub use discovery::VersionDiscovery;
use temporal_proto::temporal::{
    api::deployment::v1::WorkerDeploymentVersionInfo,
    server::api::deployment::v1::{
        DescribeVersionFromWorkerDeploymentActivityArgs as DescribeArgs,
        DescribeVersionFromWorkerDeploymentActivityResult as DescribeResult,
        IsVersionMissingTaskQueuesArgs as MissingArgs,
        IsVersionMissingTaskQueuesResult as MissingResult,
    },
};
use temporal_workflow::ActivityContext;

#[async_trait::async_trait]
pub trait VersionReader: Send + Sync {
    async fn describe_version(
        &self,
        ctx: ActivityContext,
        version: String,
        report_task_queue_stats: bool,
    ) -> Result<WorkerDeploymentVersionInfo, Error>;

    async fn is_version_missing_task_queues(
        &self,
        ctx: ActivityContext,
        previous: String,
        next: String,
    ) -> Result<bool, Error>;
}

fn invalid(error: value::DecodeError) -> Error {
    Error::application(error.to_string(), "InvalidArgument", true)
}

fn register_description<F, Fut>(registry: &mut Registry, describe: F)
where
    F: Fn(ActivityContext, String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<WorkerDeploymentVersionInfo, Error>> + Send + 'static,
{
    registry.activity("DescribeVersionFromWorkerDeployment", move |ctx, input| {
        let args = decode::<DescribeArgs>(input.as_ref()).map_err(invalid);
        let result = args.map(|args| describe(ctx, args.version));
        async move {
            let info = result?.await?;
            Ok(Some(encode(&DescribeResult {
                task_queue_infos: info.task_queue_infos,
            })))
        }
    });
}

/// The routing activity only needs task queue membership, without backlog stats.
pub(crate) fn register_discovery(registry: &mut Registry, discovery: VersionDiscovery) {
    let discovery = Arc::new(discovery);
    register_description(registry, move |ctx, version| {
        let discovery = discovery.clone();
        async move { discovery.describe_version(&ctx, &version).await }
    });
}

pub(crate) fn register(registry: &mut Registry, reader: Arc<dyn VersionReader>) {
    let describe = reader.clone();
    register_description(registry, move |ctx, version| {
        let reader = describe.clone();
        async move { reader.describe_version(ctx, version, false).await }
    });
    registry.activity("IsVersionMissingTaskQueues", move |ctx, input| {
        let reader = reader.clone();
        async move {
            let args: MissingArgs = decode(input.as_ref()).map_err(invalid)?;
            let missing = reader
                .is_version_missing_task_queues(
                    ctx,
                    args.prev_current_version,
                    args.new_current_version,
                )
                .await?;
            Ok(Some(encode(&MissingResult {
                is_missing_task_queues: missing,
            })))
        }
    });
}
