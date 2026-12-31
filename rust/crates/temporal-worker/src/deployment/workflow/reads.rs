//! Read-only deployment activities. The provider owns version and Matching lookups.
use super::*;
mod discovery;
pub use discovery::VersionDiscovery;
use temporal_proto::temporal::{
    api::deployment::v1::WorkerDeploymentVersionInfo,
    server::api::{
        deployment::v1::{
            DescribeVersionFromWorkerDeploymentActivityArgs as DescribeArgs,
            DescribeVersionFromWorkerDeploymentActivityResult as DescribeResult,
            IsVersionMissingTaskQueuesArgs as MissingArgs,
            IsVersionMissingTaskQueuesResult as MissingResult,
        },
        matchingservice::v1::matching_service_server::MatchingService,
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

struct ScopedReader {
    discovery: VersionDiscovery,
    matching: Arc<dyn MatchingService>,
}

#[async_trait::async_trait]
impl VersionReader for ScopedReader {
    async fn describe_version(
        &self,
        ctx: ActivityContext,
        version: String,
        report_task_queue_stats: bool,
    ) -> Result<WorkerDeploymentVersionInfo, Error> {
        if report_task_queue_stats {
            return Err(Error::application(
                "deployment description does not report task queue stats",
                "InvalidArgument",
                true,
            ));
        }
        self.discovery.describe_version(&ctx, &version).await
    }

    async fn is_version_missing_task_queues(
        &self,
        ctx: ActivityContext,
        previous: String,
        next: String,
    ) -> Result<bool, Error> {
        self.discovery
            .missing_task_queues(&ctx, self.matching.as_ref(), &previous, &next)
            .await
    }
}

pub(crate) fn register_discovery(
    registry: &mut Registry,
    discovery: VersionDiscovery,
    matching: Arc<dyn MatchingService>,
) {
    register(
        registry,
        Arc::new(ScopedReader {
            discovery,
            matching,
        }),
    );
}

pub(crate) fn register(registry: &mut Registry, reader: Arc<dyn VersionReader>) {
    let describe = reader.clone();
    registry.activity("DescribeVersionFromWorkerDeployment", move |ctx, input| {
        let reader = describe.clone();
        async move {
            let args: DescribeArgs = decode(input.as_ref()).map_err(invalid)?;
            let info = reader.describe_version(ctx, args.version, false).await?;
            Ok(Some(encode(&DescribeResult {
                task_queue_infos: info.task_queue_infos,
            })))
        }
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
