// Injected only in the Actions checkout. Only the read provider uses Matching.
use std::sync::Arc;
use temporal_proto::temporal::api::common::v1::Payload;
use temporal_proto::temporal::api::deployment::v1::WorkerDeploymentVersionInfo;
use temporal_proto::temporal::server::api::deployment::v1::{
    StartWorkerDeploymentRequest, StartWorkerDeploymentVersionRequest,
};
use temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::MatchingService;
use temporal_worker::components::MockDeploymentStarts;
use temporal_worker::deployment::workflow::reads::{VersionDiscovery, VersionReader};
use temporal_workflow::{ActivityContext, Error};

#[derive(Clone)]
pub(super) struct Mock(pub String, pub Arc<dyn MatchingService>);

impl Mock {
    fn check(&self, ctx: &ActivityContext, name: &str) -> Result<(), Error> {
        if ctx.info.namespace != self.0
            || ctx.info.attempt != 1
            || name != "probe"
            || ctx.info.is_local
        {
            return Err(Error::application(
                "invalid probe scope",
                "InvalidArgument",
                true,
            ));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl MockDeploymentStarts for Mock {
    fn reads(&self, discovery: VersionDiscovery) -> Option<Arc<dyn VersionReader>> {
        Some(Arc::new(Reads(self.clone(), discovery)))
    }

    async fn parent(
        &self,
        ctx: ActivityContext,
        request: StartWorkerDeploymentRequest,
    ) -> Result<(), Error> {
        self.check(&ctx, &request.deployment_name)?;
        if request.request_id.is_empty() {
            return Err(Error::application(
                "missing request",
                "InvalidArgument",
                true,
            ));
        }
        Ok(())
    }
    async fn version(
        &self,
        ctx: ActivityContext,
        request: StartWorkerDeploymentVersionRequest,
    ) -> Result<(), Error> {
        self.check(&ctx, &request.deployment_name)?;
        if request.identity != "fixture"
            || request.request_id != "request-1"
            || request.build_id != "build"
        {
            return Err(Error::application(
                "unexpected version",
                "InvalidArgument",
                true,
            ));
        }
        Ok(())
    }
}

struct Reads(Mock, VersionDiscovery);

fn payload(tag: &[u8], data: &[u8]) -> Payload {
    Payload {
        metadata: [("tag".into(), tag.to_vec().into())].into(),
        data: data.to_vec().into(),
        ..Default::default()
    }
}

#[async_trait::async_trait]
impl VersionReader for Reads {
    async fn describe_version(
        &self,
        ctx: ActivityContext,
        version: String,
        report_task_queue_stats: bool,
    ) -> Result<WorkerDeploymentVersionInfo, Error> {
        self.0.check(&ctx, "probe")?;
        if report_task_queue_stats {
            return Err(Error::application(
                "invalid describe",
                "InvalidArgument",
                true,
            ));
        }
        let info = self.1.describe_version(&ctx, &version).await?;
        let configured = version.starts_with("probe.read.") || version.starts_with("probe:read.");
        let valid = match &info.compute_config {
            None => !configured,
            Some(config) => {
                configured
                    && config.scaling_groups.len() == 1
                    && config.scaling_groups.get("primary").is_some_and(|group| {
                        let low = &[1, 2, 3];
                        let high = &[255, 0, 128];
                        group.task_queue_types == [1, 2]
                            && group.region_ids == ["fixture"]
                            && group.provider.as_ref().is_some_and(|p| {
                                p.r#type == "fixture-provider"
                                    && p.details == Some(payload(low, high))
                            })
                            && group.scaler.as_ref().is_some_and(|s| {
                                s.r#type == "fixture-scaler"
                                    && s.details == Some(payload(high, low))
                            })
                    })
            }
        };
        if !valid {
            return Err(Error::application("controller mismatch", "Fixture", true));
        }
        Ok(info)
    }

    async fn is_version_missing_task_queues(
        &self,
        ctx: ActivityContext,
        previous: String,
        next: String,
    ) -> Result<bool, Error> {
        self.0.check(&ctx, "probe")?;
        self.1
            .missing_task_queues(&ctx, self.0.1.as_ref(), &previous, &next)
            .await
    }
}
