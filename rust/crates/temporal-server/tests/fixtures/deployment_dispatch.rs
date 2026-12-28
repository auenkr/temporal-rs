// Injected only in the Actions checkout. Neither callback has a service client.
use std::sync::Arc;
use temporal_proto::temporal::api::{
    deployment::v1::{
        WorkerDeploymentVersionInfo, worker_deployment_version_info::VersionTaskQueueInfo,
    },
    enums::v1::TaskQueueType,
};
use temporal_proto::temporal::server::api::deployment::v1::{
    StartWorkerDeploymentRequest, StartWorkerDeploymentVersionRequest,
};
use temporal_worker::components::MockDeploymentStarts;
use temporal_worker::deployment::workflow::reads::VersionReader;
use temporal_workflow::{ActivityContext, Error};

pub(super) struct Mock(pub String);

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
    fn reads(&self) -> Option<Arc<dyn VersionReader>> {
        Some(Arc::new(Mock(self.0.clone())))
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

#[async_trait::async_trait]
impl VersionReader for Mock {
    async fn describe_version(
        &self,
        ctx: ActivityContext,
        version: String,
        report_task_queue_stats: bool,
    ) -> Result<WorkerDeploymentVersionInfo, Error> {
        self.check(&ctx, "probe")?;
        if report_task_queue_stats || version != "probe.build" {
            return Err(Error::application(
                "invalid describe",
                "InvalidArgument",
                true,
            ));
        }
        let task_queue_infos = [TaskQueueType::Workflow, TaskQueueType::Activity]
            .into_iter()
            .map(|kind| VersionTaskQueueInfo {
                name: "probe-queue".into(),
                r#type: kind as i32,
            })
            .collect();
        Ok(WorkerDeploymentVersionInfo {
            task_queue_infos,
            ..Default::default()
        })
    }

    async fn is_version_missing_task_queues(
        &self,
        ctx: ActivityContext,
        previous: String,
        next: String,
    ) -> Result<bool, Error> {
        self.check(&ctx, "probe")?;
        match (previous.as_str(), next.as_str()) {
            ("probe.build", "probe.missing") => Ok(true),
            ("probe.build", "probe.present") => Ok(false),
            _ => Err(Error::application("invalid pair", "InvalidArgument", true)),
        }
    }
}
