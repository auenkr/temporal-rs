// Injected only in the Actions checkout. Neither callback has a service client.
use temporal_proto::temporal::server::api::deployment::v1::{
    StartWorkerDeploymentRequest, StartWorkerDeploymentVersionRequest,
};
use temporal_worker::components::MockDeploymentStarts;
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
