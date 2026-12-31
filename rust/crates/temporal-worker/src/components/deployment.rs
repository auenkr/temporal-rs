//! Isolated deployment providers. A shared queue needs the full deployment activity set.
use super::*;
use crate::deployment::workflow::reads;
use temporal_proto::temporal::server::api::deployment::v1::{
    StartWorkerDeploymentRequest, StartWorkerDeploymentVersionRequest,
};
use temporal_workflow::{ActivityContext, Error, value};

pub(super) fn register_drainage(
    registry: &mut Registry,
    frontend: Arc<dyn WorkflowService>,
    namespace: String,
) {
    use temporal_proto::temporal::api::{
        deployment::v1::VersionDrainageInfo, enums::v1::VersionDrainageStatus,
        workflowservice::v1::CountWorkflowExecutionsRequest,
    };
    registry.activity("GetVersionDrainageStatus", move |ctx, input| {
        let frontend = frontend.clone();
        let namespace = namespace.clone();
        async move {
            let version = value::to_message(value::first(input.as_ref()))
                .map_err(|e| Error::application(e.to_string(), "InvalidArgument", true))?;
            let request = tonic::Request::new(CountWorkflowExecutionsRequest {
                namespace,
                query: crate::deployment::pinned_query(&version),
            });
            let response = tokio::select! {
                () = ctx.cancel.cancelled() => return Err(Error::canceled(None)),
                result = frontend.count_workflow_executions(request) =>
                    result.map_err(|e| Error::application(e.to_string(), "Internal", false))?,
            };
            let status = if response.into_inner().count == 0 {
                VersionDrainageStatus::Drained
            } else {
                VersionDrainageStatus::Draining
            };
            Ok(Some(value::single(value::message(&VersionDrainageInfo {
                status: status as i32,
                last_changed_time: None,
                last_checked_time: Some(std::time::SystemTime::now().into()),
            }))))
        }
    });
}

/// Both start directions are mandatory. Providers must simulate the calls without creating deployments.
#[async_trait]
pub trait MockDeploymentStarts: Send + Sync {
    fn reads(&self, _: reads::VersionDiscovery) -> Option<Arc<dyn reads::VersionReader>> {
        None
    }

    async fn parent(
        &self,
        ctx: ActivityContext,
        request: StartWorkerDeploymentRequest,
    ) -> Result<(), Error>;
    async fn version(
        &self,
        ctx: ActivityContext,
        request: StartWorkerDeploymentVersionRequest,
    ) -> Result<(), Error>;
}

pub(super) fn validate(name: &str) -> Result<(), String> {
    match name.strip_prefix("evals-deployment-") {
        Some(suffix) if !suffix.is_empty() && name.trim() == name => Ok(()),
        _ => Err("deployment probes require a dedicated evals-deployment- namespace".into()),
    }
}

pub(super) fn register(
    registry: &mut Registry,
    providers: Arc<dyn MockDeploymentStarts>,
    discovery: reads::VersionDiscovery,
) {
    crate::deployment::workflow::register_startup_probe(registry);
    if let Some(reader) = providers.reads(discovery) {
        reads::register(registry, reader);
    }
    let parent = providers.clone();
    registry.activity("StartWorkerDeploymentWorkflow", move |ctx, input| {
        let provider = parent.clone();
        async move {
            let request = value::to_message(value::first(input.as_ref()))
                .map_err(|e| Error::application(e.to_string(), "InvalidArgument", true))?;
            provider.parent(ctx, request).await?;
            Ok(None)
        }
    });
    registry.activity("StartWorkerDeploymentVersionWorkflow", move |ctx, input| {
        let provider = providers.clone();
        async move {
            let request = value::to_message(value::first(input.as_ref()))
                .map_err(|e| Error::application(e.to_string(), "InvalidArgument", true))?;
            provider.version(ctx, request).await?;
            Ok(None)
        }
    });
}

#[cfg(test)]
mod tests {
    #[test]
    fn dedicated_scope_only() {
        for name in [
            "default",
            "temporal-system",
            "evals-other",
            "evals-deployment-",
            "evals-deployment-a ",
        ] {
            assert!(super::validate(name).is_err());
        }
        assert!(super::validate("evals-deployment-test").is_ok());
    }
}
