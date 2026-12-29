//! Isolated startup probes only. A shared queue needs the full deployment activity set.
use super::*;
use crate::deployment::workflow::reads;
use temporal_proto::temporal::server::api::deployment::v1::{
    StartWorkerDeploymentRequest, StartWorkerDeploymentVersionRequest,
};
use temporal_workflow::{ActivityContext, Error, value};

mod ramp;
use temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::MatchingService;

/// Both start directions are mandatory. Providers must simulate the calls without creating deployments.
#[async_trait]
pub trait MockDeploymentStarts: Send + Sync {
    /// Only recording Matching doubles may be supplied to this isolated probe.
    fn ramp_recorder(&self) -> Option<Arc<dyn MatchingService>> {
        None
    }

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
    namespace: &Namespace,
) {
    crate::deployment::workflow::register_startup_probe(registry);
    if let Some(reader) = providers.reads(discovery) {
        if let Some(recorder) = providers.ramp_recorder() {
            ramp::register(
                registry,
                reader.clone(),
                recorder,
                namespace.name(),
                namespace.id(),
            );
        }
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
