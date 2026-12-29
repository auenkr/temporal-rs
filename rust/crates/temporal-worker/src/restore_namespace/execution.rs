//! One execution of a restore page. Share the rate limiter across all pages.
use super::{Job, completion::Lookup};
use crate::dlq::Dial;
use std::{sync::Arc, time::Duration};
use temporal_common::{
    error::{ErrorKind, ServiceError},
    headers::{CallerInfo, caller_type},
    metrics::{Handler, defs, tags},
    quotas::RateLimiter,
};
use temporal_namespace::{Namespace, Registry};
use temporal_proto::temporal::{
    api::common::v1::WorkflowExecution, server::api::adminservice::v1::RefreshWorkflowTasksRequest,
};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
mod tests;

pub struct ExecutionRefresher {
    pub(super) registry: Arc<dyn Lookup>,
    pub(super) admin: Dial,
    pub(super) limiter: Arc<dyn RateLimiter>,
    pub(super) metrics: Handler,
}

fn next_cluster<'a>(ns: &'a Namespace, done: &[String]) -> Option<&'a str> {
    let active = ns.active_cluster_name();
    if ns.is_on_cluster(active) && !done.iter().any(|c| c == active) {
        return Some(active);
    }
    ns.cluster_names()
        .iter()
        .find(|c| !done.contains(c))
        .map(String::as_str)
}

impl ExecutionRefresher {
    pub fn new(registry: Arc<Registry>, admin: Dial, limiter: Arc<dyn RateLimiter>) -> Self {
        Self {
            registry,
            admin,
            limiter,
            metrics: Handler::noop(),
        }
    }

    /// True means at least one cluster rejected the execution permanently.
    /// Cancellation discards the partial page, even after a terminal rejection.
    pub async fn refresh(
        &self,
        job: &Job,
        execution: &WorkflowExecution,
        archetype_id: u32,
        stop: &CancellationToken,
    ) -> Result<bool, temporal_workflow::Error> {
        tokio::select! {
            biased;
            () = stop.cancelled() => Err(temporal_workflow::Error::canceled(None)),
            result = self.run(job, execution, archetype_id) => result,
        }
    }

    async fn run(
        &self,
        job: &Job,
        execution: &WorkflowExecution,
        archetype_id: u32,
    ) -> Result<bool, temporal_workflow::Error> {
        let mut done = Vec::new();
        let mut skipped = false;
        let mut cluster = String::new();
        let mut delay = Duration::from_secs(1);
        loop {
            if let Ok(ns) = self.registry.lookup(&job.namespace_id).await {
                if ns.id() != job.namespace_id {
                    return Err(temporal_workflow::Error::application(
                        "namespace registry returned a different namespace",
                        "NamespaceRestoreStopped",
                        true,
                    ));
                }
                let Some(next) = next_cluster(&ns, &done) else {
                    return Ok(skipped);
                };
                if next != cluster {
                    cluster = next.to_owned();
                    delay = Duration::from_secs(1);
                }
                self.limiter
                    .wait_n(1, None)
                    .await
                    .map_err(|e| temporal_workflow::Error::application(e.to_string(), "", false))?;
                let result = self
                    .send(job, execution, archetype_id, &cluster, ns.name())
                    .await;
                match result.as_ref().err().map(ServiceError::kind) {
                    None | Some(ErrorKind::NotFound(_)) => {
                        done.push(cluster.clone());
                        continue;
                    }
                    Some(ErrorKind::DataLoss | ErrorKind::InvalidArgument) => {
                        // Go counts each rejecting cluster, but the page counts the execution once.
                        defs::NAMESPACE_RESTORE_SKIPPED_COUNT
                            .with(&self.metrics)
                            .record_with(1, &[tags::target_cluster(&cluster)]);
                        skipped = true;
                        done.push(cluster.clone());
                        continue;
                    }
                    Some(_) => defs::NAMESPACE_RESTORE_REFRESH_FAILURE_COUNT
                        .with(&self.metrics)
                        .record_with(1, &[tags::target_cluster(&cluster)]),
                }
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(60));
        }
    }

    async fn send(
        &self,
        job: &Job,
        execution: &WorkflowExecution,
        archetype_id: u32,
        cluster: &str,
        namespace: &str,
    ) -> Result<(), ServiceError> {
        let mut request = tonic::Request::new(RefreshWorkflowTasksRequest {
            namespace_id: job.namespace_id.clone(),
            execution: Some(execution.clone()),
            archetype_id,
            min_namespace_config_version: job.restore_version,
            ..Default::default()
        });
        CallerInfo::background(namespace, caller_type::PREEMPTABLE).apply(request.metadata_mut());
        (self.admin)(cluster)?
            .refresh_workflow_tasks(request)
            .await?;
        Ok(())
    }
}
