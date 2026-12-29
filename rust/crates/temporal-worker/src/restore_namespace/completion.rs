//! Explicit composition only. A refresh implementation is required before registration.
use super::{Error, Job, RestoreActivities, Stats};
use crate::{dlq::Dial, service_error};
use async_trait::async_trait;
use std::sync::Arc;
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_namespace::{Namespace, Registry};
use temporal_proto::temporal::{
    api::enums::v1::NamespaceRestoreState as State,
    server::api::adminservice::v1::CloseNamespaceRestoreRequest,
};
use temporal_workflow::ActivityContext;

#[cfg(test)]
mod tests;

#[async_trait]
pub trait RefreshExecutions: Send + Sync {
    async fn refresh(&self, ctx: ActivityContext, job: Job) -> Result<Stats, Error>;
}

#[async_trait]
pub(super) trait Lookup: Send + Sync {
    async fn lookup(&self, id: &str) -> Result<Arc<Namespace>, ServiceError>;
}

#[async_trait]
impl Lookup for Registry {
    async fn lookup(&self, id: &str) -> Result<Arc<Namespace>, ServiceError> {
        self.by_id(id).await
    }
}

pub struct Provider {
    registry: Arc<dyn Lookup>,
    admin: Dial,
    current: String,
    refresh: Arc<dyn RefreshExecutions>,
}

fn stopped(message: impl Into<String>) -> Error {
    Error::application(message, "NamespaceRestoreStopped", true)
}

impl Provider {
    pub fn new(
        registry: Arc<Registry>,
        admin: Dial,
        current: String,
        refresh: Arc<dyn RefreshExecutions>,
    ) -> Self {
        Self {
            registry,
            admin,
            current,
            refresh,
        }
    }

    async fn close(&self, job: &Job, cluster: &str, state: State) -> Result<(), ServiceError> {
        let client = (self.admin)(cluster)?;
        client
            .close_namespace_restore(tonic::Request::new(CloseNamespaceRestoreRequest {
                namespace_id: job.namespace_id.clone(),
                restore_id: job.restore_id.clone(),
                state: state as i32,
            }))
            .await?;
        Ok(())
    }

    async fn finish(&self, job: &Job) -> Result<(), Error> {
        // The first lookup only recognizes retries of this exact completed restore.
        if let Ok(ns) = self.registry.lookup(&job.namespace_id).await
            && ns
                .info()
                .restore_info
                .as_ref()
                .is_some_and(|r| r.restore_id == job.restore_id && r.state() == State::Completed)
        {
            return Ok(());
        }
        let ns = self.registry.lookup(&job.namespace_id).await.map_err(|e| {
            if matches!(e.kind(), ErrorKind::NamespaceNotFound(_)) {
                stopped("namespace not found").with_cause(service_error(&e))
            } else {
                service_error(&e)
            }
        })?;
        if ns.config_version() < job.restore_version {
            return Err(Error::application(
                format!(
                    "namespace registry is behind the restore: config version {}, restore version {}",
                    ns.config_version(),
                    job.restore_version
                ),
                "",
                false,
            ));
        }
        let restore = ns.info().restore_info.clone().unwrap_or_default();
        if restore.restore_id != job.restore_id {
            return Err(stopped(format!(
                "restore {} was superseded by restore {}",
                job.restore_id, restore.restore_id
            )));
        }
        if restore.state() != State::Running {
            return Err(stopped(format!(
                "restore {} is {:?}",
                job.restore_id,
                restore.state()
            )));
        }
        let active = ns.active_cluster_name();
        if active != self.current {
            if let Err(e) = self.close(job, active, State::Failed).await
                && !matches!(e.kind(), ErrorKind::FailedPrecondition)
            {
                return Err(service_error(&e));
            }
            return Err(stopped(format!(
                "cluster {} is no longer active for namespace {}",
                self.current,
                ns.name()
            )));
        }
        self.close(job, active, State::Completed)
            .await
            .map_err(|e| {
                if matches!(e.kind(), ErrorKind::FailedPrecondition) {
                    stopped(e.message()).with_cause(service_error(&e))
                } else {
                    service_error(&e)
                }
            })
    }
}

#[async_trait]
impl RestoreActivities for Provider {
    async fn refresh(&self, ctx: ActivityContext, job: Job) -> Result<Stats, Error> {
        self.refresh.refresh(ctx, job).await
    }

    async fn complete(&self, ctx: ActivityContext, job: Job) -> Result<(), Error> {
        tokio::select! {
            () = ctx.cancel.cancelled() => Err(Error::canceled(None)),
            result = self.finish(&job) => result,
        }
    }
}
