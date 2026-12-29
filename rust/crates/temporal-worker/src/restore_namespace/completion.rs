//! Explicit composition only. A refresh implementation is required before registration.
use super::{Error, Job, RestoreActivities, Stats, pages::Pages};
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
    pub(super) registry: Arc<dyn Lookup>,
    pub(super) admin: Dial,
    pub(super) current: String,
    pub(super) refresh: Refresh,
}

pub(super) enum Refresh {
    Injected(Arc<dyn RefreshExecutions>),
    Pages(Pages),
}

fn stopped(message: impl Into<String>) -> Error {
    Error::application(message, "NamespaceRestoreStopped", true)
}

impl Provider {
    /// Scope validation and restore execution must agree on missing namespaces.
    pub fn lookup_error(e: ServiceError) -> Error {
        if matches!(e.kind(), ErrorKind::NamespaceNotFound(_)) {
            stopped("namespace not found").with_cause(service_error(&e))
        } else {
            service_error(&e)
        }
    }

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
            refresh: Refresh::Injected(refresh),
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
            && ns.id() == job.namespace_id
            && ns
                .info()
                .restore_info
                .as_ref()
                .is_some_and(|r| r.restore_id == job.restore_id && r.state() == State::Completed)
        {
            return Ok(());
        }
        self.check_running(job, false).await?;
        self.close(job, &self.current, State::Completed)
            .await
            .map_err(|e| {
                if matches!(e.kind(), ErrorKind::FailedPrecondition) {
                    stopped(e.message()).with_cause(service_error(&e))
                } else {
                    service_error(&e)
                }
            })
    }

    // Only the initial refresh wait may defer a stale registry read.
    pub(super) async fn check_running(
        &self,
        job: &Job,
        allow_lag: bool,
    ) -> Result<Option<Arc<Namespace>>, Error> {
        let ns = self
            .registry
            .lookup(&job.namespace_id)
            .await
            .map_err(Self::lookup_error)?;
        if ns.id() != job.namespace_id {
            return Err(stopped("namespace registry returned a different namespace"));
        }
        if ns.config_version() < job.restore_version {
            if allow_lag {
                return Ok(None);
            }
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
        Ok(Some(ns))
    }
}

#[async_trait]
impl RestoreActivities for Provider {
    async fn refresh(&self, ctx: ActivityContext, job: Job) -> Result<Stats, Error> {
        match &self.refresh {
            Refresh::Injected(refresh) => refresh.refresh(ctx, job).await,
            Refresh::Pages(pages) => {
                pages.check_scope(&job)?;
                tokio::select! {
                    biased;
                    () = ctx.cancel.cancelled() => Err(Error::canceled(None)),
                    result = pages.run(self, &ctx, &job) => result,
                }
            }
        }
    }

    async fn complete(&self, ctx: ActivityContext, job: Job) -> Result<(), Error> {
        if let Refresh::Pages(pages) = &self.refresh {
            pages.check_scope(&job)?;
        }
        tokio::select! {
            biased;
            () = ctx.cancel.cancelled() => Err(Error::canceled(None)),
            result = self.finish(&job) => result,
        }
    }
}
