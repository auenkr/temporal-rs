//! What workers say about their version and their sessions.

use temporal_common::{
    error::ServiceError,
    metrics::{Tag, defs::DEPRECATED_WORKER_VERSIONING_POLL_COUNTER},
};
use temporal_proto::temporal::{
    api::{
        common::v1::{WorkerVersionCapabilities, WorkerVersionStamp},
        deployment::v1::WorkerDeploymentOptions,
        enums::v1::{TaskQueueKind, WorkerVersioningMode},
        session::v1::{WorkerSessionOptions, worker_session_options::Admission},
        taskqueue::v1::TaskQueue,
    },
    server::api::deployment::v1::WorkerDeploymentVersion,
};
use temporal_worker_versioning::version;

use super::{Context, WorkflowHandler};
use crate::errors;

/// The build ID of a worker as in the versioning before worker deployments.
#[derive(Clone, Copy, Default)]
pub(super) struct BuildId<'a> {
    id: &'a str,
    use_versioning: bool,
}

impl<'a> From<Option<&'a WorkerVersionStamp>> for BuildId<'a> {
    fn from(stamp: Option<&'a WorkerVersionStamp>) -> Self {
        stamp.map_or_else(Self::default, |stamp| Self {
            id: &stamp.build_id,
            use_versioning: stamp.use_versioning,
        })
    }
}

impl<'a> From<Option<&'a WorkerVersionCapabilities>> for BuildId<'a> {
    fn from(capabilities: Option<&'a WorkerVersionCapabilities>) -> Self {
        capabilities.map_or_else(Self::default, |capabilities| Self {
            id: &capabilities.build_id,
            use_versioning: capabilities.use_versioning,
        })
    }
}

fn is_versioned(deployment: Option<&WorkerDeploymentOptions>) -> bool {
    deployment.is_some_and(|d| d.worker_versioning_mode() == WorkerVersioningMode::Versioned)
}

fn is_sticky(task_queue: Option<&TaskQueue>) -> bool {
    task_queue.is_some_and(|task_queue| task_queue.kind() == TaskQueueKind::Sticky)
}

/// The deprecated kind of versioning that a poll uses, as in the tags of metrics.
fn deprecated_versioning(
    capabilities: Option<&WorkerVersionCapabilities>,
    deployment: Option<&WorkerDeploymentOptions>,
) -> Option<&'static str> {
    let capabilities = capabilities.filter(|c| c.use_versioning && !is_versioned(deployment))?;
    Some(if capabilities.deployment_series_name.is_empty() {
        "v0.1_or_v0.2"
    } else {
        "v0.3"
    })
}

/// What a poll says about its worker.
#[derive(Clone, Copy)]
pub(super) struct Poller<'a> {
    pub namespace: &'a str,
    pub task_queue: Option<&'a TaskQueue>,
    pub capabilities: Option<&'a WorkerVersionCapabilities>,
    pub deployment: Option<&'a WorkerDeploymentOptions>,
}

impl WorkflowHandler {
    pub(super) fn validate_poll_versioning(
        &self,
        context: &Context,
        poller: Poller<'_>,
    ) -> Result<(), ServiceError> {
        if let Some(version) = deprecated_versioning(poller.capabilities, poller.deployment) {
            let blocked = self.polls.block_old_versioning.value(poller.namespace);
            if let Some(info) = context.info() {
                let tags = [
                    Tag::new("worker_versioning_version", version),
                    Tag::new("action_type", if blocked { "blocked" } else { "allowed" }),
                ];
                DEPRECATED_WORKER_VERSIONING_POLL_COUNTER
                    .with(&info.metrics)
                    .record_with(1, &tags);
            }
            if blocked {
                return Err(errors::old_versioning_poller_not_allowed());
            }
        }
        self.validate_versioning(
            poller.namespace,
            poller.capabilities.into(),
            poller.deployment,
            poller.task_queue,
        )
    }

    pub(super) fn validate_versioning(
        &self,
        namespace: &str,
        build_id: BuildId<'_>,
        deployment: Option<&WorkerDeploymentOptions>,
        task_queue: Option<&TaskQueue>,
    ) -> Result<(), ServiceError> {
        if build_id.use_versioning && !self.limits.old_worker_versioning.value(namespace) {
            return Err(errors::worker_versioning_not_allowed());
        }
        let normal_name = task_queue.map_or("", |task_queue| &task_queue.normal_name);
        if is_sticky(task_queue)
            && normal_name.is_empty()
            && (build_id.use_versioning || deployment.is_some())
        {
            return Err(errors::use_versioning_without_normal_name());
        }
        if build_id.use_versioning && build_id.id.is_empty() {
            return Err(errors::use_versioning_without_build_id());
        }
        let length = i64::try_from(build_id.id.len()).unwrap_or(i64::MAX);
        if length > self.limits.max_build_id_size.get() {
            return Err(errors::build_id_too_long());
        }
        let Some(deployment) = deployment.filter(|_| is_versioned(deployment)) else {
            // Unversioned workers do not have to name a deployment.
            return Ok(());
        };
        if deployment.deployment_name.is_empty() || deployment.build_id.is_empty() {
            return Err(errors::deployment_options_not_set());
        }
        let version = WorkerDeploymentVersion {
            deployment_name: deployment.deployment_name.clone(),
            build_id: deployment.build_id.clone(),
        };
        version::validate(Some(&version), self.limits.max_id_length.get())
    }

    pub(super) fn validate_worker_session(
        &self,
        poller: Poller<'_>,
        options: Option<&WorkerSessionOptions>,
        worker_instance_key: &str,
    ) -> Result<(), ServiceError> {
        let Some(options) = options else {
            return Ok(());
        };
        let invalid = |message: &str| Err(ServiceError::invalid_argument(message));
        let sticky = is_sticky(poller.task_queue);
        let (name, normal_name) = poller
            .task_queue
            .map_or(("", ""), |queue| (&*queue.name, &*queue.normal_name));
        let normal_name = if sticky { normal_name } else { name };
        if worker_instance_key.is_empty() {
            return invalid("session worker instance key is required");
        }
        let deprecated = deprecated_versioning(poller.capabilities, poller.deployment).is_some();
        let sticky_name = match &options.admission {
            Some(Admission::MultiSession(_)) => {
                if !self.polls.multi_session_workers.value(poller.namespace) {
                    return Err(errors::multi_session_workers_disabled());
                }
                if deprecated {
                    return invalid(
                        "multi-session workers do not support this worker versioning mode yet",
                    );
                }
                worker_instance_key
            }
            Some(Admission::SingleSession(session)) => {
                if !self.polls.single_session_workers.value(poller.namespace) {
                    return Err(errors::single_session_workers_disabled());
                }
                if !sticky {
                    return invalid("Worker session options require a sticky task queue");
                }
                if session.stable_identity.is_empty() {
                    return invalid("single-session stable identity is required");
                }
                if deprecated {
                    return invalid(
                        "single-session workers do not support this worker versioning mode yet",
                    );
                }
                &session.stable_identity
            }
            None => return invalid("session options require an admission mode"),
        };
        if sticky_name == normal_name {
            return invalid("session worker's sticky queue must not be the normal task queue");
        }
        if sticky && name != sticky_name {
            return invalid(
                "session worker's sticky queue must be named after its instance key (multi-session) or stable identity (single-session)",
            );
        }
        Ok(())
    }
}
