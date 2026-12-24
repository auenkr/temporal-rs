//! Physical queues for build ID and compatibility-set tasks after deployment routing.
//! Port of getPhysicalQueuesForAdd in task_queue_partition_manager.go.

use temporal_proto::temporal::server::api::persistence::v1::VersioningData;
use temporal_proto::temporal::server::api::taskqueue::v1::{
    TaskForwardInfo, task_version_directive::BuildId,
};

use crate::engine::Manager;
use crate::error::{Error, Result};
use crate::poll::PollMetadata;
use crate::queue_key::QueueVersion;
use crate::task::Task;
use crate::{version_rules, version_sets};

#[derive(Debug, PartialEq, Eq)]
pub struct AddRoute {
    /// Forwarded tasks must return to the source partition if sync matching fails.
    pub spool: Option<QueueVersion>,
    pub dispatch: QueueVersion,
}

pub fn build_id_route(
    sticky: bool,
    directive: Option<&BuildId>,
    forwarded: Option<&TaskForwardInfo>,
    data: &VersioningData,
    run_id: &str,
) -> Result<AddRoute> {
    if let Some(info) = forwarded {
        let dispatch = if info.dispatch_version_set.is_empty() {
            QueueVersion::build_id(&info.dispatch_build_id)
        } else {
            QueueVersion::version_set(&info.dispatch_version_set)
        };
        return Ok(AddRoute {
            spool: None,
            dispatch,
        });
    }
    let default = AddRoute {
        spool: Some(QueueVersion::Unversioned),
        dispatch: QueueVersion::Unversioned,
    };
    let Some(directive) = directive else {
        return Ok(default);
    };
    let assignment = matches!(directive, BuildId::UseAssignmentRules(_));
    let build = match directive {
        BuildId::UseAssignmentRules(_) => {
            version_rules::find_assignment_build_id(&data.assignment_rules, run_id)
        }
        BuildId::AssignedBuildId(id) => id,
    };
    let mut set = String::new();
    if (!assignment || build.is_empty()) && !data.version_sets.is_empty() {
        let (candidate, unknown) = version_sets::lookup_set_for_add(data, build)?;
        if !unknown {
            set = candidate;
        }
    }
    let source = if set.is_empty() { build } else { "" };
    let target = version_rules::find_redirect_build_id(source, &data.redirect_rules);
    if sticky {
        if assignment {
            if !build.is_empty() || !set.is_empty() || !target.is_empty() {
                return Err(Error::sticky_worker_unavailable());
            }
        } else {
            version_sets::check_sticky_add(data, build)?;
            if source != target {
                return Err(Error::sticky_worker_unavailable());
            }
        }
        return Ok(default);
    }
    if !set.is_empty() {
        return Ok(AddRoute {
            dispatch: QueueVersion::version_set(&set),
            ..default
        });
    }
    // Redirects apply again when the persisted task is read, so spool under its original ID.
    Ok(AddRoute {
        spool: Some(QueueVersion::build_id(source)),
        dispatch: QueueVersion::build_id(target),
    })
}

use std::borrow::Cow;
use temporal_proto::temporal::api::enums::v1::{
    TaskQueueType, VersioningBehavior, WorkerDeploymentVersionStatus,
};
use temporal_proto::temporal::server::api::{
    deployment::v1::WorkerDeploymentVersion,
    persistence::v1::{DeploymentData, TaskInfo},
    taskqueue::v1::{BuildIdRedirectInfo, TaskVersionDirective},
};
use temporal_worker_versioning::{
    capabilities,
    deployment_data::{self, VersioningInfo},
    version,
};

/// The task as it has to be routed when it is read from a backlog. In the backlog of a build ID it
/// was assigned already, whatever the assignment rules are now.
pub(crate) fn info_in_backlog<'a>(info: &'a TaskInfo, backlog: &QueueVersion) -> Cow<'a, TaskInfo> {
    let build_id = backlog.v2_build_id();
    if build_id.is_empty() {
        return Cow::Borrowed(info);
    }
    Cow::Owned(TaskInfo {
        version_directive: Some(TaskVersionDirective {
            build_id: Some(BuildId::AssignedBuildId(build_id.into())),
            ..Default::default()
        }),
        ..info.clone()
    })
}

/// If the version is drained, how the error for queries calls it.
fn drained_name(data: &DeploymentData, version: &WorkerDeploymentVersion) -> Option<String> {
    let is_drained = |status: i32| status == WorkerDeploymentVersionStatus::Drained as i32;
    let old = deployment_data::find_old_version(data, version);
    if old.is_some_and(|i| is_drained(data.versions[i].status)) {
        return Some(version::to_string_v32(Some(version)));
    }
    let deployment = data.deployments_data.get(&version.deployment_name)?;
    let new = deployment.versions.get(&version.build_id)?;
    is_drained(new.status).then(|| version.build_id.clone())
}

fn blackholed_query(version: &str) -> Error {
    Error::failed_precondition(format!(
        "You are trying to query a closed Workflow that is PINNED to Worker Deployment Version \
         {version}, but {version} is drained and has no pollers to answer the query. Immediately: \
         You can re-deploy Workers in this Deployment Version to take those queries, or you can \
         workflow update-options to change your workflow to AUTO_UPGRADE. For the future: In your \
         infrastructure, consider waiting longer after the last queried timestamp as reported in \
         Describe Deployment before you sunset Workers. Or mark this workflow as AUTO_UPGRADE."
    ))
}

pub(crate) struct Route {
    pub queues: AddRoute,
    target: Option<WorkerDeploymentVersion>,
    revision: i64,
}

impl Route {
    pub fn apply(&self, task: &mut Task, backlog: Option<&QueueVersion>) {
        task.target_version = self.target.clone();
        task.dispatch_revision = self.revision;
        task.redirected_from_backlog = backlog.is_some_and(|v| v != &self.queues.dispatch);
        if let Some(source) = backlog.or(self.queues.spool.as_ref()) {
            task.redirect_info =
                (source.v2_build_id() != self.queues.dispatch.v2_build_id()).then(|| {
                    BuildIdRedirectInfo {
                        assigned_build_id: source.v2_build_id().into(),
                    }
                });
        }
    }
}

impl Manager {
    /// Fails if the query is for a drained version without workers. Only the root knows, since
    /// polls are forwarded to it.
    pub(crate) fn check_query_answerable(&self, info: &TaskInfo) -> Result<()> {
        let directive = info.version_directive.as_ref();
        if !self.partition.is_root()
            || !directive.is_some_and(|d| d.behavior() == VersioningBehavior::Pinned)
        {
            return Ok(());
        }
        let Some(deployment) = capabilities::directive_deployment(directive) else {
            return Ok(());
        };
        version::validate_deployment(Some(&deployment))?;
        let version = version::from_deployment(&deployment);
        let drained =
            self.per_type_data(|d| drained_name(d?.deployment_data.as_ref()?, &version))?;
        let Some(name) = drained else {
            return Ok(());
        };
        let mut has_pollers = !self.queue().pollers().is_empty();
        for queue in self.versioned_queues() {
            has_pollers |= !queue.pollers().is_empty();
            queue.mark_alive();
        }
        if has_pollers {
            Ok(())
        } else {
            Err(blackholed_query(&name))
        }
    }

    pub(crate) async fn route(
        &self,
        info: &TaskInfo,
        forward: Option<&TaskForwardInfo>,
    ) -> Result<Route> {
        let user = self.user_data.latest_user_data().await?;
        let data = user.as_ref().and_then(|u| u.data.as_ref());
        let kind = self.partition.task_type();
        let sticky = self.partition.sticky_name().is_some();
        let deployments = data.and_then(|d| d.per_type.get(&kind)?.deployment_data.as_ref());
        let versions = VersioningInfo::new(deployments);
        let directive = info.version_directive.as_ref();
        let (target, revision) = versions.target_version(
            &info.workflow_id,
            directive.is_some_and(|d| d.use_ramping_version),
        );
        let deployment = capabilities::directive_deployment(directive);
        let scheduled = deployment.as_ref().map(version::from_deployment);
        let queue =
            |v: &WorkerDeploymentVersion| QueueVersion::deployment(&v.deployment_name, &v.build_id);
        let route = |spool, dispatch| AddRoute {
            spool: forward.is_none().then_some(spool),
            dispatch,
        };
        if directive.is_some_and(|d| d.behavior() == VersioningBehavior::Pinned) {
            if sticky {
                return Ok(Route {
                    queues: route(QueueVersion::Unversioned, QueueVersion::Unversioned),
                    target: target.cloned(),
                    revision,
                });
            }
            version::validate_deployment(deployment.as_ref())?;
            let pinned = scheduled
                .as_ref()
                .ok_or_else(|| Error::invalid_argument("missing pinned version"))?;
            if kind != TaskQueueType::Activity as i32
                || deployments.is_some_and(|d| deployment_data::has_version(d, pinned))
            {
                return Ok(Route {
                    queues: route(queue(pinned), queue(pinned)),
                    target: target.cloned(),
                    revision,
                });
            }
        }
        let build = directive.and_then(|d| d.build_id.as_ref());
        if !matches!(build, Some(BuildId::AssignedBuildId(_))) {
            // The version of the task if the user data here is older than that. The task stays on it.
            let newer = match (scheduled.as_ref(), directive, target) {
                (Some(s), Some(d), Some(target))
                    if s.deployment_name == target.deployment_name
                        && d.revision_number > revision
                        && self.revisions() =>
                {
                    Some((s, d.revision_number))
                }
                _ => None,
            };
            if sticky {
                let is_current = scheduled.as_ref() == target;
                // An activity whose task queue does not belong to the version of the workflow.
                let is_foreign_activity = || {
                    kind == TaskQueueType::Activity as i32
                        && scheduled.as_ref().is_some_and(|v| {
                            !deployments.is_some_and(|d| deployment_data::has_version(d, v))
                        })
                };
                let (chosen, revision) = match newer {
                    _ if is_current || is_foreign_activity() => (target, 0),
                    Some((version, revision)) => (Some(version), revision),
                    // Only a normal queue moves the workflow to its new version.
                    None => return Err(Error::sticky_worker_unavailable()),
                };
                if let Some(chosen) = chosen {
                    return Ok(Route {
                        queues: route(QueueVersion::Unversioned, QueueVersion::Unversioned),
                        target: Some(chosen.clone()),
                        revision,
                    });
                }
            }
            if let Some(target) = target {
                let (chosen, revision) = newer.unwrap_or((target, revision));
                return Ok(Route {
                    queues: route(QueueVersion::Unversioned, queue(chosen)),
                    target: Some(chosen.clone()),
                    revision,
                });
            }
        }
        let versions = data.and_then(|d| d.versioning_data.as_ref());
        let queues = build_id_route(
            sticky,
            build,
            forward,
            versions.unwrap_or(&Default::default()),
            &info.run_id,
        )?;
        Ok(Route {
            queues,
            target: target.cloned(),
            revision: 0,
        })
    }

    /// The queue for a poll, and whether history must not get the build ID of the poller. That tells
    /// it that no redirect rules apply, as with version sets and on sticky queues.
    pub(crate) async fn poll_version(&self, meta: &PollMetadata) -> Result<(QueueVersion, bool)> {
        let caps = meta.worker_version_capabilities.as_ref();
        let versioned = self.partition.supports_versioning();
        if let Some(d) = capabilities::deployment(caps, meta.deployment_options.as_ref())? {
            let version = if versioned {
                QueueVersion::deployment(&d.series_name, &d.build_id)
            } else {
                QueueVersion::Unversioned
            };
            return Ok((version, false));
        }
        let Some(c) = caps.filter(|c| c.use_versioning) else {
            return Ok((QueueVersion::Unversioned, false));
        };
        let user = self.user_data.latest_user_data().await?;
        let empty = VersioningData::default();
        let data = user
            .as_ref()
            .and_then(|u| u.data.as_ref()?.versioning_data.as_ref())
            .unwrap_or(&empty);
        let id = &c.build_id;
        if id.is_empty() {
            return Err(Error::invalid_argument(
                "build ID must be provided when using worker versioning",
            ));
        }
        let check_redirect = || {
            let target = version_rules::find_redirect_build_id(id, &data.redirect_rules);
            if target == id {
                Ok(())
            } else {
                Err(Error::newer_build_exists(target))
            }
        };
        if !versioned {
            let sticky = self.partition.sticky_name().is_some();
            if sticky && !version_sets::check_sticky_poll(data, id)? {
                check_redirect()?;
            }
            return Ok((QueueVersion::Unversioned, sticky));
        }
        let set = version_sets::lookup_set_for_poll(data, id)?;
        if !set.unknown_build_id {
            for demoted in set.demoted_set_ids {
                // It may still have a backlog. Polls work without it.
                let _ = self.physical(QueueVersion::version_set(&demoted)).await;
            }
            return Ok((QueueVersion::version_set(&set.set_id), true));
        }
        check_redirect()?;
        let rules: Vec<_> = version_rules::active_redirect_rules(&data.redirect_rules).collect();
        for source in version_rules::upstream_build_ids(id, &rules) {
            let _ = self.physical(QueueVersion::build_id(source)).await;
        }
        Ok((QueueVersion::build_id(id), false))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::api::taskqueue::v1::CompatibleBuildIdRedirectRule;
    use temporal_proto::temporal::server::api::deployment::v1::{
        DeploymentVersionData, WorkerDeploymentVersionData,
    };
    use temporal_proto::temporal::server::api::persistence::v1::{
        RedirectRule, WorkerDeploymentData,
    };

    #[test]
    fn a_task_in_the_backlog_of_a_build_id_stays_assigned() {
        let info = TaskInfo {
            workflow_id: "wf".into(),
            version_directive: Some(TaskVersionDirective {
                build_id: Some(BuildId::UseAssignmentRules(())),
                ..Default::default()
            }),
            ..Default::default()
        };
        let assigned = info_in_backlog(&info, &QueueVersion::build_id("v1"));
        assert_eq!(assigned.workflow_id, "wf");
        let directive = assigned.version_directive.as_ref().unwrap();
        let v1 = BuildId::AssignedBuildId("v1".into());
        assert_eq!(directive.build_id, Some(v1));
        for backlog in [
            QueueVersion::Unversioned,
            QueueVersion::deployment("d", "v1"),
        ] {
            assert_eq!(*info_in_backlog(&info, &backlog), info);
        }
    }

    #[test]
    fn names_drained_versions_like_go() {
        let version = WorkerDeploymentVersion {
            deployment_name: "d".into(),
            build_id: "b".into(),
        };
        let old = |status: WorkerDeploymentVersionStatus| DeploymentData {
            versions: vec![DeploymentVersionData {
                version: Some(version.clone()),
                status: status.into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let new = |status: WorkerDeploymentVersionStatus| {
            let data = WorkerDeploymentVersionData {
                status: status.into(),
                ..Default::default()
            };
            let deployment = WorkerDeploymentData {
                versions: [("b".into(), data)].into(),
                ..Default::default()
            };
            DeploymentData {
                deployments_data: [("d".into(), deployment)].into(),
                ..Default::default()
            }
        };
        use WorkerDeploymentVersionStatus::{Drained, Draining};
        assert_eq!(drained_name(&old(Drained), &version).unwrap(), "d:b");
        assert_eq!(drained_name(&new(Drained), &version).unwrap(), "b");
        assert_eq!(drained_name(&old(Draining), &version), None);
        assert_eq!(drained_name(&new(Draining), &version), None);
        assert_eq!(drained_name(&DeploymentData::default(), &version), None);
        let error = blackholed_query("b").to_string();
        assert!(error.contains("Version b, but b is drained and has no pollers to answer"));
        assert!(!error.contains("  "), "{error}");
    }

    #[test]
    fn redirects_do_not_change_storage_or_forwarded_tasks() {
        let mut data = version_sets::tests::initial_data(1, Default::default());
        data.redirect_rules.push(RedirectRule {
            rule: Some(CompatibleBuildIdRedirectRule {
                source_build_id: "old".into(),
                target_build_id: "new".into(),
            }),
            ..Default::default()
        });
        let assigned = BuildId::AssignedBuildId("old".into());
        let route =
            |sticky, forward| build_id_route(sticky, Some(&assigned), forward, &data, "run");
        let local = route(false, None).unwrap();
        assert_eq!(local.spool, Some(QueueVersion::build_id("old")));
        assert_eq!(local.dispatch, QueueVersion::build_id("new"));
        assert!(route(true, None).is_err());
        let info = TaskForwardInfo {
            dispatch_build_id: "old".into(),
            ..Default::default()
        };
        let forwarded = route(false, Some(&info)).unwrap();
        assert_eq!(forwarded.spool, None);
        assert_eq!(forwarded.dispatch, QueueVersion::build_id("old"));
    }

    #[test]
    fn fallback_to_default_set_only_for_assignment() {
        let data = version_sets::tests::initial_data(2, Default::default());
        let directive = BuildId::UseAssignmentRules(());
        let route = build_id_route(false, Some(&directive), None, &data, "run").unwrap();
        assert_eq!(route.spool, Some(QueueVersion::Unversioned));
        assert_eq!(
            route.dispatch,
            QueueVersion::version_set(&version_sets::hash_build_id("1"))
        );
        assert!(build_id_route(true, Some(&directive), None, &data, "run").is_err());
        let unversioned = build_id_route(false, None, None, &data, "run").unwrap();
        assert_eq!(unversioned.dispatch, QueueVersion::Unversioned);
    }
}
