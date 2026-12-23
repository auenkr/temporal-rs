//! What a worker says about its version, and the directives and stamps made from that.

use temporal_common::enums::GoEnum;
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_proto::temporal::api::common::v1::{WorkerVersionCapabilities, WorkerVersionStamp};
use temporal_proto::temporal::api::deployment::v1::WorkerDeploymentOptions;
use temporal_proto::temporal::api::enums::v1::{VersioningBehavior, WorkerVersioningMode};
use temporal_proto::temporal::server::api::taskqueue::v1::{
    TaskVersionDirective, task_version_directive,
};

use crate::{Deployment, Version, version};

fn versioned(options: Option<&WorkerDeploymentOptions>) -> Option<&WorkerDeploymentOptions> {
    options.filter(|o| o.worker_versioning_mode == WorkerVersioningMode::Versioned as i32)
}

/// The deployment of a worker that uses versioning v3, else `None`. The options take precedence.
pub fn deployment(
    capabilities: Option<&WorkerVersionCapabilities>,
    options: Option<&WorkerDeploymentOptions>,
) -> Result<Option<Deployment>, ServiceError> {
    if let Some(options) = versioned(options) {
        let error = |message: &str| Err(ServiceError::invalid_argument(message));
        if options.deployment_name.is_empty() {
            return error("versioned worker must have deployment name");
        }
        if options.build_id.is_empty() {
            return error("versioned worker must have build id");
        }
        if options.deployment_name.contains([':', '.']) {
            return error("deployment name cannot contain ':' or '.'");
        }
        return Ok(Some(Deployment {
            series_name: options.deployment_name.clone(),
            build_id: options.build_id.clone(),
        }));
    }
    let deployment = capabilities
        .filter(|c| c.use_versioning)
        .map(|c| Deployment {
            series_name: c.deployment_series_name.clone(),
            build_id: c.build_id.clone(),
        });
    Ok(version::deployment_if_valid(deployment))
}

pub fn deployment_name<'a>(
    capabilities: Option<&'a WorkerVersionCapabilities>,
    options: Option<&'a WorkerDeploymentOptions>,
) -> &'a str {
    options
        .map(|o| o.deployment_name.as_str())
        .filter(|name| !name.is_empty())
        .or(capabilities.map(|c| c.deployment_series_name.as_str()))
        .unwrap_or_default()
}

pub fn build_id<'a>(
    capabilities: Option<&'a WorkerVersionCapabilities>,
    options: Option<&'a WorkerDeploymentOptions>,
) -> &'a str {
    options
        .map(|o| o.build_id.as_str())
        .filter(|id| !id.is_empty())
        .or(capabilities.map(|c| c.build_id.as_str()))
        .unwrap_or_default()
}

pub fn deployment_version(options: Option<&WorkerDeploymentOptions>) -> Option<Version> {
    versioned(options).map(|o| Version {
        deployment_name: o.deployment_name.clone(),
        build_id: o.build_id.clone(),
    })
}

/// The stamp for history events, `None` for workers with versioning v3 or without a build ID.
pub fn stamp(
    capabilities: Option<&WorkerVersionCapabilities>,
    options: Option<&WorkerDeploymentOptions>,
) -> Option<WorkerVersionStamp> {
    if versioned(options).is_some_and(|o| !o.deployment_name.is_empty()) {
        return None;
    }
    let capabilities = capabilities?;
    let v3 = capabilities.use_versioning && !capabilities.deployment_series_name.is_empty();
    // Stamps without a build ID tell versioning v1 from v2 in Record*TaskStarted calls.
    (!v3 && !capabilities.build_id.is_empty()).then(|| WorkerVersionStamp {
        use_versioning: capabilities.use_versioning,
        build_id: capabilities.build_id.clone(),
    })
}

pub fn stamp_from_build_id(build_id: impl Into<String>) -> WorkerVersionStamp {
    WorkerVersionStamp {
        use_versioning: true,
        build_id: build_id.into(),
    }
}

pub fn stamp_if_using_versioning(
    stamp: Option<&WorkerVersionStamp>,
) -> Option<&WorkerVersionStamp> {
    stamp.filter(|s| s.use_versioning)
}

/// Empty if the stamp does not use versioning.
pub fn build_id_if_using_versioning(stamp: Option<&WorkerVersionStamp>) -> &str {
    stamp_if_using_versioning(stamp).map_or("", |s| s.build_id.as_str())
}

pub fn use_assignment_rules_directive() -> TaskVersionDirective {
    TaskVersionDirective {
        build_id: Some(task_version_directive::BuildId::UseAssignmentRules(
            Default::default(),
        )),
        ..Default::default()
    }
}

pub fn build_id_directive(build_id: impl Into<String>) -> TaskVersionDirective {
    TaskVersionDirective {
        build_id: Some(task_version_directive::BuildId::AssignedBuildId(
            build_id.into(),
        )),
        ..Default::default()
    }
}

/// What determines the version that a workflow task goes to.
#[derive(Debug, Clone, Copy, Default)]
pub struct WorkflowTaskVersioning<'a> {
    /// From the previous run or the parent.
    pub inherited_build_id: &'a str,
    pub assigned_build_id: &'a str,
    /// The latest stamp of the execution. Only versioning v1 needs it.
    pub stamp: Option<&'a WorkerVersionStamp>,
    pub has_completed_workflow_task: bool,
    /// The effective behavior and deployment of the workflow.
    pub behavior: VersioningBehavior,
    pub deployment: Option<&'a Deployment>,
    pub revision_number: i64,
    pub use_ramping_version: bool,
}

/// `None` sends the task to the unversioned queue.
pub fn workflow_task_directive(w: WorkflowTaskVersioning<'_>) -> Option<TaskVersionDirective> {
    if w.behavior != VersioningBehavior::Unspecified {
        return Some(TaskVersionDirective {
            behavior: w.behavior as i32,
            deployment_version: w.deployment.map(version::from_deployment),
            revision_number: w.revision_number,
            use_ramping_version: w.use_ramping_version,
            ..Default::default()
        });
    }
    let stamped = build_id_if_using_versioning(w.stamp);
    if !stamped.is_empty() && w.assigned_build_id.is_empty() {
        Some(build_id_directive(stamped))
    } else if !w.has_completed_workflow_task && w.inherited_build_id.is_empty() {
        // A retry of the first task assigns the build ID again.
        Some(use_assignment_rules_directive())
    } else if !w.assigned_build_id.is_empty() {
        Some(build_id_directive(w.assigned_build_id))
    } else {
        None
    }
}

/// Reads both the current and the deprecated field.
pub fn directive_deployment(directive: Option<&TaskVersionDirective>) -> Option<Deployment> {
    let directive = directive?;
    match &directive.deployment_version {
        Some(v) => Some(version::to_deployment(v)),
        None => directive.deployment.clone(),
    }
}

/// Fails with `ObsoleteMatchingTask` if the workflow changed its behavior or deployment since the
/// task was scheduled. Matching drops such a task.
pub fn validate_directive(
    directive: Option<&TaskVersionDirective>,
    behavior: VersioningBehavior,
    deployment: Option<&Deployment>,
    scheduled_deployment: Option<&Deployment>,
) -> Result<(), ServiceError> {
    let obsolete = |message| Err(ServiceError::new(ErrorKind::ObsoleteMatchingTask, message));
    let scheduled_behavior = directive.map_or(0, |d| d.behavior);
    // Servers before v1.27 do not send a behavior.
    if scheduled_behavior != behavior as i32
        && scheduled_behavior != VersioningBehavior::Unspecified as i32
    {
        return obsolete(format!(
            "task was scheduled when workflow had versioning behavior {}, now it has versioning \
             behavior {}.",
            VersioningBehavior::go_name_of(scheduled_behavior),
            behavior.go_name()
        ));
    }
    let scheduled = directive_deployment(directive).or_else(|| scheduled_deployment.cloned());
    if scheduled.as_ref() != deployment {
        let build_id = |d: Option<&Deployment>| d.map_or("", |d| &d.build_id).to_owned();
        return obsolete(format!(
            "task was scheduled when workflow was on build {}, now it is on build {}.",
            build_id(scheduled.as_ref()),
            build_id(deployment)
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn deployment_of(name: &str, build_id: &str) -> Deployment {
        Deployment {
            series_name: name.to_owned(),
            build_id: build_id.to_owned(),
        }
    }

    fn options(name: &str, build_id: &str) -> WorkerDeploymentOptions {
        WorkerDeploymentOptions {
            deployment_name: name.to_owned(),
            build_id: build_id.to_owned(),
            worker_versioning_mode: WorkerVersioningMode::Versioned as i32,
        }
    }

    fn worker(series: &str, build_id: &str, use_versioning: bool) -> WorkerVersionCapabilities {
        WorkerVersionCapabilities {
            build_id: build_id.to_owned(),
            use_versioning,
            deployment_series_name: series.to_owned(),
        }
    }

    #[test]
    fn deployment_of_a_worker() {
        let old = worker("series", "old", true);
        assert_eq!(
            deployment(Some(&old), Some(&options("d", "b"))),
            Ok(Some(deployment_of("d", "b")))
        );
        assert_eq!(
            deployment(Some(&old), None),
            Ok(Some(deployment_of("series", "old")))
        );
        for unversioned in [worker("s", "b", false), worker("", "b", true)] {
            assert_eq!(deployment(Some(&unversioned), None), Ok(None));
        }
        for (name, build_id, want) in [
            ("", "b", "versioned worker must have deployment name"),
            ("d", "", "versioned worker must have build id"),
            ("d.e", "b", "deployment name cannot contain ':' or '.'"),
        ] {
            let error = deployment(None, Some(&options(name, build_id))).unwrap_err();
            assert_eq!(error.message(), want);
        }
    }

    #[test]
    fn stamps_are_only_for_old_versioning() {
        assert_eq!(
            stamp(Some(&worker("", "b", true)), None),
            Some(stamp_from_build_id("b"))
        );
        assert_eq!(stamp(Some(&worker("s", "b", true)), None), None);
        assert_eq!(stamp(Some(&worker("", "", true)), None), None);
        let old = worker("", "b", true);
        assert_eq!(stamp(Some(&old), Some(&options("d", "b"))), None);
    }

    #[test]
    fn directives_of_workflow_tasks() {
        let versioned = stamp_from_build_id("stamped");
        let base = WorkflowTaskVersioning::default();
        let directive = workflow_task_directive;
        assert_eq!(directive(base), Some(use_assignment_rules_directive()));
        let completed = WorkflowTaskVersioning {
            has_completed_workflow_task: true,
            ..base
        };
        assert_eq!(directive(completed), None);
        let stamped = WorkflowTaskVersioning {
            stamp: Some(&versioned),
            ..completed
        };
        assert_eq!(directive(stamped), Some(build_id_directive("stamped")));
        let assigned = WorkflowTaskVersioning {
            assigned_build_id: "assigned",
            ..stamped
        };
        assert_eq!(directive(assigned), Some(build_id_directive("assigned")));
        let deployment = deployment_of("d", "b");
        let pinned = directive(WorkflowTaskVersioning {
            behavior: VersioningBehavior::Pinned,
            deployment: Some(&deployment),
            revision_number: 3,
            ..assigned
        })
        .unwrap();
        assert_eq!(pinned.build_id, None);
        assert_eq!(pinned.revision_number, 3);
        assert_eq!(directive_deployment(Some(&pinned)), Some(deployment));
    }

    #[test]
    fn obsolete_tasks() {
        let d1 = deployment_of("d", "b1");
        let d2 = deployment_of("d", "b2");
        let directive = TaskVersionDirective {
            behavior: VersioningBehavior::Pinned as i32,
            deployment: Some(d1.clone()),
            ..Default::default()
        };
        let check = |behavior, deployment| {
            validate_directive(Some(&directive), behavior, deployment, None)
                .map_err(|e| (e.kind().clone(), e.message().to_owned()))
        };
        assert_eq!(check(VersioningBehavior::Pinned, Some(&d1)), Ok(()));
        assert_eq!(
            check(VersioningBehavior::AutoUpgrade, Some(&d1)),
            Err((
                ErrorKind::ObsoleteMatchingTask,
                "task was scheduled when workflow had versioning behavior Pinned, now it has \
                 versioning behavior AutoUpgrade."
                    .to_owned()
            ))
        );
        assert_eq!(
            check(VersioningBehavior::Pinned, Some(&d2)),
            Err((
                ErrorKind::ObsoleteMatchingTask,
                "task was scheduled when workflow was on build b1, now it is on build b2."
                    .to_owned()
            ))
        );
        // The deprecated field of the request, without a directive.
        let pinned = VersioningBehavior::Pinned;
        assert_eq!(
            validate_directive(None, pinned, Some(&d1), Some(&d1)),
            Ok(())
        );
    }
}
