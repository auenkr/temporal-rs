//! Physical queues for build ID and compatibility-set tasks after deployment routing.
//! Port of getPhysicalQueuesForAdd in task_queue_partition_manager.go.

use temporal_proto::temporal::server::api::persistence::v1::VersioningData;
use temporal_proto::temporal::server::api::taskqueue::v1::{
    TaskForwardInfo, task_version_directive::BuildId,
};

use crate::error::{Error, Result};
use crate::queue_key::QueueVersion;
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

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::api::taskqueue::v1::CompatibleBuildIdRedirectRule;
    use temporal_proto::temporal::server::api::persistence::v1::RedirectRule;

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
