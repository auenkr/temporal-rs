//! Unversioned ramp updates on an existing versioned current.
use super::*;
use std::collections::BTreeMap;
use temporal_proto::temporal::server::api::deployment::v1::{
    CheckWorkerDeploymentUserDataPropagationRequest, DeploymentVersionData,
    DescribeVersionFromWorkerDeploymentActivityArgs,
    DescribeVersionFromWorkerDeploymentActivityResult, SyncDeploymentVersionUserDataRequest,
    SyncDeploymentVersionUserDataResponse, sync_deployment_version_user_data_request::SyncUserData,
};

impl Route {
    pub(super) fn batched_ramp(&self, state: &State) -> bool {
        state.revision == 0 && self.unversioned_ramp(state)
    }

    pub(super) fn unversioned_ramp(&self, state: &State) -> bool {
        let unversioned = |v: &str| v.is_empty() || v == UNVERSIONED;
        self.percentage.is_some()
            && unversioned(&self.key)
            && state.data.routing_config.as_ref().is_some_and(|r| {
                unversioned(&r.ramping_version)
                    && versions::external_from_string_v31(&r.current_version).is_some()
            })
    }

    pub(super) async fn sync_ramp(
        &self,
        ctx: &Context,
        name: &str,
        r: &mut RoutingConfig,
        size: i32,
    ) -> Result<(), Error> {
        let now = Some(to_proto_timestamp(ctx.now()));
        let percent = self.percentage.ok_or_else(unsupported)?;
        let clearing = self.key.is_empty();
        let changed = if clearing || self.key != r.ramping_version {
            now
        } else {
            r.ramping_version_changed_time
        };
        let raw = ctx
            .execute_activity(
                creation::activity_options(5),
                "DescribeVersionFromWorkerDeployment",
                [value::message(
                    &DescribeVersionFromWorkerDeploymentActivityArgs {
                        version: r.current_version.clone(),
                    },
                )],
            )
            .get()
            .await?;
        let result: DescribeVersionFromWorkerDeploymentActivityResult =
            decode(raw.as_ref()).map_err(|e| Error::application(e.to_string(), "", false))?;
        let mut families = BTreeMap::<String, Vec<i32>>::new();
        for queue in result.task_queue_infos {
            families.entry(queue.name).or_default().push(queue.r#type);
        }
        let data = DeploymentVersionData {
            routing_update_time: now,
            ramping_since_time: if clearing { None } else { changed },
            ramp_percentage: if clearing { 0.0 } else { percent },
            ..Default::default()
        };
        let entries: Vec<_> = families
            .into_iter()
            .map(|(name, types)| SyncUserData {
                name,
                types,
                data: Some(data.clone()),
            })
            .collect();
        // Go flushes only on equality with a positive limit.
        let limit = if size > 0 {
            size as usize
        } else {
            entries.len().max(1)
        };
        for batch in entries.chunks(limit) {
            let raw = ctx
                .execute_activity(
                    creation::activity_options(5),
                    "SyncDeploymentVersionUserDataFromWorkerDeployment",
                    [value::message(&SyncDeploymentVersionUserDataRequest {
                        deployment_name: name.into(),
                        sync: batch.to_vec(),
                        ..Default::default()
                    })],
                )
                .get()
                .await?;
            let response: SyncDeploymentVersionUserDataResponse =
                decode(raw.as_ref()).map_err(|e| Error::application(e.to_string(), "", false))?;
            if !response.task_queue_max_versions.is_empty() {
                ctx.execute_activity(
                    creation::activity_options(5),
                    "CheckUnversionedRampUserDataPropagation",
                    [value::message(
                        &CheckWorkerDeploymentUserDataPropagationRequest {
                            task_queue_max_versions: response.task_queue_max_versions,
                        },
                    )],
                )
                .get()
                .await?;
            }
        }
        // Publish only after every batch and propagation check succeeds.
        if r.current_deployment_version.is_none() {
            r.current_deployment_version = versions::external_from_string_v31(&r.current_version);
        }
        r.ramping_version.clone_from(&self.key);
        r.ramping_deployment_version = None;
        r.ramping_version_percentage = percent;
        r.ramping_version_changed_time = changed;
        r.ramping_version_percentage_changed_time = now;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn synchronous_ramp_scope() {
        let mut state = State::default();
        state.data.routing_config = Some(RoutingConfig {
            current_version: "demo.build".into(),
            ..Default::default()
        });
        let route = Route::from(SetRampingVersionArgs {
            version: UNVERSIONED.into(),
            identity: "writer".into(),
            percentage: 25.,
            ..Default::default()
        });
        route.validate(&state).unwrap();
        state.data.manager_identity = "other".into();
        assert!(route.validate(&state).is_err());
        state.data.manager_identity.clear();
        state.deleted = true;
        assert!(route.validate(&state).is_err());
        state.deleted = false;
        for revision in [1, 2] {
            state.revision = revision;
            assert!(!route.batched_ramp(&state));
        }
        state.revision = 0;
        state.data.routing_config.as_mut().unwrap().ramping_version = "demo.other".into();
        assert!(route.validate(&state).is_err());
        state
            .data
            .routing_config
            .as_mut()
            .unwrap()
            .ramping_version
            .clear();
        state.data.routing_config.as_mut().unwrap().current_version = UNVERSIONED.into();
        assert!(route.validate(&state).is_err());
    }
}
