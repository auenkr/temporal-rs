//! Legacy Activities.SyncUnversionedRamp. New workflows batch by family,
//! but this registered activity sends one request per queue type.
use super::*;
use crate::deployment::workflow::propagation::sync_user_data;
use temporal_common::primitives::PER_NS_WORKER_TASK_QUEUE;
use temporal_proto::temporal::server::api::deployment::v1::{
    DeploymentVersionData, SyncDeploymentVersionUserDataRequest, SyncUnversionedRampActivityArgs,
    sync_deployment_version_user_data_request::SyncUserData,
};

const NAME: &str = "SyncUnversionedRamp";

#[allow(deprecated)]
pub(super) fn register(
    registry: &mut Registry,
    reader: Arc<dyn reads::VersionReader>,
    matching: Arc<dyn MatchingService>,
    namespace: &str,
    id: &str,
) {
    let scope = Arc::new((namespace.to_owned(), id.to_owned()));
    registry.activity(NAME, move |ctx, input| {
        let (reader, matching, scope) = (reader.clone(), matching.clone(), scope.clone());
        async move {
            let invalid = || {
                Error::application("invalid unversioned ramp probe", "InvalidArgument", true)
            };
            if validate(&scope.0).is_err()
                || scope.1.is_empty()
                || ctx.info.namespace != scope.0
                || ctx.info.task_queue != PER_NS_WORKER_TASK_QUEUE
                || ctx.info.is_local
            {
                return Err(invalid());
            }
            let [arg] = input.as_ref().map_or(&[][..], |p| p.payloads.as_slice()) else {
                return Err(invalid());
            };
            let args: SyncUnversionedRampActivityArgs =
                value::to_message(Some(arg)).map_err(|_| invalid())?;
            let update = args.update_args.ok_or_else(invalid)?;
            let cancel = ctx.cancel.clone();
            tokio::select! {
                biased;
                () = cancel.cancelled() => Err(Error::canceled(None)),
                result = async {
                    let info = reader.describe_version(ctx, args.current_version, false).await?;
                    let data = DeploymentVersionData {
                        routing_update_time: update.routing_update_time,
                        ramping_since_time: update.ramping_since_time,
                        ramp_percentage: update.ramp_percentage,
                        ..Default::default()
                    };
                    let sync = info.task_queue_infos.into_iter().map(|q| SyncUserData {
                        name: q.name,
                        types: vec![q.r#type],
                        data: Some(data.clone()),
                    }).collect();
                    let result = sync_user_data(
                        matching.as_ref(),
                        &scope.1,
                        SyncDeploymentVersionUserDataRequest { sync, ..Default::default() },
                        false,
                    ).await.map_err(|e| crate::service_error(&e.into()))?;
                    Ok(Some(value::single(value::message(&result))))
                } => result,
            }
        }
    });
}

#[cfg(test)]
mod tests;
