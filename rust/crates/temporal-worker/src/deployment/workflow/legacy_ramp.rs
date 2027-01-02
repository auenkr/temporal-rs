//! Legacy Go activity for synthetic dispatch only. No server component installs this registry.
use super::{
    Arc, Error, Registry, WORKFLOW_TYPE, decode, encode, propagation, reads::VersionReader,
};
use temporal_proto::temporal::server::api::{
    deployment::v1::{
        DeploymentVersionData, SyncDeploymentVersionUserDataRequest,
        SyncUnversionedRampActivityArgs, sync_deployment_version_user_data_request::SyncUserData,
    },
    matchingservice::v1::matching_service_server::MatchingService,
};

const NAME: &str = "SyncUnversionedRamp";
const NAMESPACE: &str = "evals-deployment-ramp";
const QUEUE: &str = "eval-legacy-ramp";

fn invalid(message: impl ToString) -> Error {
    Error::application(message.to_string(), "InvalidArgument", true)
}

/// Keep the old activity separate from the current workflow's batched routing protocol.
#[allow(deprecated)]
pub fn registry(reader: Arc<dyn VersionReader>, matching: Arc<dyn MatchingService>) -> Registry {
    let mut registry = Registry::new();
    registry.activity(NAME, move |ctx, input| {
        let reader = reader.clone();
        let matching = matching.clone();
        async move {
            if ctx.info.namespace != NAMESPACE
                || ctx.info.task_queue != QUEUE
                || ctx.info.workflow_type != WORKFLOW_TYPE
            {
                return Err(invalid("unexpected legacy ramp scope"));
            }
            let args: SyncUnversionedRampActivityArgs = decode(input.as_ref()).map_err(invalid)?;
            let update = args.update_args.ok_or_else(|| invalid("missing update"))?;
            let cancel = ctx.cancel.clone();
            let run = async {
                let info = reader
                    .describe_version(ctx, args.current_version, false)
                    .await?;
                let data = DeploymentVersionData {
                    routing_update_time: update.routing_update_time,
                    ramping_since_time: update.ramping_since_time,
                    ramp_percentage: update.ramp_percentage,
                    ..Default::default()
                };
                // Go issues one write per type, even when queue names repeat.
                let sync = info
                    .task_queue_infos
                    .into_iter()
                    .map(|queue| SyncUserData {
                        name: queue.name,
                        types: vec![queue.r#type],
                        data: Some(data.clone()),
                    })
                    .collect();
                let request = SyncDeploymentVersionUserDataRequest {
                    sync,
                    ..Default::default()
                };
                propagation::sync_user_data(matching.as_ref(), "fixture-id", request, false)
                    .await
                    .map(|response| Some(encode(&response)))
                    .map_err(|status| crate::service_error(&status.into()))
            };
            tokio::select! {
                biased;
                () = cancel.cancelled() => Err(Error::canceled(None)),
                result = run => result,
            }
        }
    });
    registry
}

#[cfg(test)]
mod tests;
