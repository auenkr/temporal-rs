//! Shared Matching calls for the SDK adapter and the Go-compatible runtime.
use futures::{StreamExt, stream::FuturesUnordered};
use temporal_proto::temporal::server::api::{
    deployment::v1::{CheckWorkerDeploymentUserDataPropagationRequest, SyncDeploymentVersionUserDataRequest, SyncDeploymentVersionUserDataResponse},
    matchingservice::v1::{self as matching, matching_service_server::MatchingService},
};
use super::{Arc, Error, Registry, decode, encode};

#[allow(deprecated)]
pub(crate) async fn sync_user_data(service: &dyn MatchingService, namespace_id: &str, args: SyncDeploymentVersionUserDataRequest, from_version: bool) -> Result<SyncDeploymentVersionUserDataResponse, tonic::Status> {
        use matching::sync_deployment_user_data_request::Operation;
        let version = args.version.unwrap_or_default();
        let mut writes = FuturesUnordered::new();
        for entry in args.sync {
            let mut req = matching::SyncDeploymentUserDataRequest {
                namespace_id: namespace_id.to_owned(),
                task_queue: entry.name.clone(),
                task_queue_types: entry.types,
                deployment_name: if from_version {
                    version.deployment_name.clone()
                } else {
                    args.deployment_name.clone()
                },
                operation: if args.forget_version {
                    Some(Operation::ForgetVersion(version.clone()))
                } else if from_version {
                    entry.data.map(Operation::UpdateVersionData)
                } else {
                    Some(Operation::UpdateVersionData(entry.data.unwrap_or_default()))
                },
                ..Default::default()
            };
            if from_version {
                req.update_routing_config = args.update_routing_config.clone();
                if args.forget_version {
                    req.forget_versions.push(version.build_id.clone());
                }
                if let Some(data) = args.upsert_version_data.as_ref() {
                    req.upsert_versions_data
                        .insert(version.build_id.clone(), data.clone());
                }
            }
            writes.push(async move {
                let result = service
                    .sync_deployment_user_data(tonic::Request::new(req))
                    .await;
                (entry.name, result)
            });
        }
        let mut first = None;
        let mut response = SyncDeploymentVersionUserDataResponse::default();
        while let Some((name, result)) = writes.next().await {
            match result {
                Ok(data) => {
                    let current = response.task_queue_max_versions.entry(name).or_default();
                    *current = (*current).max(data.into_inner().version);
                }
                Err(err) => {
                    first.get_or_insert(err);
                }
            }
        }
        if let Some(err) = first {
            return Err(err);
        }
    Ok(response)
}

pub(crate) async fn propagate(service: &dyn MatchingService, namespace_id: &str, args: CheckWorkerDeploymentUserDataPropagationRequest) -> Result<(), tonic::Status> {
        let mut checks = FuturesUnordered::new();
        for (task_queue, version) in args.task_queue_max_versions {
            checks.push(
                service
                    .check_task_queue_user_data_propagation(tonic::Request::new(
                        matching::CheckTaskQueueUserDataPropagationRequest {
                            namespace_id: namespace_id.to_owned(),
                            task_queue,
                            version,
                        },
                    )),
            );
        }
        let mut first = None;
        while let Some(result) = checks.next().await {
            if let Err(err) = result {
                first.get_or_insert(err);
            }
        }
        if let Some(err) = first {
            return Err(err);
        }
        Ok(())
    }

pub fn register_matching(registry: &mut Registry, service: Arc<dyn MatchingService>, namespace_id: String) {
    for (name, from_version) in [("SyncDeploymentVersionUserData", true), ("SyncDeploymentVersionUserDataFromWorkerDeployment", false)] {
        let service = service.clone();
        let namespace_id = namespace_id.clone();
        registry.activity(name, move |ctx, input| {
            let service = service.clone();
            let namespace_id = namespace_id.clone();
            async move {
                let args = decode(input.as_ref()).map_err(|e| Error::application(e.to_string(), "InvalidArgument", true))?;
                tokio::select! {
                    () = ctx.cancel.cancelled() => Err(Error::canceled(None)),
                    result = sync_user_data(service.as_ref(), &namespace_id, args, from_version) =>
                        result.map(|response| Some(encode(&response))).map_err(|e| crate::service_error(&e.into())),
                }
            }
        });
    }
    for name in ["CheckWorkerDeploymentUserDataPropagation", "CheckUnversionedRampUserDataPropagation"] {
        let service = service.clone();
        let namespace_id = namespace_id.clone();
        registry.activity(name, move |ctx, input| {
            let service = service.clone();
            let namespace_id = namespace_id.clone();
            async move {
                let args = decode(input.as_ref()).map_err(|e| Error::application(e.to_string(), "InvalidArgument", true))?;
                tokio::select! {
                    () = ctx.cancel.cancelled() => Err(Error::canceled(None)),
                    result = propagate(service.as_ref(), &namespace_id, args) =>
                        result.map(|()| None).map_err(|e| crate::service_error(&e.into())),
                }
            }
        });
    }
}
