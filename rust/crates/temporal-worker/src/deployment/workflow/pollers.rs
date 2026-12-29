//! Version-specific deletion precondition shared by the SDK and namespace manager.
use super::{Arc, Error, Registry, value};
use temporal_proto::temporal::{
    api::{
        enums::v1::{DescribeTaskQueueMode, TaskQueueKind, TaskQueueType},
        taskqueue::v1::{TaskQueue, TaskQueueVersionSelection},
        workflowservice::v1::DescribeTaskQueueRequest,
    },
    server::api::{
        deployment::v1::CheckTaskQueuesHavePollersActivityArgs,
        matchingservice::v1::{self as matching, matching_service_server::MatchingService},
    },
};
use temporal_worker_versioning::version;

pub(crate) async fn has_pollers(
    service: &dyn MatchingService,
    namespace_id: &str,
    namespace: &str,
    args: CheckTaskQueuesHavePollersActivityArgs,
) -> Result<bool, String> {
    let id = version::to_string_v32(args.worker_deployment_version.as_ref());
    for (name, types) in args.task_queues_and_types {
        // Pinned Go Matching uses the enhanced version selector for this deletion check.
        #[allow(deprecated)]
        let request = matching::DescribeTaskQueueRequest {
            namespace_id: namespace_id.to_owned(),
            desc_request: Some(DescribeTaskQueueRequest {
                namespace: namespace.to_owned(),
                task_queue: Some(TaskQueue {
                    name: name.clone(),
                    kind: TaskQueueKind::Normal as i32,
                    ..Default::default()
                }),
                api_mode: DescribeTaskQueueMode::Enhanced as i32,
                versions: Some(TaskQueueVersionSelection {
                    build_ids: vec![id.clone()],
                    ..Default::default()
                }),
                report_pollers: true,
                task_queue_type: TaskQueueType::Workflow as i32,
                task_queue_types: types.types,
                ..Default::default()
            }),
            ..Default::default()
        };
        let response = service
            .describe_task_queue(tonic::Request::new(request))
            .await
            .map_err(|e| format!("error describing task queue with name {name}: {e}"))?
            .into_inner();
        if let Some(info) = response
            .desc_response
            .as_ref()
            .and_then(|r| r.versions_info.get(&id))
            && [
                TaskQueueType::Workflow,
                TaskQueueType::Activity,
                TaskQueueType::Nexus,
            ]
            .iter()
            .any(|kind| {
                info.types_info
                    .get(&(*kind as i32))
                    .is_some_and(|v| !v.pollers.is_empty())
            })
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn register(
    registry: &mut Registry,
    matching: Arc<dyn MatchingService>,
    namespace_id: String,
) {
    registry.activity("CheckIfTaskQueuesHavePollers", move |ctx,input| {
        let matching=matching.clone();
        let id=namespace_id.clone();
        async move {
            let args=value::to_message(value::first(input.as_ref())).map_err(|e| Error::application(e.to_string(),"InvalidArgument",true))?;
            let active=tokio::select!{
                ()=ctx.cancel.cancelled()=>return Err(Error::canceled(None)),
                result=has_pollers(matching.as_ref(),&id,&ctx.info.namespace,args)=>result.map_err(|e| Error::application(e,"Internal",false))?,
            };
            Ok(Some(value::single(value::json(&active))))
        }
    });
}
