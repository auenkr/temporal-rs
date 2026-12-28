use super::*;
use temporal_proto::temporal::{
    api::{
        enums::v1::{DescribeTaskQueueMode, TaskQueueKind, TaskQueueType},
        taskqueue::v1::{TaskQueue, TaskQueueVersionSelection},
        workflowservice::v1::DescribeTaskQueueRequest,
    },
    server::api::matchingservice::v1::{
        self as matching, matching_service_server::MatchingService,
    },
};

impl VersionDiscovery {
    pub async fn missing_task_queues(
        &self,
        ctx: &ActivityContext,
        matching: &dyn MatchingService,
        previous: &str,
        next: &str,
    ) -> Result<bool, Error> {
        if ctx.info.namespace != self.namespace {
            return Err(Error::application(
                "deployment namespace mismatch",
                "InvalidArgument",
                true,
            ));
        }
        tokio::select! {
            () = ctx.cancel.cancelled() => Err(Error::canceled(None)),
            result = self.check_queues(matching, previous, next) => result.map_err(|err| crate::service_error(&err)),
        }
    }

    async fn describe_for_check(&self, raw: &str) -> Result<DiscoveredVersion, ServiceError> {
        self.query(raw).await.map_err(|err| {
            let message = if matches!(err.kind(), ErrorKind::NotFound(_)) {
                format!("Version {raw} not found in deployment")
            } else {
                format!(
                    "Failed to describe version {raw} while checking for missing task queues: {err}"
                )
            };
            ServiceError::failed_precondition(message)
        })
    }

    async fn check_queues(
        &self,
        matching: &dyn MatchingService,
        previous: &str,
        next: &str,
    ) -> Result<bool, ServiceError> {
        let before = self.describe_for_check(previous).await?;
        let after = self.describe_for_check(next).await?;
        let current = version::to_string_v31(before.version.as_ref());
        let build = version::to_string_v32(before.version.as_ref());
        for queue in before.queues {
            if !after.queues.contains(&queue)
                && self.expected(matching, queue, &current, &build).await?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    #[allow(deprecated)]
    async fn expected(
        &self,
        matching: &dyn MatchingService,
        queue: VersionTaskQueueInfo,
        current: &str,
        build: &str,
    ) -> Result<bool, ServiceError> {
        let task_queue = TaskQueue {
            name: queue.name,
            kind: TaskQueueKind::Normal as i32,
            ..Default::default()
        };
        let describe = |request| {
            matching.describe_task_queue(tonic::Request::new(matching::DescribeTaskQueueRequest {
                namespace_id: self.namespace_id.clone(),
                desc_request: Some(request),
                ..Default::default()
            }))
        };
        let legacy = describe(DescribeTaskQueueRequest {
            task_queue: Some(task_queue.clone()),
            task_queue_type: queue.r#type,
            ..Default::default()
        })
        .await?
        .into_inner();
        if legacy
            .desc_response
            .and_then(|desc| desc.versioning_info)
            .is_some_and(|info| info.current_version != current)
        {
            return Ok(false);
        }
        let enhanced = describe(DescribeTaskQueueRequest {
            api_mode: DescribeTaskQueueMode::Enhanced as i32,
            task_queue: Some(task_queue),
            task_queue_type: TaskQueueType::Workflow as i32,
            task_queue_types: vec![queue.r#type],
            versions: Some(TaskQueueVersionSelection {
                build_ids: vec![build.to_owned()],
                ..Default::default()
            }),
            report_stats: true,
            ..Default::default()
        })
        .await?
        .into_inner();
        Ok(enhanced
            .desc_response
            .as_ref()
            .and_then(|desc| desc.versions_info.get(build))
            .and_then(|version| version.types_info.get(&queue.r#type))
            .and_then(|info| info.stats.as_ref())
            .is_some_and(|stats| {
                stats.tasks_add_rate != 0.0 || stats.approximate_backlog_count != 0
            }))
    }
}
