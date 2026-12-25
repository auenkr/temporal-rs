//! Deployment activity registration. Do not poll the shared per-namespace queue until
//! the remaining activities are implemented: matching routes by queue, not activity type.

use std::{sync::Arc, time::SystemTime};
mod schedule;
use temporal_common::quotas::SimpleRateLimiter;
use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService;

use crate::deployment::workflow::propagation;
use anyhow::{Context, ensure};
use prost::Name;
use temporal_common::payload::{ENCODING, MESSAGE_TYPE, encoding};
use temporal_proto::temporal::api::{
    deployment::v1::VersionDrainageInfo, enums::v1::VersionDrainageStatus,
};
use temporal_proto::temporal::{
    api::{
        enums::v1::{DescribeTaskQueueMode, TaskQueueKind, TaskQueueType},
        taskqueue::v1::{TaskQueue, TaskQueueVersionSelection},
        workflowservice::v1::DescribeTaskQueueRequest,
    },
    server::api::{
        deployment::v1::{
            CheckTaskQueuesHavePollersActivityArgs,
            CheckWorkerDeploymentUserDataPropagationRequest, SyncDeploymentVersionUserDataRequest,
        },
        matchingservice::v1::{self as matching, matching_service_server::MatchingService},
    },
};
use temporal_worker_versioning::{Version, version};
use temporalio_client::Client;
use temporalio_common::data_converters::RawValue;
use temporalio_macros::activities;
use temporalio_sdk::{
    Runtime, Worker, WorkerOptions,
    activities::{ActivityContext, ActivityError},
};

// Cross between the server and SDK bindings for the same public protobuf.
// Internal schedule payloads and Go marker construction stay on server types.
pub(crate) fn sdk_message<T: prost::Message + Default>(
    message: &impl prost::Message,
) -> Result<T, tonic::Status> {
    T::decode(message.encode_to_vec().as_slice())
        .map_err(|e| tonic::Status::internal(e.to_string()))
}

struct VersionActivities {
    client: Client,
    matching: NamespaceMatching,
}

pub struct NamespaceMatching {
    pub max_id_length: i64,
    pub history: Arc<dyn HistoryService>,
    pub migration: Arc<dyn crate::scheduler::MigrationTarget>,
    pub scheduler_settings: crate::scheduler::Settings,
    pub max_blob_size: usize,
    pub start_limit: SimpleRateLimiter,
    pub local_sleep: std::time::Duration,
    pub frontend: temporalio_client::Connection,
    pub batch_rps: f64,
    pub batch_concurrency: usize,
    pub page_size: i32,
    pub name: String,
    pub id: String,
    pub service: Arc<dyn MatchingService>,
    pub metrics: temporal_common::metrics::Handler,
}

impl NamespaceMatching {
    fn record_slow_propagation(&self, ctx: &ActivityContext) {
        if let Some(duration) = ctx.info().scheduled_time.and_then(|t| t.elapsed().ok())
            && duration > std::time::Duration::from_secs(10)
        {
            tracing::warn!(namespace = %self.name, ?duration, "slow deployment user data propagation");
            temporal_common::metrics::defs::SLOW_VERSIONING_DATA_PROPAGATION_COUNTER
                .with(&self.metrics)
                .record(1);
        }
    }

    #[allow(deprecated)]
    async fn sync_user_data(
        &self,
        input: RawValue,
        from_version: bool,
    ) -> anyhow::Result<RawValue> {
        let args = decode::<SyncDeploymentVersionUserDataRequest>(input)?;
        let response =
            propagation::sync_user_data(self.service.as_ref(), &self.id, args, from_version)
                .await?;
        Ok(encode(&response))
    }

    async fn propagate(&self, input: RawValue) -> anyhow::Result<()> {
        let args = decode::<CheckWorkerDeploymentUserDataPropagationRequest>(input)?;
        propagation::propagate(self.service.as_ref(), &self.id, args).await?;
        Ok(())
    }

    #[allow(deprecated)]
    async fn has_pollers(&self, input: RawValue) -> anyhow::Result<bool> {
        let args = decode::<CheckTaskQueuesHavePollersActivityArgs>(input)?;
        has_pollers(self.service.as_ref(), &self.id, &self.name, args).await
    }
}

#[allow(deprecated)]
async fn has_pollers(
    service: &dyn MatchingService,
    namespace_id: &str,
    namespace: &str,
    args: CheckTaskQueuesHavePollersActivityArgs,
) -> anyhow::Result<bool> {
    let id = version::to_string_v32(args.worker_deployment_version.as_ref());
    for (name, types) in args.task_queues_and_types {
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
            .with_context(|| format!("error describing task queue with name {name}"))?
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

fn decode<T: Name + Default>(input: RawValue) -> anyhow::Result<T> {
    let [payload] = input.payloads.as_slice() else {
        anyhow::bail!("expected one deployment activity input");
    };
    let encoding = payload.metadata.get(ENCODING).context("missing encoding")?;
    ensure!(
        encoding.as_slice() == encoding::PROTO.as_bytes(),
        "expected binary protobuf"
    );
    if let Some(name) = payload.metadata.get(MESSAGE_TYPE) {
        ensure!(
            name.as_slice() == T::full_name().as_bytes(),
            "unexpected message type"
        );
    }
    Ok(T::decode(payload.data.as_slice())?)
}

fn drainage_result(count: usize) -> RawValue {
    encode(&drainage_info(count))
}

fn drainage_info(count: usize) -> VersionDrainageInfo {
    VersionDrainageInfo {
        status: if count == 0 {
            VersionDrainageStatus::Drained
        } else {
            VersionDrainageStatus::Draining
        } as i32,
        last_changed_time: None,
        last_checked_time: Some(SystemTime::now().into()),
    }
}

fn encode<T: Name>(info: &T) -> RawValue {
    let mut result = RawValue::empty();
    let payload = &mut result.payloads[0];
    payload
        .metadata
        .insert(ENCODING.into(), encoding::PROTO.as_bytes().to_vec());
    payload
        .metadata
        .insert(MESSAGE_TYPE.into(), T::full_name().into_bytes());
    payload.data = info.encode_to_vec();
    result
}

#[activities]
impl VersionActivities {
    #[activity(name = "StartWorkerDeploymentVersionWorkflow")]
    async fn start_version(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: RawValue,
    ) -> Result<(), ActivityError> {
        let workflow = ctx
            .info()
            .workflow_id
            .as_deref()
            .context("missing parent workflow")?;
        let request = crate::deployment::start_version(
            &self.matching.name,
            &self.matching.id,
            &format!("deployment workflow {workflow}"),
            decode(input)?,
            SystemTime::now(),
            self.matching.max_id_length,
        )
        .map_err(|err| {
            ActivityError::application(temporalio_common::error::ApplicationFailure::non_retryable(
                err,
            ))
        })?;
        self.matching
            .history
            .start_workflow_execution(tonic::Request::new(request))
            .await?;
        Ok(())
    }

    #[activity(name = "MigrateScheduleToChasm")]
    async fn schedule_migrate(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: RawValue,
    ) -> Result<(), ActivityError> {
        crate::scheduler::migrate(
            &self.matching.id,
            &self.matching.scheduler_settings,
            self.matching.migration.as_ref(),
            decode(input)?,
        )
        .await
        .map_err(|error| {
            let info = error.application_info();
            ActivityError::application(
                temporalio_common::error::ApplicationFailure::builder(
                    error.failure().message.clone(),
                )
                .type_name(info.map(|i| i.r#type.clone()).unwrap_or_default())
                .non_retryable(info.is_some_and(|i| i.non_retryable))
                .build(),
            )
        })
    }

    #[activity(name = "StartWorkflow")]
    async fn schedule_start(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: RawValue,
    ) -> Result<RawValue, ActivityError> {
        schedule::start(&self.matching, decode(input)?).await
    }

    #[activity(name = "WatchWorkflow")]
    async fn schedule_watch(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: RawValue,
    ) -> Result<RawValue, ActivityError> {
        schedule::watch(&self.matching, ctx, decode(input)?).await
    }

    #[activity(name = "CancelWorkflow")]
    async fn schedule_cancel(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: RawValue,
    ) -> Result<(), ActivityError> {
        schedule::cancel(&self.matching, decode(input)?).await
    }

    #[activity(name = "TerminateWorkflow")]
    async fn schedule_terminate(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: RawValue,
    ) -> Result<(), ActivityError> {
        schedule::terminate(&self.matching, decode(input)?).await
    }

    #[activity(name = "SyncDeploymentVersionUserData")]
    async fn sync_version(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: RawValue,
    ) -> Result<RawValue, ActivityError> {
        let result = self.matching.sync_user_data(input, true).await;
        self.matching.record_slow_propagation(&ctx);
        Ok(result?)
    }

    #[activity(name = "SyncDeploymentVersionUserDataFromWorkerDeployment")]
    async fn sync_deployment(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: RawValue,
    ) -> Result<RawValue, ActivityError> {
        Ok(self.matching.sync_user_data(input, false).await?)
    }

    #[activity(name = "BatchActivityWithProtobuf")]
    async fn batch_activity(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: RawValue,
    ) -> Result<crate::batch::Progress, ActivityError> {
        let deps = &self.matching;
        crate::batch::execute(
            ctx,
            decode(input)?,
            &deps.name,
            &deps.id,
            &deps.frontend,
            deps.batch_rps,
            deps.batch_concurrency,
            deps.page_size,
        )
        .await
    }

    #[activity(name = "CheckIfTaskQueuesHavePollers")]
    async fn check_pollers(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: RawValue,
    ) -> Result<bool, ActivityError> {
        Ok(self.matching.has_pollers(input).await?)
    }

    #[activity(name = "CheckWorkerDeploymentUserDataPropagation")]
    async fn check_propagation(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: RawValue,
    ) -> Result<(), ActivityError> {
        let result = self.matching.propagate(input).await;
        self.matching.record_slow_propagation(&ctx);
        Ok(result?)
    }

    #[activity(name = "CheckUnversionedRampUserDataPropagation")]
    async fn check_ramp_propagation(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: RawValue,
    ) -> Result<(), ActivityError> {
        Ok(self.matching.propagate(input).await?)
    }

    #[activity(name = "GetVersionDrainageStatus")]
    async fn get_version_drainage_status(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: RawValue,
    ) -> Result<RawValue, ActivityError> {
        let version = decode::<Version>(input)?;
        Ok(drainage_result(pinned_count(&self.client, version).await?))
    }
}
async fn pinned_count(client: &Client, version: Version) -> anyhow::Result<usize> {
    let id = version::to_string_v32(Some(&version));
    let query = format!(
        "TemporalWorkerDeploymentVersion = '{}' AND TemporalWorkflowVersioningBehavior = 'Pinned' AND ExecutionStatus = 'Running'",
        id.replace('\'', "''")
    );
    let response = client
        .count_workflows(query, Default::default())
        .await
        .context("count pinned workflow executions")?;
    Ok(response.count())
}

/// Activity adapters for the isolated Go-compatible deployment workflow.
pub fn register_lifecycle(
    registry: &mut temporal_workflow::Registry,
    client: Client,
    matching: Arc<dyn MatchingService>,
    namespace_id: String,
) {
    use temporal_workflow::{Error, value};
    fn invalid(e: impl ToString) -> Error {
        Error::application(e.to_string(), "InvalidArgument", true)
    }
    fn failed(e: anyhow::Error) -> Error {
        Error::application(e.to_string(), "Internal", false)
    }
    crate::deployment::workflow::register_status(registry, client.clone());
    registry.activity("GetVersionDrainageStatus",move|ctx,input|{
        let client=client.clone();
        async move{
            let version=value::to_message(value::first(input.as_ref())).map_err(invalid)?;
            let count=tokio::select!{()=ctx.cancel.cancelled()=>return Err(Error::canceled(None)),result=pinned_count(&client,version)=>result.map_err(failed)?};
            Ok(Some(value::single(value::message(&drainage_info(count)))))
        }
    });
    registry.activity("CheckIfTaskQueuesHavePollers",move|ctx,input|{
        let matching=matching.clone();
        let id=namespace_id.clone();
        async move{
            let args=value::to_message(value::first(input.as_ref())).map_err(invalid)?;
            let active=tokio::select!{()=ctx.cancel.cancelled()=>return Err(Error::canceled(None)),result=has_pollers(matching.as_ref(),&id,&ctx.info.namespace,args)=>result.map_err(failed)?};
            Ok(Some(value::single(value::json(&active))))
        }
    });
}
/// Use a namespace-bound SDK client for activity-only polling.
pub fn drainage_worker(
    runtime: &Runtime,
    client: Client,
    queue: &str,
    matching: NamespaceMatching,
) -> anyhow::Result<Worker> {
    ensure!(
        !queue.starts_with("temporal-sys-") && !queue.is_empty(),
        "use an isolated queue"
    );
    activity_worker(runtime, client, queue, matching)
}

fn activity_worker(
    runtime: &Runtime,
    client: Client,
    queue: &str,
    matching: NamespaceMatching,
) -> anyhow::Result<Worker> {
    let options = WorkerOptions::new(queue)
        .register_activities(VersionActivities {
            client: client.clone(),
            matching,
        })
        .build();
    Ok(Worker::new(runtime, client, options)?)
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    #[test]
    fn drainage_payload_reports_only_the_check_time() {
        for (count, expected) in [
            (0, VersionDrainageStatus::Drained),
            (2, VersionDrainageStatus::Draining),
        ] {
            let result = drainage_result(count);
            let payload = &result.payloads[0];
            assert_eq!(
                payload.metadata[MESSAGE_TYPE],
                VersionDrainageInfo::full_name().as_bytes()
            );
            let info = VersionDrainageInfo::decode(payload.data.as_slice()).unwrap();
            assert_eq!(info.status, expected as i32);
            assert!(info.last_checked_time.is_some());
            assert!(info.last_changed_time.is_none());
        }
    }
}
