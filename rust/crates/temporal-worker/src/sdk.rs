//! Deployment activity registration. Do not poll the shared per-namespace queue until
//! the remaining activities are implemented: matching routes by queue, not activity type.

use std::{sync::Arc, time::SystemTime};
mod schedule;
use temporal_common::quotas::SimpleRateLimiter;
use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService;

use anyhow::{Context, ensure};
use futures::{StreamExt, stream::FuturesUnordered};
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
            SyncDeploymentVersionUserDataResponse,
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

struct VersionActivities {
    client: Client,
    matching: NamespaceMatching,
}

pub struct NamespaceMatching {
    pub max_id_length: i64,
    pub history: Arc<dyn HistoryService>,
    pub max_blob_size: usize,
    pub start_limit: SimpleRateLimiter,
    pub local_sleep: std::time::Duration,
    pub frontend: temporal_proto::temporal::api::workflowservice::v1::workflow_service_client::WorkflowServiceClient<tonic::transport::Channel>,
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
        use matching::sync_deployment_user_data_request::Operation;
        let args = decode::<SyncDeploymentVersionUserDataRequest>(input)?;
        let version = args.version.unwrap_or_default();
        let mut writes = FuturesUnordered::new();
        for entry in args.sync {
            let mut req = matching::SyncDeploymentUserDataRequest {
                namespace_id: self.id.clone(),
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
                let result = self
                    .service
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
            return Err(err.into());
        }
        Ok(encode(&response))
    }

    async fn propagate(&self, input: RawValue) -> anyhow::Result<()> {
        let args = decode::<CheckWorkerDeploymentUserDataPropagationRequest>(input)?;
        let mut checks = FuturesUnordered::new();
        for (task_queue, version) in args.task_queue_max_versions {
            checks.push(
                self.service
                    .check_task_queue_user_data_propagation(tonic::Request::new(
                        matching::CheckTaskQueueUserDataPropagationRequest {
                            namespace_id: self.id.clone(),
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
            return Err(err.into());
        }
        Ok(())
    }

    #[allow(deprecated)]
    async fn has_pollers(&self, input: RawValue) -> anyhow::Result<bool> {
        let args = decode::<CheckTaskQueuesHavePollersActivityArgs>(input)?;
        let id = version::to_string_v32(args.worker_deployment_version.as_ref());
        for (name, types) in args.task_queues_and_types {
            let request = matching::DescribeTaskQueueRequest {
                namespace_id: self.id.clone(),
                desc_request: Some(DescribeTaskQueueRequest {
                    namespace: self.name.clone(),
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
            let response = self
                .service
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
    let info = VersionDrainageInfo {
        status: if count == 0 {
            VersionDrainageStatus::Drained
        } else {
            VersionDrainageStatus::Draining
        } as i32,
        last_changed_time: None,
        last_checked_time: Some(SystemTime::now().into()),
    };
    encode(&info)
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
        let id = version::to_string_v32(Some(&version));
        let query = format!(
            "TemporalWorkerDeploymentVersion = '{}' AND TemporalWorkflowVersioningBehavior = 'Pinned' AND ExecutionStatus = 'Running'",
            id.replace('\'', "''")
        );
        let response = self
            .client
            .count_workflows(query, Default::default())
            .await
            .context("count pinned workflow executions")?;
        Ok(drainage_result(response.count()))
    }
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

#[derive(Clone)]
pub struct BatchRuntime {
    pub history: Arc<dyn HistoryService>,
    pub namespace: String,
    pub frontend: String,
    pub page_size: i32,
    pub matching: Arc<dyn MatchingService>,
    pub config: Arc<temporal_dynamicconfig::Collection>,
    pub metrics: temporal_common::metrics::Handler,
}

use crate::{
    per_namespace::WorkerPlan,
    runtime::{NamespaceRuntime, RuntimeError},
};
use temporal_dynamicconfig::keys;
use temporal_namespace::Namespace;
use tokio_util::sync::CancellationToken;

#[async_trait::async_trait]
impl NamespaceRuntime for BatchRuntime {
    fn components(&self, ns: &Namespace) -> Vec<&'static str> {
        if ns.name() == self.namespace
            && keys::ENABLE_BATCHER_NAMESPACE
                .get(&self.config)
                .value(ns.name())
        {
            vec!["batcher"]
        } else {
            vec![]
        }
    }

    async fn run(
        &self,
        ns: Arc<Namespace>,
        components: Vec<&'static str>,
        plan: WorkerPlan,
        stop: CancellationToken,
    ) -> Result<(), RuntimeError> {
        if ns.name() != self.namespace
            || plan.namespace != self.namespace
            || components != ["batcher"]
        {
            return Err(RuntimeError::Fatal(
                "batch worker namespace mismatch".into(),
            ));
        }
        // The SDK runs a Tokio LocalSet even for an activity-only worker.
        // Construct it and drive it on one thread, joining it on shutdown.
        let handle = tokio::runtime::Handle::current();
        let runtime = self.clone();
        let child = stop.child_token();
        let _cancel = child.clone().drop_guard();
        tokio::task::spawn_blocking(move || {
            handle.block_on(runtime.serve(ns.id().to_owned(), plan, child))
        })
        .await
        .map_err(|e| RuntimeError::Fatal(e.to_string()))?
        .map_err(|e| RuntimeError::Start(e.to_string()))
    }
}

impl BatchRuntime {
    async fn serve(
        &self,
        id: String,
        plan: WorkerPlan,
        stop: CancellationToken,
    ) -> anyhow::Result<()> {
        use temporal_proto::temporal::api::workflowservice::v1::workflow_service_client::WorkflowServiceClient;
        use temporalio_client::{ClientOptions, Connection, ConnectionOptions, Url};
        let runtime = Runtime::from_current_tokio(Default::default())?;
        let url = Url::parse(&self.frontend)?;
        let options = ConnectionOptions::new(url)
            .identity(plan.options.identity.clone())
            .build();
        let connection = Connection::connect(options).await?;
        let client = Client::new(
            connection.clone(),
            ClientOptions::new(self.namespace.clone()).build(),
        )?;
        let rps = keys::SCHEDULER_NAMESPACE_START_WORKFLOW_RPS
            .get(&self.config)
            .value(&self.namespace)
            * plan.allocation.local as f64
            / plan.allocation.total as f64;
        let deps = NamespaceMatching {
            max_id_length: keys::MAX_ID_LENGTH_LIMIT.get(&self.config).get(),
            history: self.history.clone(),
            max_blob_size: usize::try_from(
                keys::BLOB_SIZE_LIMIT_ERROR
                    .get(&self.config)
                    .value(&self.namespace),
            )?,
            start_limit: SimpleRateLimiter::new(rps, (rps.ceil() as i64).max(1)),
            local_sleep: keys::SCHEDULER_LOCAL_ACTIVITY_SLEEP_LIMIT
                .get(&self.config)
                .value(&self.namespace)
                .to_std(),
            frontend: WorkflowServiceClient::connect(self.frontend.clone()).await?,
            batch_rps: keys::BATCHER_RPS.get(&self.config).value(&self.namespace) as f64,
            batch_concurrency: usize::try_from(
                keys::BATCHER_CONCURRENCY
                    .get(&self.config)
                    .value(&self.namespace),
            )?,
            page_size: self.page_size,
            id,
            name: self.namespace.clone(),
            metrics: self.metrics.clone(),
            service: self.matching.clone(),
        };
        let activities = activity_worker(&runtime, client, plan.task_queue, deps)?;
        let child = stop.child_token();
        let _cancel = child.clone().drop_guard();
        let workflow = crate::reservation::run_registered(
            connection,
            &self.namespace,
            plan.task_queue,
            child.clone(),
        );
        let activity = async {
            activities.run_until(child.cancelled()).await?;
            Ok::<_, anyhow::Error>(())
        };
        tokio::try_join!(workflow, activity)?;
        Ok(())
    }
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
