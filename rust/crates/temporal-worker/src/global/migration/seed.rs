//! Sharded task-queue user data seeding for a disposable migration namespace.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use temporal_common::quotas::{RateLimiter, SimpleRateLimiter};
use temporal_persistence::{
    manager::{NamespaceReplicationQueue, TaskManager},
    types::ListTaskQueueUserDataEntriesRequest,
};
use temporal_proto::temporal::{
    api::workflowservice::v1::{
        DescribeNamespaceRequest, workflow_service_server::WorkflowService,
    },
    server::api::{
        enums::v1::ReplicationTaskType,
        replication::v1::{
            ReplicationTask, TaskQueueUserDataAttributes, replication_task::Attributes,
        },
    },
};
use temporal_workflow::value;

pub(crate) const SEED: &str = "ShardedSeedReplicationQueueWithUserDataEntries";

pub struct Seed {
    pub frontend: Arc<dyn WorkflowService>,
    pub tasks: TaskManager,
    pub queue: NamespaceReplicationQueue,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Params {
    namespace: String,
    page_size: i32,
    #[serde(rename = "RPS")]
    rps: f64,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Progress {
    next_page_token: Option<String>,
    index_in_page: usize,
}

impl Progress {
    fn record(&self, ctx: &ActivityContext) {
        ctx.heartbeat(Some(value::single(value::json(self))));
    }
}

#[async_trait]
impl Activities for Seed {
    async fn execute(
        &self,
        name: &str,
        ctx: ActivityContext,
        input: Option<Payloads>,
    ) -> Result<Option<Payloads>, Error> {
        let invalid =
            || Error::application("invalid migration seed scope", "InvalidArgument", true);
        let [arg] = input.as_ref().map_or(&[][..], |p| p.payloads.as_slice()) else {
            return Err(invalid());
        };
        let mut params: Params = value::from_json(Some(arg)).map_err(|_| invalid())?;
        if params.namespace.is_empty() {
            return Err(Error::application(
                "namespace is required",
                "InvalidArgument",
                true,
            ));
        }
        if name != SEED
            || ctx.info.is_local
            || params.namespace != ctx.info.namespace
            || !(0..=1000).contains(&params.page_size)
            || !(0.0..=1000.0).contains(&params.rps)
        {
            return Err(invalid());
        }
        if params.page_size == 0 {
            params.page_size = 20;
        }
        if params.rps == 0.0 {
            params.rps = 1.0;
        }
        tokio::select! {
            biased;
            () = ctx.cancel.cancelled() => Err(crate::service_error(&tonic::Status::cancelled("context canceled").into())),
            result = self.publish(&ctx, params) => result.map(|()| None),
        }
    }
}

impl Seed {
    async fn publish(&self, ctx: &ActivityContext, params: Params) -> Result<(), Error> {
        let mut request = tonic::Request::new(DescribeNamespaceRequest {
            namespace: params.namespace.clone(),
            ..Default::default()
        });
        CallerInfo::background(&params.namespace, caller_type::PREEMPTABLE)
            .apply(request.metadata_mut());
        let namespace_id = self
            .frontend
            .describe_namespace(request)
            .await
            .map_err(|e| crate::service_error(&e.into()))?
            .into_inner()
            .namespace_info
            .filter(|ns| ns.name == params.namespace && !ns.id.is_empty())
            .ok_or_else(|| {
                Error::application(
                    "invalid migration namespace identity",
                    "InvalidArgument",
                    true,
                )
            })?
            .id;
        let bad_progress = || {
            Error::application(
                "failed to load previous heartbeat details",
                "TypeError",
                true,
            )
        };
        let mut progress: Progress = match value::first(ctx.info.heartbeat_details.as_ref()) {
            Some(arg) => value::from_json(Some(arg)).map_err(|_| bad_progress())?,
            None => Progress::default(),
        };
        let mut token = STANDARD
            .decode(progress.next_page_token.as_deref().unwrap_or_default())
            .map_err(|_| bad_progress())?;
        let limiter = SimpleRateLimiter::new(params.rps, params.rps.ceil() as i64);
        loop {
            limiter
                .wait_n(1, None)
                .await
                .map_err(|e| Error::application(e.to_string(), "", false))?;
            let page = self
                .tasks
                .list_task_queue_user_data_entries(&ListTaskQueueUserDataEntriesRequest {
                    namespace_id: namespace_id.clone(),
                    page_size: params.page_size,
                    next_page_token: token,
                })
                .await
                .map_err(|e| crate::service_error(&e.into()))?;
            for (index, (task_queue_name, entry)) in page
                .entries
                .into_iter()
                .enumerate()
                .skip(progress.index_in_page)
            {
                // Go checkpoints the current index before publishing. A retry
                // may repeat this entry, but must never skip an unpublished one.
                progress.index_in_page = index;
                progress.record(ctx);
                let attributes = TaskQueueUserDataAttributes {
                    namespace_id: namespace_id.clone(),
                    task_queue_name,
                    user_data: Some(entry.data.into_message()),
                };
                let task = ReplicationTask {
                    task_type: ReplicationTaskType::TaskQueueUserData.into(),
                    attributes: Some(Attributes::TaskQueueUserDataAttributes(attributes)),
                    ..Default::default()
                };
                self.queue
                    .publish(&mut task.into())
                    .await
                    .map_err(|e| crate::service_error(&e.into()))?;
            }
            token = page.next_page_token;
            if token.is_empty() {
                return Ok(());
            }
            progress.next_page_token = Some(STANDARD.encode(&token));
            progress.index_in_page = 0;
            progress.record(ctx);
        }
    }
}
