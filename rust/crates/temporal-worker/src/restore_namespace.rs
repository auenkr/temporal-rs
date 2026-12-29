//! Namespace restore orchestration from `service/worker/restorenamespace`.
//! Only register on queues where both restore activities are served.
use serde::{Deserialize, Serialize};
use temporal_common::timestamp::to_proto_duration;
use temporal_proto::temporal::api::common::v1::{Memo, RetryPolicy};
use temporal_workflow::{ActivityOptions, Duration, Error, Registry, value};

mod completion;
mod execution;
mod pages;
pub use completion::{Provider, RefreshExecutions};
pub use execution::ExecutionRefresher;
pub use pages::{Page, Visibility};

pub const WORKFLOW: &str = "temporal-sys-restore-namespace";
pub const REFRESH: &str = "RefreshExecutions";
pub const COMPLETE: &str = "CompleteRestore";
pub const STATS_MEMO: &str = "RestoreStats";

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct Job {
    #[serde(rename = "NamespaceID")]
    pub namespace_id: String,
    #[serde(rename = "RestoreID")]
    pub restore_id: String,
    pub restore_version: i64,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct Stats {
    pub total_estimate: i64,
    pub processed_count: i64,
    pub skipped_count: i64,
    // Preserve the refresh host's original RFC3339 offset and fractional precision.
    pub refresh_start_time: String,
}

fn retry(initial: i64, coefficient: f64, maximum: i64) -> RetryPolicy {
    RetryPolicy {
        initial_interval: Some(to_proto_duration(Duration::from_secs(initial))),
        backoff_coefficient: coefficient,
        maximum_interval: Some(to_proto_duration(Duration::from_secs(maximum))),
        ..Default::default()
    }
}

pub fn register_workflow(registry: &mut Registry) {
    registry.workflow(WORKFLOW, |ctx, input| async move {
        let decode = |err: value::DecodeError| Error::application(err.to_string(), "", false);
        let job: Job = value::from_json(value::first(input.as_ref())).map_err(decode)?;
        let refresh = ActivityOptions {
            start_to_close: Duration::from_secs(20 * 365 * 24 * 60 * 60),
            heartbeat: Duration::from_secs(60),
            retry_policy: Some(retry(10, 1.7, 300)),
            ..Default::default()
        };
        let result = ctx
            .execute_activity(refresh, REFRESH, [value::json(&job)])
            .get()
            .await?;
        let stats: Stats = value::from_json(value::first(result.as_ref())).map_err(decode)?;
        let stats = value::json(&stats);
        ctx.upsert_memo(Memo {
            fields: [(STATS_MEMO.to_owned(), stats.clone())].into(),
        });
        let complete = ActivityOptions {
            start_to_close: Duration::from_secs(60),
            retry_policy: Some(retry(1, 2.0, 60)),
            ..Default::default()
        };
        ctx.execute_activity(complete, COMPLETE, [value::json(&job)])
            .get()
            .await?;
        Ok(Some(value::single(stats)))
    });
}

/// Both handlers must be available on every worker polling the restore queue.
#[async_trait::async_trait]
pub trait RestoreActivities: Send + Sync {
    async fn refresh(
        &self,
        ctx: temporal_workflow::ActivityContext,
        job: Job,
    ) -> Result<Stats, Error>;
    async fn complete(
        &self,
        ctx: temporal_workflow::ActivityContext,
        job: Job,
    ) -> Result<(), Error>;
}

pub(crate) fn register(registry: &mut Registry, activities: std::sync::Arc<dyn RestoreActivities>) {
    register_workflow(registry);
    let refresh = activities.clone();
    registry.activity(REFRESH, move |ctx, input| {
        let refresh = refresh.clone();
        async move {
            let job = value::from_json(value::first(input.as_ref()))
                .map_err(|e| Error::application(e.to_string(), "InvalidArgument", true))?;
            let stats = refresh.refresh(ctx, job).await?;
            Ok(Some(value::single(value::json(&stats))))
        }
    });
    registry.activity(COMPLETE, move |ctx, input| {
        let activities = activities.clone();
        async move {
            let job = value::from_json(value::first(input.as_ref()))
                .map_err(|e| Error::application(e.to_string(), "InvalidArgument", true))?;
            activities.complete(ctx, job).await?;
            Ok(None)
        }
    });
}
