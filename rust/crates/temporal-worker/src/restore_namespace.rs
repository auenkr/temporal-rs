//! Namespace restore orchestration from `service/worker/restorenamespace`.
//! Only register on queues where both restore activities are served.
pub mod activities;

use serde::{Deserialize, Serialize};
use temporal_common::timestamp::to_proto_duration;
use temporal_proto::temporal::api::common::v1::{Memo, RetryPolicy};
use temporal_workflow::{ActivityOptions, Duration, Error, Registry, value};

pub const WORKFLOW: &str = "temporal-sys-restore-namespace";
pub const REFRESH: &str = "RefreshExecutions";
pub const COMPLETE: &str = "CompleteRestore";
pub const STATS_MEMO: &str = "RestoreStats";

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Job {
    #[serde(rename = "NamespaceID")]
    namespace_id: String,
    #[serde(rename = "RestoreID")]
    restore_id: String,
    restore_version: i64,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Stats {
    total_estimate: i64,
    processed_count: i64,
    skipped_count: i64,
    // Preserve the refresh host's original RFC3339 offset and fractional precision.
    refresh_start_time: String,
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
