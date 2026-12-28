//! DeleteExecutionsWorkflow orchestration. The caller supplies both activity implementations.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use temporal_common::payload::{self, ENCODING, encoding};
use temporal_proto::temporal::api::common::v1::{Payload, Payloads};
use temporal_workflow::{
    ActivityOptions, Context, ContinueAsNew, Duration, Error, Exit, Future, Selector,
    WorkflowResult, value,
};

use super::{contract::ReclaimResourcesParams, reclaim::DELETE_EXECUTIONS, workflow::options};

pub const DELETE_PAGE: &str = "DeleteExecutionsActivity";
pub const NEXT_PAGE: &str = "GetNextPageTokenActivity";
pub const STATS: &str = "stats";

/// Go embeds DeleteExecutionsParams into the parent and passes only the embedded fields.
pub(super) fn input(params: &ReclaimResourcesParams) -> Payload {
    let mut input = serde_json::to_value(params).expect("serializable reclamation input");
    input
        .as_object_mut()
        .expect("struct input")
        .remove("NamespaceDeleteDelay");
    value::json(&input)
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Counts {
    success_count: i64,
    error_count: i64,
}

fn timestamp(time: DateTime<Utc>) -> String {
    let text = time.to_rfc3339_opts(SecondsFormat::Nanos, true);
    format!(
        "{}Z",
        text.trim_end_matches('Z')
            .trim_end_matches('0')
            .trim_end_matches('.')
    )
}

fn stats(
    counts: Counts,
    total: i64,
    continued: i64,
    start: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Payloads {
    let processed = counts.success_count + counts.error_count;
    let remaining = if total > 0 { total - processed } else { 0 };
    let seconds = (now - start).num_seconds();
    let rate = if seconds > 0 { processed / seconds } else { 0 };
    let left = if rate > 0 { remaining / rate } else { 0 };
    let nanos = Duration::from_secs(left).0;
    value::single(value::json(&json!({
        "SuccessCount":counts.success_count,"ErrorCount":counts.error_count,
        "TotalExecutionsCount":total,"RemainingExecutionsCount":remaining,
        "ContinueAsNewCount":continued,"AverageRPS":rate,"StartTime":timestamp(start),
        "ApproximateTimeLeft":nanos,"ApproximateEndTime":timestamp(now+chrono::Duration::nanoseconds(nanos))
    })))
}

// A local []byte result uses binary/plain, while a token nested in JSON uses base64.
// Go decodes an empty binary marker for the final []byte result as nil.
fn token(data: Option<&Payloads>) -> Result<Option<String>, Error> {
    let Some(payload) = value::first(data) else {
        return Ok(None);
    };
    match payload.metadata.get(ENCODING).map(|v| &v[..]) {
        Some(bytes) if bytes == encoding::NIL.as_bytes() => Ok(None),
        Some(bytes) if bytes == encoding::BINARY.as_bytes() => {
            Ok((!payload.data.is_empty()).then(|| STANDARD.encode(&payload.data)))
        }
        _ => value::from_json(Some(payload))
            .map_err(|e| Error::application(e.to_string(), "", false)),
    }
}

#[derive(Default)]
struct Pending {
    selector: Selector,
    pages: BTreeMap<usize, Future>,
}

impl Pending {
    async fn finish_one(&mut self, ctx: &Context, counts: &Mutex<Counts>) -> Result<(), Error> {
        let index = self.selector.select(ctx).await.expect("pending page");
        let data = self
            .pages
            .remove(&index)
            .expect("selected page")
            .get()
            .await?;
        let page: Counts = value::from_json(value::first(data.as_ref()))
            .map_err(|e| Error::application(e.to_string(), "", false))?;
        let mut result = counts.lock().unwrap();
        result.success_count += page.success_count;
        result.error_count += page.error_count;
        Ok(())
    }
}

pub async fn run(ctx: &Context, mut params: ReclaimResourcesParams) -> WorkflowResult {
    for (missing, message) in [
        (params.namespace_id.is_empty(), "namespace ID is required"),
        (params.namespace.is_empty(), "namespace is required"),
    ] {
        if missing {
            return Err(Error::application(message, "InvalidArgument", true)
                .with_details(value::single(payload::nil()))
                .into());
        }
    }
    let start = match params.first_run_start_time.as_str() {
        "" | "0001-01-01T00:00:00Z" => ctx.now(),
        s => s
            .parse::<DateTime<Utc>>()
            .map_err(|e| Error::application(e.to_string(), "InvalidArgument", true))?,
    };
    params.first_run_start_time = timestamp(start);
    params.config.apply_defaults();
    let counts = Arc::new(Mutex::new(Counts {
        success_count: params.previous_success_count,
        error_count: params.previous_error_count,
    }));
    let snapshot = counts.clone();
    let total = params.total_executions_count;
    let continued = params.continue_as_new_count;
    ctx.set_timed_query_handler(STATS, move |_, now| {
        Ok(stats(
            *snapshot.lock().unwrap(),
            total,
            continued,
            start,
            now,
        ))
    });
    let config = &params.config;
    let mut pending = Pending::default();
    for _ in 0..config.pages_per_execution {
        // The workflow and activity workers poll different queues. Capture the
        // current cursor for both commands before advancing the visibility scan.
        let page = ctx.execute_activity(
            ActivityOptions {
                task_queue: "temporal-sys-delete-namespace-activity-tq".into(),
                disable_eager_execution: true,
                start_to_close: Duration::from_hours(1),
                heartbeat: Duration::from_secs(10),
                retry_policy: options().retry_policy,
                ..Default::default()
            },
            DELETE_PAGE,
            [value::json(&json!({
                "Namespace": params.namespace,
                "NamespaceID": params.namespace_id,
                "RPS": config.delete_activity_rps,
                "ListPageSize": config.page_size,
                "NextPageToken": params.next_page_token
            }))],
        );
        let next = ctx
            .execute_local_activity(
                options(),
                NEXT_PAGE,
                [value::json(&json!({
                    "Namespace":params.namespace,"NamespaceID":params.namespace_id,
                    "PageSize":config.page_size,"NextPageToken":params.next_page_token
                }))],
            )
            .get()
            .await?;
        params.next_page_token = token(next.as_ref())?;
        pending
            .pages
            .insert(pending.selector.add_future(&page), page);
        if pending.pages.len() as i64 >= config.concurrent_delete_executions_activities {
            pending.finish_one(ctx, &counts).await?;
        }
        if params.next_page_token.is_none() {
            break;
        }
    }
    while !pending.pages.is_empty() {
        pending.finish_one(ctx, &counts).await?;
    }
    let counts = *counts.lock().unwrap();
    if params.next_page_token.is_none() {
        return Ok(Some(value::single(value::json(&counts))));
    }
    params.previous_success_count = counts.success_count;
    params.previous_error_count = counts.error_count;
    params.continue_as_new_count += 1;
    Err(Exit::ContinueAsNew(Box::new(ContinueAsNew {
        workflow_type: DELETE_EXECUTIONS.into(),
        input: Some(value::single(input(&params))),
        ..Default::default()
    })))
}
