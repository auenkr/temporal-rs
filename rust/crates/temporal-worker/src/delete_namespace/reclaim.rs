//! ReclaimResourcesWorkflow orchestration. No service or activity registration.
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use temporal_common::timestamp::to_proto_duration;
use temporal_proto::temporal::api::{
    common::v1::{Payloads, RetryPolicy},
    failure::v1::failure::FailureInfo,
};
use temporal_workflow::{
    ActivityOptions, CancelHandle, ChildOptions, Context, Duration, Error, value,
};

use super::{contract::ReclaimResourcesParams, workflow::options};

pub const DELETE_EXECUTIONS: &str = "temporal-sys-delete-executions-workflow";
pub const UPDATE_DELAY: &str = "update_namespace_delete_delay";
const ACTIVITY_QUEUE: &str = "temporal-sys-delete-namespace-activity-tq";

pub(super) fn activity_queue(_ctx: &Context) -> String {
    #[cfg(feature = "delete-namespace-eval")]
    if let Some(name) = _ctx.info().task_queue.strip_prefix("evals-reclaim-evals-")
        && uuid::Uuid::parse_str(name).is_ok()
    {
        return _ctx.info().task_queue;
    }
    ACTIVITY_QUEUE.into()
}

#[derive(Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "PascalCase")]
pub struct ReclaimResourcesResult {
    pub delete_success_count: i64,
    pub delete_error_count: i64,
    pub namespace_deleted: bool,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Counts {
    success_count: i64,
    error_count: i64,
}

fn invalid(message: &str) -> Error {
    Error::application(message, "InvalidArgument", true)
}

fn decode<T: DeserializeOwned + Default>(input: Option<&Payloads>) -> Result<T, Error> {
    value::from_json(value::first(input)).map_err(|e| Error::application(e.to_string(), "", false))
}

fn parse_delay(text: &str) -> Result<Duration, Error> {
    if text.is_empty() {
        return Err(invalid("delay duration is required"));
    }
    let delay = Duration::parse(text).map_err(|e| {
        invalid("unable to parse delay duration").with_cause(Error::application(
            e.to_string(),
            "",
            false,
        ))
    })?;
    if delay < Duration::ZERO {
        return Err(invalid("delay duration must be positive"));
    }
    if delay > Duration::from_hours(720) {
        return Err(invalid("delay duration must be less than 30 days"));
    }
    Ok(delay)
}

struct Delay {
    next: Duration,
    cancel: Option<CancelHandle>,
}

impl Delay {
    fn update(&mut self, delay: Duration) -> String {
        self.next = delay;
        let mut message = String::new();
        if let Some(cancel) = &self.cancel {
            cancel.cancel();
            message.push_str("Existing namespace delete delay timer is cancelled. ");
        }
        if delay.is_zero() {
            message.push_str("Namespace delete delay is removed.");
        } else {
            message.push_str(&format!("Namespace delete delay is updated to {delay}."));
        }
        message
    }
}

// The activity stops its own retries when progress stalls. Retry the enclosing workflow instead.
fn visibility_error(error: Error) -> Error {
    for failure in std::iter::successors(Some(error.failure()), |f| f.cause.as_deref()) {
        if let Some(FailureInfo::ApplicationFailureInfo(app)) = &failure.failure_info {
            if matches!(
                app.r#type.as_str(),
                "ExecutionsStillExist" | "NoProgress" | "NotDeletedExecutionsStillExist"
            ) {
                let count = decode::<i64>(app.details.as_ref()).unwrap_or_default();
                return Error::application(&failure.message, &app.r#type, false)
                    .with_details(value::single(value::json(&count)));
            }
            break;
        }
    }
    error
}

async fn delete_executions(
    ctx: &Context,
    params: &mut ReclaimResourcesParams,
) -> Result<Counts, Error> {
    let name = &params.namespace;
    let id = &params.namespace_id;
    if ctx.get_version("remove-std-vis", -1, 0) == -1 {
        ctx.execute_local_activity(
            options(),
            "IsAdvancedVisibilityActivity",
            [value::json(name)],
        )
        .get()
        .await?;
    }
    let count = ctx
        .execute_local_activity(
            options(),
            "CountExecutionsAdvVisibilityActivity",
            [value::json(id), value::json(name)],
        )
        .get()
        .await?;
    params.total_executions_count = decode(count.as_ref())?;
    if params.total_executions_count == 0 {
        return Ok(Counts::default());
    }
    let child = ctx.start_child_workflow(
        ChildOptions {
            workflow_id: format!("{DELETE_EXECUTIONS}/{name}"),
            retry_policy: options().retry_policy,
            ..Default::default()
        },
        DELETE_EXECUTIONS,
        [super::executions::input(params)],
    );
    let result = child.result.get().await?;
    let counts: Counts = decode(result.as_ref())?;
    ctx.execute_activity(
        ActivityOptions {
            task_queue: activity_queue(ctx),
            start_to_close: Duration::from_secs(30),
            schedule_to_close: Duration::from_hours(10),
            retry_policy: Some(RetryPolicy {
                initial_interval: Some(to_proto_duration(Duration::SECOND)),
                maximum_interval: Some(to_proto_duration(Duration::from_mins(2))),
                backoff_coefficient: 2.0,
                ..Default::default()
            }),
            ..Default::default()
        },
        "EnsureNoExecutionsAdvVisibilityActivity",
        [
            value::json(id),
            value::json(name),
            value::json(&counts.error_count),
        ],
    )
    .get()
    .await
    .map_err(visibility_error)?;
    Ok(counts)
}

pub async fn run(
    ctx: &Context,
    mut params: ReclaimResourcesParams,
) -> Result<ReclaimResourcesResult, Error> {
    if params.namespace_id.is_empty() {
        return Err(invalid("namespace ID is required"));
    }
    if params.namespace.is_empty() {
        return Err(invalid("namespace is required"));
    }
    params.config.apply_defaults();
    let delay = Arc::new(Mutex::new(Delay {
        next: Duration::from_nanos(params.namespace_delete_delay),
        cancel: None,
    }));
    let updates = delay.clone();
    ctx.set_update_handler(
        UPDATE_DELAY,
        |input| value::from_json::<String>(value::first(input)),
        |text| parse_delay(text).map(|_| ()),
        move |_, text| {
            let updates = updates.clone();
            async move {
                let parsed = parse_delay(&text)?;
                let reply = updates.lock().unwrap().update(parsed);
                Ok(Some(value::single(value::json(&reply))))
            }
        },
    )
    .await;
    let refresh = if ctx.get_version("namespace-refresh-dc", -1, 0) == -1 {
        Duration::from_secs(9)
    } else {
        let result = ctx
            .execute_local_activity(options(), "GetNamespaceCacheRefreshInterval", [])
            .get()
            .await?;
        Duration::from_nanos(decode(result.as_ref())?)
    };
    ctx.sleep(refresh + Duration::from_secs(2)).await?;
    let counts = delete_executions(ctx, &mut params).await?;
    loop {
        let (timer, duration) = {
            let mut state = delay.lock().unwrap();
            if state.next <= Duration::ZERO {
                break;
            }
            let (timer, cancel) = ctx.with_cancel();
            state.cancel = Some(cancel);
            (timer, std::mem::take(&mut state.next))
        };
        let _ = timer.sleep(duration).await;
    }
    ctx.execute_local_activity(
        options(),
        "DeleteNamespaceActivity",
        [
            value::json(&params.namespace_id),
            value::json(&params.namespace),
        ],
    )
    .get()
    .await?;
    Ok(ReclaimResourcesResult {
        delete_success_count: counts.success_count,
        delete_error_count: counts.error_count,
        namespace_deleted: true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delay_boundaries() {
        for bad in ["", "oops", "-1s", "720h1ns"] {
            let err = parse_delay(bad).unwrap_err();
            assert!(err.application_info().unwrap().non_retryable);
        }
        assert_eq!(parse_delay("720h").unwrap(), Duration::from_hours(720));
        let mut state = Delay {
            next: Duration::ZERO,
            cancel: None,
        };
        assert_eq!(
            state.update(parse_delay("90m").unwrap()),
            "Namespace delete delay is updated to 1h30m0s."
        );
        assert_eq!(
            state.update(parse_delay("0").unwrap()),
            "Namespace delete delay is removed."
        );
    }

    #[test]
    fn visibility_failure_retry_scope() {
        for kind in [
            "ExecutionsStillExist",
            "NoProgress",
            "NotDeletedExecutionsStillExist",
            "other",
        ] {
            let cause = Error::application("still present", kind, true)
                .with_details(value::single(value::json(&3)));
            let err = visibility_error(cause);
            let app = err.application_info().unwrap();
            assert_eq!(app.non_retryable, kind == "other");
            assert_eq!(decode::<i64>(app.details.as_ref()).unwrap(), 3);
        }
    }
}
