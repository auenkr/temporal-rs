//! Leaf workflows shared by the classic and sharded replication families.
use serde::{Deserialize, Serialize};
use temporal_common::{go::Duration, timestamp::to_proto_duration};
use temporal_proto::temporal::api::common::v1::RetryPolicy;
use temporal_workflow::{ActivityOptions, Error, Registry, value};

pub const CLASSIC: &str = "force-task-queue-user-data-replication";
pub const SHARDED: &str = "force-task-queue-user-data-replication-sharded";
const DONE: &str = "task-queue-user-data-replication-done";

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Params {
    page_size: i64,
    #[serde(rename = "RPS", serialize_with = "rate")]
    rps: f64,
    namespace: String,
}

// Go's encoding/json writes ordinary whole rates without a decimal suffix.
pub(super) fn rate<S: serde::Serializer>(v: &f64, serializer: S) -> Result<S::Ok, S::Error> {
    if v.fract() == 0.0 && v.abs() < 9_007_199_254_740_992.0 {
        serializer.serialize_i64(*v as i64)
    } else {
        serializer.serialize_f64(*v)
    }
}

/// Register only in a private workflow registry. No activity worker is started.
pub fn register(registry: &mut Registry) {
    register_classic(registry);
    register_sharded(registry);
}

pub(crate) fn register_classic(registry: &mut Registry) {
    bind(registry, CLASSIC, "SeedReplicationQueueWithUserDataEntries");
}

pub(crate) fn register_sharded(registry: &mut Registry) {
    bind(registry, SHARDED, "ShardedSeedReplicationQueueWithUserDataEntries");
}

fn bind(registry: &mut Registry, workflow: &str, activity: &'static str) {
        registry.workflow(workflow, move |ctx, input| async move {
            let params: Params = value::from_json(value::first(input.as_ref()))
                .map_err(|err| Error::application(err.to_string(), "", false))?;
            let parent = ctx.info().parent.ok_or_else(|| {
                Error::application("missing replication parent", "InvalidArgument", true)
            })?;
            let options = ActivityOptions {
                start_to_close: Duration::from_secs(7 * 24 * 3600),
                heartbeat: Duration::from_secs(30),
                retry_policy: Some(RetryPolicy {
                    initial_interval: Some(to_proto_duration(Duration::from_secs(10))),
                    maximum_interval: Some(to_proto_duration(Duration::from_secs(300))),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let result = ctx
                .execute_activity(options, activity, [value::json(&params)])
                .get()
                .await;
            // A continued parent has a new run ID. Notify its current run and
            // return the signal outcome even if seeding failed.
            let reason = result.err().map(|err| err.to_string()).unwrap_or_default();
            ctx.signal_workflow(&parent.workflow_id, "", DONE, [value::json(&reason)])
                .get()
                .await?;
            Ok(None)
        });
}
