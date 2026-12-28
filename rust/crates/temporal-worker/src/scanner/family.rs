//! Workflow-only scanner registrations. No activity implementation or service startup.
use serde::{Deserialize, Serialize};
use temporal_common::timestamp::to_proto_duration;
use temporal_proto::temporal::api::common::v1::RetryPolicy;
use temporal_workflow::{ActivityOptions, Duration, Error, Exit, Registry, value};

#[derive(Default, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct BuildIdInput {
    pub namespace_list_page_size: i64,
    pub task_queue_list_page_size: i64,
    pub ignore_retention_time: bool,
}

#[derive(Clone, Copy)]
pub struct Scan {
    pub workflow: &'static str,
    pub activity: &'static str,
    pub queue: &'static str,
}

pub const BUILD_ID: Scan = Scan {
    workflow: "build-id-scavenger",
    activity: "scavenge-build-ids",
    queue: "temporal-sys-build-id-scavenger-taskqueue-0",
};

pub const INVARIANTS: [Scan; 3] = [
    Scan {
        workflow: "schedule-invariants-overdue-next-action-time-scanner",
        activity: "scan-schedule-invariants-overdue-next-action-time",
        queue: "temporal-sys-schedule-invariants-overdue-next-action-time-scanner-taskqueue-0",
    },
    Scan {
        workflow: "schedule-invariants-stuck-open-scanner",
        activity: "scan-schedule-invariants-stuck-open",
        queue: "temporal-sys-schedule-invariants-stuck-open-scanner-taskqueue-0",
    },
    Scan {
        workflow: "schedule-invariants-unknown-state-scanner",
        activity: "scan-schedule-invariants-unknown-state",
        queue: "temporal-sys-schedule-invariants-unknown-state-scanner-taskqueue-0",
    },
];

pub fn register_build_id(registry: &mut Registry) {
    registry.workflow(BUILD_ID.workflow, |ctx, input| async move {
        // The scanner service starts this workflow without arguments. Go still
        // passes the zero-valued input struct to the activity.
        let args: BuildIdInput = value::from_json(value::first(input.as_ref()))
            .map_err(|e| Error::application(e.0, "InvalidInput", true))?;
        let options = ActivityOptions {
            start_to_close: Duration::from_secs(6 * 3600),
            heartbeat: Duration::from_secs(30),
            ..Default::default()
        };
        ctx.execute_activity(options, BUILD_ID.activity, [value::json(&args)])
            .get()
            .await?;
        Ok(None)
    });
}

pub fn register_invariant(registry: &mut Registry, scan: Scan) {
    registry.workflow(scan.workflow, move |ctx, _| async move {
        let options = ActivityOptions {
            start_to_close: Duration::from_secs(365 * 24 * 3600),
            heartbeat: Duration::from_secs(30),
            retry_policy: Some(RetryPolicy {
                initial_interval: Some(to_proto_duration(Duration::from_secs(300))),
                backoff_coefficient: 1.0,
                maximum_attempts: 10,
                ..Default::default()
            }),
            ..Default::default()
        };
        // Go deliberately rebirths the scan even after exhausted activity retries.
        let _ = ctx.execute_activity(options, scan.activity, []).get().await;
        Err(Exit::ContinueAsNew(Default::default()))
    });
}
