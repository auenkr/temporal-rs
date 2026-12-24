//! Deployment activity registration. Do not poll the shared per-namespace queue until
//! the remaining activities are implemented: matching routes by queue, not activity type.

use std::{sync::Arc, time::SystemTime};

use anyhow::{Context, ensure};
use prost::{Message, Name};
use temporal_common::payload::{ENCODING, MESSAGE_TYPE, encoding};
use temporal_proto::temporal::api::{
    deployment::v1::VersionDrainageInfo, enums::v1::VersionDrainageStatus,
};
use temporal_worker_versioning::{Version, version};
use temporalio_client::Client;
use temporalio_common::data_converters::RawValue;
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::{
    Runtime, TimerResult, Worker, WorkerOptions, WorkflowContext, WorkflowResult,
    WorkflowTermination,
    activities::{ActivityContext, ActivityError},
};

struct VersionActivities {
    client: Client,
}

fn decode_version(input: RawValue) -> anyhow::Result<Version> {
    let [payload] = input.payloads.as_slice() else {
        anyhow::bail!("expected one deployment version");
    };
    let encoding = payload.metadata.get(ENCODING).context("missing encoding")?;
    ensure!(
        encoding.as_slice() == encoding::PROTO.as_bytes(),
        "expected binary protobuf"
    );
    if let Some(name) = payload.metadata.get(MESSAGE_TYPE) {
        ensure!(
            name.as_slice() == Version::full_name().as_bytes(),
            "unexpected message type"
        );
    }
    Ok(Version::decode(payload.data.as_slice())?)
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
    let mut result = RawValue::empty();
    let payload = &mut result.payloads[0];
    payload
        .metadata
        .insert(ENCODING.into(), encoding::PROTO.as_bytes().to_vec());
    payload.metadata.insert(
        MESSAGE_TYPE.into(),
        VersionDrainageInfo::full_name().into_bytes(),
    );
    payload.data = info.encode_to_vec();
    result
}

#[activities]
impl VersionActivities {
    #[activity(name = "GetVersionDrainageStatus")]
    async fn get_version_drainage_status(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: RawValue,
    ) -> Result<RawValue, ActivityError> {
        let version = decode_version(input)?;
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

/// Reserves the V1 schedule workflow ID while the CHASM schedule becomes visible.
/// This must be a durable timer, with the same duration as service/worker/dummy/workflow.go.
#[workflow]
#[derive(Default)]
struct ScheduleReservation;

#[workflow_methods]
impl ScheduleReservation {
    #[run(name = "temporal-sys-dummy-workflow")]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        match ctx.timer(std::time::Duration::from_secs(15 * 60)).await {
            TimerResult::Fired => Ok(()),
            TimerResult::Cancelled => Err(WorkflowTermination::cancelled()),
        }
    }
}

/// Replay an unmodified binary History from either SDK against the Rust implementation.
pub async fn replay_reservation(history: &[u8]) -> anyhow::Result<()> {
    use temporalio_common::protos::temporal::api::history::v1::History;
    use temporalio_sdk::workflow_replayer::{WorkflowReplayer, WorkflowReplayerOptions};

    let options = WorkflowReplayerOptions::new()
        .register_workflow::<ScheduleReservation>()?
        .build();
    WorkflowReplayer::new(options)?
        .replay_workflow(History::decode(history)?.into())
        .await?;
    Ok(())
}

/// Use a namespace-bound SDK client. Register workflow and activity polling together.
pub fn drainage_worker(runtime: &Runtime, client: Client, queue: &str) -> anyhow::Result<Worker> {
    ensure!(
        !queue.starts_with("temporal-sys-") && !queue.is_empty(),
        "use an isolated queue"
    );
    let options = WorkerOptions::new(queue)
        .register_workflow::<ScheduleReservation>()?
        .register_activities(VersionActivities {
            client: client.clone(),
        })
        .build();
    Ok(Worker::new(runtime, client, options)?)
}

#[cfg(test)]
mod tests {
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
