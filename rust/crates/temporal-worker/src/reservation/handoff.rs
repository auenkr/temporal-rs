//! One isolated, non-sticky workflow task between two Go scheduler workers.
//! Only accept a fresh paused schedule with an exhausted next-time cache and
//! exactly one manual trigger. Reject any other history before starting work.

use anyhow::{Context, ensure};
use prost::{Message, Name};
use temporal_common::{
    payload::{self, ENCODING, MESSAGE_TYPE, encoding, payloads},
    timestamp::from_proto_timestamp,
};
use temporal_proto::temporal::{
    api::{
        command::v1::{
            Command, ModifyWorkflowPropertiesCommandAttributes, RecordMarkerCommandAttributes,
            command::Attributes,
        },
        common::v1::{Memo, Payload, Payloads, WorkflowExecution},
        enums::v1::{CommandType, TaskQueueKind, WorkflowExecutionStatus},
        history::v1::history_event::Attributes as Event,
        schedule::v1::{
            ScheduleActionResult, ScheduleListInfo, SchedulePatch, schedule_action::Action,
        },
        taskqueue::v1::TaskQueue,
        workflowservice::v1::{
            PollWorkflowTaskQueueRequest, PollWorkflowTaskQueueResponse,
            RespondWorkflowTaskCompletedRequest,
        },
    },
    server::api::schedule::v1::{
        BufferedStart, NextTimeCache, StartScheduleArgs, StartWorkflowResponse,
    },
};
use temporalio_client::Connection;
use uuid::Uuid;

const IDENTITY: &str = "rust-schedule-handoff";

fn argument<T: Name + Default>(input: Option<&Payloads>) -> anyhow::Result<T> {
    let [p] = input.context("missing arguments")?.payloads.as_slice() else {
        anyhow::bail!("expected one argument")
    };
    let wire = p.metadata.get(ENCODING).context("no argument encoding")?;
    if wire == encoding::PROTO_JSON.as_bytes() {
        return Ok(temporal_persistence::serialization::json::decode(
            &p.data, false,
        )?);
    }
    ensure!(wire == encoding::PROTO.as_bytes(), "expected protobuf");
    Ok(T::decode(&p.data[..])?)
}

fn marker(name: &str, details: [(&str, Payload); 2]) -> Command {
    Command {
        command_type: CommandType::RecordMarker as i32,
        attributes: Some(Attributes::RecordMarkerCommandAttributes(
            RecordMarkerCommandAttributes {
                marker_name: name.to_owned(),
                details: details
                    .into_iter()
                    .map(|(name, p)| (name.to_owned(), payloads([p])))
                    .collect(),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

// The SDK and server generate separate Rust types for the public protocol.
// Keep internal marker construction and Go history checks on the server types.
fn sdk_message<T: Message + Default>(message: &impl Message) -> Result<T, prost::DecodeError> {
    T::decode(message.encode_to_vec().as_slice())
}

pub async fn manual_trigger(
    connection: Connection,
    namespace: String,
    queue: String,
) -> anyhow::Result<()> {
    ensure!(
        queue.starts_with("eval-schedule-handoff-"),
        "requires dedicated evaluation queue"
    );
    let mut client = connection.workflow_service();
    let request = PollWorkflowTaskQueueRequest {
        namespace: namespace.clone(),
        identity: IDENTITY.into(),
        task_queue: Some(TaskQueue {
            name: queue,
            kind: TaskQueueKind::Normal as i32,
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut poll = tonic::Request::new(sdk_message(&request)?);
    // The frontend refuses a long poll without a deadline.
    poll.set_timeout(std::time::Duration::from_secs(70));
    let task: PollWorkflowTaskQueueResponse =
        sdk_message(&client.poll_workflow_task_queue(poll).await?.into_inner())?;
    ensure!(
        task.workflow_type
            .as_ref()
            .is_some_and(|t| t.name == super::schedule::NAME),
        "expected scheduler"
    );
    ensure!(
        task.next_page_token.is_empty()
            && task.queries.is_empty()
            && task.query.is_none()
            && task.messages.is_empty(),
        "incomplete or mixed workflow task"
    );
    let run = task.workflow_execution.context("missing execution")?;
    let mut args = None;
    let mut trigger = None;
    let mut list = None;
    let mut side_effect = 0_i64;
    for event in task.history.context("missing history")?.events {
        match event.attributes.context("missing event attributes")? {
            Event::WorkflowExecutionStartedEventAttributes(start) => {
                ensure!(
                    event.event_id == 1 && start.continued_execution_run_id.is_empty(),
                    "expected first run"
                );
                args = Some(argument::<StartScheduleArgs>(start.input.as_ref())?);
            }
            Event::MarkerRecordedEventAttributes(m) if m.marker_name == "SideEffect" => {
                let cache: NextTimeCache = argument(m.details.get("data"))?;
                ensure!(
                    cache.version == 12 && cache.completed && cache.next_times.is_empty(),
                    "unsupported time cache"
                );
                let [id] = m
                    .details
                    .get("side-effect-id")
                    .context("missing side effect id")?
                    .payloads
                    .as_slice()
                else {
                    anyhow::bail!("invalid side effect id")
                };
                side_effect += 1;
                ensure!(
                    payload::decode::<i64>(id)? == side_effect,
                    "side effect sequence mismatch"
                );
            }
            Event::MarkerRecordedEventAttributes(m) if m.marker_name == "MutableSideEffect" => {}
            Event::WorkflowPropertiesModifiedEventAttributes(m) => {
                let memo = m.upserted_memo.context("missing memo")?;
                list = Some(ScheduleListInfo::decode(
                    &memo
                        .fields
                        .get("ScheduleInfo")
                        .context("missing ScheduleInfo")?
                        .data[..],
                )?);
            }
            Event::WorkflowExecutionSignaledEventAttributes(signal) => {
                ensure!(
                    event.event_id > task.previous_started_event_id
                        && signal.signal_name == "patch"
                        && trigger.is_none(),
                    "unexpected signal"
                );
                let patch: SchedulePatch = argument(signal.input.as_ref())?;
                ensure!(
                    patch.pause.is_empty()
                        && patch.unpause.is_empty()
                        && patch.backfill_request.is_empty(),
                    "expected only a trigger"
                );
                trigger = Some(patch.trigger_immediately.context("missing trigger")?);
            }
            Event::WorkflowTaskScheduledEventAttributes(_)
            | Event::WorkflowTaskStartedEventAttributes(_)
            | Event::WorkflowTaskCompletedEventAttributes(_)
            | Event::WorkflowTaskTimedOutEventAttributes(_)
            | Event::UpsertWorkflowSearchAttributesEventAttributes(_) => {}
            _ => anyhow::bail!("unsupported event {}", event.event_id),
        }
    }
    let args = args.context("missing scheduler input")?;
    let internal = args.state.context("missing scheduler state")?;
    let schedule = args.schedule.context("missing schedule")?;
    let mut list = list.context("missing schedule memo")?;
    ensure!(
        side_effect > 0
            && args.initial_patch.is_none()
            && list.paused
            && list.recent_actions.is_empty()
            && internal.namespace == namespace
            && internal.buffered_starts.is_empty()
            && args.info.is_none()
            && internal.ongoing_backfills.is_empty(),
        "unsupported initial state"
    );
    let Action::StartWorkflow(target) = schedule
        .action
        .and_then(|a| a.action)
        .context("missing action")?;
    let trigger = trigger.context("missing patch")?;
    let time = trigger.scheduled_time.context("missing trigger time")?;
    let start = BufferedStart {
        actual_time: Some(time),
        nominal_time: Some(time),
        manual: true,
        overlap_policy: trigger.overlap_policy,
        ..Default::default()
    };
    // A stable UUID batch keeps a retry of this workflow task idempotent.
    let ids: Vec<_> = (0..10)
        .map(|i| {
            Uuid::new_v5(
                &Uuid::NAMESPACE_OID,
                format!("{}:start:{i}", run.run_id).as_bytes(),
            )
            .to_string()
        })
        .collect();
    let side = marker(
        "SideEffect",
        [
            ("side-effect-id", payload::encode(&(side_effect + 1))?),
            ("data", payload::encode(&ids)?),
        ],
    );
    let mut req = super::schedule::start_request(&target, &internal, &start, ids[0].clone());
    req.namespace = namespace.clone();
    let workflow_id = req.workflow_id.clone();
    let started = client
        .start_workflow_execution(tonic::Request::new(sdk_message(&req)?))
        .await?
        .into_inner();
    let result = StartWorkflowResponse {
        run_id: started.run_id.clone(),
        real_start_time: Some(std::time::SystemTime::now().into()),
    };
    let replay_time = from_proto_timestamp(result.real_start_time.as_ref()).to_rfc3339();
    let data = payload::encode(&serde_json::json!({
        "ActivityID":"1", "ActivityType":"StartWorkflow", "ReplayTime":replay_time, "Attempt":1, "Backoff":0
    }))?;
    let response = Payload {
        metadata: [
            (ENCODING.into(), encoding::PROTO.as_bytes().into()),
            (
                MESSAGE_TYPE.into(),
                StartWorkflowResponse::full_name().into(),
            ),
        ]
        .into(),
        data: result.encode_to_vec().into(),
        ..Default::default()
    };
    let local = marker("LocalActivity", [("data", data), ("result", response)]);
    list.recent_actions.push(ScheduleActionResult {
        schedule_time: Some(time),
        actual_time: result.real_start_time,
        start_workflow_result: Some(WorkflowExecution {
            workflow_id,
            run_id: started.run_id,
        }),
        start_workflow_status: WorkflowExecutionStatus::Running as i32,
    });
    let memo = Command {
        command_type: CommandType::ModifyWorkflowProperties as i32,
        attributes: Some(Attributes::ModifyWorkflowPropertiesCommandAttributes(
            ModifyWorkflowPropertiesCommandAttributes {
                upserted_memo: Some(Memo {
                    fields: [(
                        "ScheduleInfo".into(),
                        payload::from_bytes(list.encode_to_vec()),
                    )]
                    .into(),
                }),
            },
        )),
        ..Default::default()
    };
    let completion = RespondWorkflowTaskCompletedRequest {
        task_token: task.task_token,
        namespace,
        identity: IDENTITY.into(),
        commands: vec![side, local, memo],
        ..Default::default()
    };
    client
        .respond_workflow_task_completed(tonic::Request::new(sdk_message(&completion)?))
        .await?;
    Ok(())
}
