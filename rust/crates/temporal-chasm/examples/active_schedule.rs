//! Single-owner Actions fixture. One fixed-interval action, no production poller.
//! The SDK dispatch path can discard a committed response before recording it.
//! A fresh process recovers solely from the persisted protobuf. Without the
//! eval feature the example only emits the request for the Go control.
use prost::Message;
use std::{fs, io::Write, path::Path};
use temporal_common::{
    go::strconv,
    timestamp::{from_proto_timestamp, to_proto_timestamp},
};
use temporal_proto::temporal::{
    api::{
        enums::v1::{IndexedValueType, ScheduleOverlapPolicy, WorkflowIdReusePolicy},
        schedule::v1::{ScheduleSpec, schedule_action::Action},
        workflowservice::v1::StartWorkflowExecutionRequest,
    },
    server::{
        api::schedule::v1::BufferedStart, chasm::lib::scheduler::proto::v1::SchedulerMigrationState,
    },
};
use temporal_searchattribute::{Value, encode_keyword, encode_value};
use uuid::Uuid;

fn persist(state: &SchedulerMigrationState) -> std::io::Result<()> {
    let mut f = fs::File::create("state.tmp")?;
    f.write_all(&state.encode_to_vec())?;
    f.sync_all()?;
    fs::rename("state.tmp", "state")?;
    fs::File::open(Path::new("."))?.sync_all()
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut state = SchedulerMigrationState::decode(fs::read("state")?.as_slice())?;
    let now = std::env::args()
        .nth(1)
        .ok_or("missing clock")?
        .parse::<i64>()?;
    let s = state.scheduler_state.as_mut().ok_or("missing scheduler")?;
    let schedule = s.schedule.as_ref().ok_or("missing schedule")?;
    let spec = schedule.spec.as_ref().ok_or("missing interval")?;
    let [interval] = spec.interval.as_slice() else {
        return Err("one interval required".into());
    };
    let period = interval.interval.ok_or("missing period")?;
    let skip = ScheduleOverlapPolicy::Skip as i32;
    let inv = state.invoker_state.as_mut().ok_or("missing invoker")?;
    let info = s.info.as_mut().ok_or("missing info")?;
    if s.closed
        || s.sentinel
        || s.workflow_migration.is_some()
        || !state.backfillers.is_empty()
        || !inv.cancel_workflows.is_empty()
        || !inv.terminate_workflows.is_empty()
        || !info.running_workflows.is_empty()
        || info.buffer_size != 0
        || schedule
            .state
            .as_ref()
            .is_none_or(|v| v.paused || v.limited_actions)
        || schedule
            .policies
            .as_ref()
            .is_none_or(|p| p.overlap_policy != skip)
        || period.seconds < 1
        || period.nanos != 0
        || interval.phase.unwrap_or_default() != Default::default()
        || *spec
            != (ScheduleSpec {
                interval: spec.interval.clone(),
                ..Default::default()
            })
        || state
            .last_completion_result
            .as_ref()
            .is_some_and(|r| r.failure.is_some() || r.success.is_some())
    {
        return Err("unsupported active schedule".into());
    }
    let Some(Action::StartWorkflow(target)) =
        schedule.action.as_ref().and_then(|a| a.action.as_ref())
    else {
        return Err("missing target".into());
    };
    if target.workflow_id.is_empty() || target.versioning_override.is_some() {
        return Err("unsupported target".into());
    }
    let g = state.generator_state.as_mut().ok_or("missing generator")?;
    let watermark = g.last_processed_time.ok_or("missing watermark")?;
    let mode = std::env::args().nth(2);
    let reply = match mode.as_deref() {
        #[cfg(feature = "eval-scheduler-dispatch")]
        Some("--dispatch" | "--lose-reply") => None,
        Some(arg) if arg.starts_with("--") => return Err("unsupported invocation mode".into()),
        other => other,
    };
    if inv.buffered_starts.is_empty() {
        if reply.is_some() {
            return Err("no durable start for reply".into());
        }
        let fire = watermark
            .seconds
            .div_euclid(period.seconds)
            .checked_add(1)
            .and_then(|n| n.checked_mul(period.seconds))
            .ok_or("interval overflow")?;
        if fire > now {
            return Ok(());
        }
        if now.saturating_sub(fire) >= period.seconds {
            return Err("catchup not supported".into());
        }
        let at = chrono::DateTime::from_timestamp(fire, 0).ok_or("bad fire time")?;
        let ms = at.timestamp_millis();
        let key = format!(
            "{}-{}-{}-{ms}-{ms}",
            strconv::quote(&s.namespace_id),
            strconv::quote(&s.schedule_id),
            s.conflict_token
        );
        let time = Some(to_proto_timestamp(at));
        inv.buffered_starts.push(BufferedStart {
            nominal_time: time,
            actual_time: time,
            desired_time: time,
            request_id: format!("sched-auto-{}", Uuid::new_v5(&Uuid::nil(), key.as_bytes())),
            workflow_id: format!("{}-{}", target.workflow_id, at.format("%Y-%m-%dT%H:%M:%SZ")),
            overlap_policy: skip,
            attempt: 1,
            ..Default::default()
        });
        g.last_processed_time = time;
    }
    let [b] = inv.buffered_starts.as_mut_slice() else {
        return Err("multiple starts".into());
    };
    if b.manual
        || b.attempt != 1
        || b.backoff_time.is_some()
        || b.overlap_policy != skip
        || b.request_id.is_empty()
        || b.workflow_id.is_empty()
        || b.nominal_time.is_none()
        || b.nominal_time != g.last_processed_time
        || b.actual_time != b.nominal_time
    {
        return Err("unsupported start".into());
    }
    if let Some(path) = reply {
        let result = BufferedStart::decode(fs::read(path)?.as_slice())?;
        return acknowledge(&mut state, result);
    }
    if !b.run_id.is_empty() || b.completed.is_some() {
        return Ok(());
    }
    let mut attrs = target.search_attributes.clone().unwrap_or_default();
    attrs.indexed_fields.insert(
        "TemporalScheduledById".into(),
        encode_keyword(&s.schedule_id),
    );
    attrs.indexed_fields.insert(
        "TemporalScheduledStartTime".into(),
        encode_value(
            Some(&Value::from(from_proto_timestamp(b.nominal_time.as_ref()))),
            IndexedValueType::Datetime,
        )?,
    );
    let request = StartWorkflowExecutionRequest {
        namespace: s.namespace.clone(),
        workflow_id: b.workflow_id.clone(),
        request_id: b.request_id.clone(),
        identity: format!("temporal-scheduler-{}-{}", s.namespace, s.schedule_id),
        workflow_id_reuse_policy: WorkflowIdReusePolicy::RejectDuplicate as i32,
        completion_callbacks: vec![temporal_chasm::nexus::generate_callback(
            fs::read("ref")?,
            &b.request_id,
            true,
        )],
        search_attributes: Some(attrs),
        workflow_type: target.workflow_type.clone(),
        task_queue: target.task_queue.clone(),
        input: target.input.clone(),
        header: target.header.clone(),
        memo: target.memo.clone(),
        retry_policy: target.retry_policy.clone(),
        workflow_execution_timeout: target.workflow_execution_timeout,
        workflow_run_timeout: target.workflow_run_timeout,
        workflow_task_timeout: target.workflow_task_timeout,
        user_metadata: target.user_metadata.clone(),
        priority: target.priority.clone(),
        ..Default::default()
    };
    persist(&state)?;
    #[cfg(feature = "eval-scheduler-dispatch")]
    if let Some(action @ ("--dispatch" | "--lose-reply")) = mode.as_deref() {
        let result = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(dispatch(&request))?;
        if action == "--dispatch" {
            acknowledge(&mut state, result)?;
        }
    }
    // In SDK mode this is an observation of the sent request, never a relay.
    std::io::stdout().write_all(&request.encode_to_vec())?;
    Ok(())
}

fn acknowledge(
    state: &mut SchedulerMigrationState,
    result: BufferedStart,
) -> Result<(), Box<dyn std::error::Error>> {
    let s = state.scheduler_state.as_mut().ok_or("missing scheduler")?;
    let info = s.info.as_mut().ok_or("missing info")?;
    let inv = state.invoker_state.as_mut().ok_or("missing invoker")?;
    let [b] = inv.buffered_starts.as_mut_slice() else {
        return Err("one durable start required".into());
    };
    if result.request_id != b.request_id
        || result.workflow_id != b.workflow_id
        || result.run_id.is_empty()
        || result.start_time.is_none()
    {
        return Err("mismatched start result".into());
    }
    if !b.run_id.is_empty() {
        return if b.run_id == result.run_id {
            Ok(())
        } else {
            Err("conflicting run".into())
        };
    }
    b.run_id = result.run_id;
    b.start_time = result.start_time;
    b.has_callback = true;
    info.action_count = info
        .action_count
        .checked_add(1)
        .ok_or("action count overflow")?;
    if s.last_event_time.is_none()
        || from_proto_timestamp(s.last_event_time.as_ref())
            < from_proto_timestamp(b.start_time.as_ref())
    {
        s.last_event_time = b.start_time;
    }
    persist(state)?;
    Ok(())
}

#[cfg(feature = "eval-scheduler-dispatch")]
async fn dispatch(
    request: &StartWorkflowExecutionRequest,
) -> Result<BufferedStart, Box<dyn std::error::Error>> {
    use temporalio_client::{Connection, ConnectionOptions, Url};
    let address = std::env::var("TEMPORAL_ADDRESS")?;
    if address != "http://127.0.0.1:7233"
        || !request.namespace.starts_with("evals-")
        || request
            .task_queue
            .as_ref()
            .is_none_or(|q| q.name != "sentinel-test")
    {
        return Err("requires isolated scheduler fixture".into());
    }
    let options = ConnectionOptions::new(Url::parse(&address)?)
        .identity(request.identity.clone())
        .build();
    let connection = Connection::connect(options).await?;
    let mut client = connection.workflow_service();
    let response = client
        .start_workflow_execution(tonic::Request::new(Message::decode(
            request.encode_to_vec().as_slice(),
        )?))
        .await?
        .into_inner();
    if response.run_id.is_empty() {
        return Err("empty start run".into());
    }
    Ok(BufferedStart {
        request_id: request.request_id.clone(),
        workflow_id: request.workflow_id.clone(),
        run_id: response.run_id,
        start_time: Some(std::time::SystemTime::now().into()),
        ..Default::default()
    })
}
