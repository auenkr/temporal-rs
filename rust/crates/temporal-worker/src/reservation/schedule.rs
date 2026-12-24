//! Isolated-queue execution for manually triggered legacy scheduler workflows.
//! Authoritative state is reconstructed from the history and carried to the next run.

use crate::scheduler::{add_start, can_take_scheduled_action, process_buffer, record_action};
use anyhow::{Context, bail, ensure};
use prost::{Message, Name};
use std::time::Duration;
use temporal_common::{
    payload::{self, ENCODING, MESSAGE_TYPE, encoding},
    timestamp::from_proto_timestamp,
};
use temporal_proto::temporal::{
    api::{
        common::v1::WorkflowExecution,
        enums::v1::{
            ScheduleOverlapPolicy as Policy, WorkflowExecutionStatus, WorkflowIdReusePolicy,
        },
        schedule::v1::{ScheduleActionResult, SchedulePatch, schedule_action::Action},
        workflowservice::v1::StartWorkflowExecutionRequest,
    },
    server::api::schedule::v1::{
        BufferedStart, DescribeResponse, FullUpdateRequest, StartScheduleArgs,
        StartWorkflowRequest, StartWorkflowResponse,
    },
};
use temporalio_common::protos::{
    coresdk::{
        activity_result::activity_resolution::Status,
        workflow_activation::{WorkflowActivation, workflow_activation_job::Variant as Job},
        workflow_commands::{
            ContinueAsNewWorkflowExecution, QueryResult, QuerySuccess, ScheduleActivity,
            query_result, workflow_command::Variant as Command,
        },
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::common::v1::Payload,
};

pub(super) const NAME: &str = "temporal-sys-scheduler-workflow";

fn decode<T: Name + Default>(args: &[Payload]) -> anyhow::Result<T> {
    let [arg] = args else {
        bail!("expected one {}", T::full_name())
    };
    let wire = arg.metadata.get(ENCODING).context("missing encoding")?;
    if wire.as_slice() == encoding::PROTO_JSON.as_bytes() {
        return Ok(temporal_persistence::serialization::json::decode(
            &arg.data, false,
        )?);
    }
    ensure!(
        wire.as_slice() == encoding::PROTO.as_bytes(),
        "expected protobuf"
    );
    Ok(T::decode(arg.data.as_slice())?)
}

fn encode<T: Name>(msg: &T) -> Payload {
    Payload {
        metadata: [
            (ENCODING.to_owned(), encoding::PROTO.as_bytes().to_vec()),
            (MESSAGE_TYPE.to_owned(), T::full_name().into_bytes()),
        ]
        .into(),
        data: msg.encode_to_vec(),
        ..Default::default()
    }
}

#[derive(Default)]
pub(super) struct Run {
    args: StartScheduleArgs,
    ready: std::collections::VecDeque<(BufferedStart, bool)>,
    pending: Option<(u32, String, BufferedStart, bool)>,
    continue_requested: bool,
}

impl Run {
    fn normalize(&mut self) {
        let schedule = self.args.schedule.get_or_insert_default();
        schedule.spec.get_or_insert_default();
        schedule.action.get_or_insert_default();
        schedule.state.get_or_insert_default();
        let policies = schedule.policies.get_or_insert_default();
        if policies.overlap_policy == 0 {
            policies.overlap_policy = Policy::Skip as i32;
        }
        if policies.catchup_window.is_none() {
            policies.catchup_window.get_or_insert_default().seconds = 365 * 86400;
        }
        let window = policies.catchup_window.as_mut().unwrap();
        if window.seconds < 10 {
            window.seconds = 10;
            window.nanos = 0;
        }
        self.args.info.get_or_insert_default();
        self.args.state.get_or_insert_default();
    }

    fn patch(
        &mut self,
        patch: SchedulePatch,
        activation: &WorkflowActivation,
    ) -> anyhow::Result<()> {
        ensure!(
            patch.backfill_request.is_empty(),
            "backfill requires a compiled schedule spec"
        );
        let internal = self.args.state.as_mut().unwrap();
        if let Some(trigger) = patch.trigger_immediately {
            let time = match trigger.scheduled_time {
                Some(time) => time,
                None => Message::decode(
                    activation
                        .timestamp
                        .as_ref()
                        .context("missing workflow time")?
                        .encode_to_vec()
                        .as_slice(),
                )?,
            };
            add_start(
                internal,
                self.args.info.as_mut().unwrap(),
                BufferedStart {
                    nominal_time: Some(time),
                    actual_time: Some(time),
                    manual: true,
                    overlap_policy: trigger.overlap_policy,
                    ..Default::default()
                },
                1000,
            );
        }
        let state = self.args.schedule.as_mut().unwrap().state.as_mut().unwrap();
        for (paused, notes) in [(true, patch.pause), (false, patch.unpause)] {
            if !notes.is_empty() {
                state.paused = paused;
                state.notes = notes;
                internal.conflict_token = internal.conflict_token.wrapping_add(1);
            }
        }
        Ok(())
    }

    pub(super) fn activate(
        &mut self,
        mut activation: WorkflowActivation,
        queue: &str,
    ) -> anyhow::Result<WorkflowActivationCompletion> {
        let mut commands = vec![];
        let mut query_only = true;
        for job in std::mem::take(&mut activation.jobs) {
            let job = job.variant.context("missing schedule job")?;
            query_only &= matches!(&job, Job::QueryWorkflow(_));
            match job {
                Job::InitializeWorkflow(start) => {
                    self.args = decode(&start.arguments)?;
                    self.normalize();
                    let state = self.args.state.as_mut().unwrap();
                    if state.last_processed_time.is_none() {
                        state.last_processed_time = Some(Message::decode(
                            activation
                                .timestamp
                                .as_ref()
                                .context("missing workflow time")?
                                .encode_to_vec()
                                .as_slice(),
                        )?);
                        state.conflict_token = 1;
                        self.args.info.as_mut().unwrap().create_time = state.last_processed_time;
                    }
                    if let Some(patch) = self.args.initial_patch.take() {
                        self.patch(patch, &activation)?;
                    }
                }
                Job::SignalWorkflow(signal) => match signal.signal_name.as_str() {
                    "patch" => self.patch(decode(&signal.input)?, &activation)?,
                    "force-continue-as-new" => self.continue_requested = true,
                    "update" => {
                        let update: FullUpdateRequest = decode(&signal.input)?;
                        let state = self.args.state.as_mut().unwrap();
                        if update.conflict_token == 0
                            || update.conflict_token == state.conflict_token
                        {
                            state.conflict_token = state.conflict_token.wrapping_add(1);
                            self.args.schedule = update.schedule;
                            self.normalize();
                            self.args.info.as_mut().unwrap().update_time = Some(Message::decode(
                                activation
                                    .timestamp
                                    .as_ref()
                                    .context("missing workflow time")?
                                    .encode_to_vec()
                                    .as_slice(),
                            )?);
                        }
                    }
                    other => bail!("unsupported scheduler signal {other}"),
                },
                Job::QueryWorkflow(query) => {
                    ensure!(
                        query.query_type == "describe",
                        "unsupported scheduler query"
                    );
                    let state = self.args.state.as_ref().unwrap();
                    let mut info = self.args.info.clone().unwrap();
                    info.buffer_size = state.buffered_starts.len() as i64;
                    let response = DescribeResponse {
                        schedule: self.args.schedule.clone(),
                        info: Some(info),
                        conflict_token: state.conflict_token,
                    };
                    commands.push(Command::RespondToQuery(QueryResult {
                        query_id: query.query_id,
                        variant: Some(query_result::Variant::Succeeded(QuerySuccess {
                            response: Some(encode(&response)),
                        })),
                    }));
                }
                Job::ResolveActivity(activity) => {
                    let (seq, workflow_id, start, exclusive) =
                        self.pending.take().context("no pending start")?;
                    ensure!(seq == activity.seq, "wrong start activity");
                    if let Some(Status::Completed(success)) = activity.result.and_then(|r| r.status)
                    {
                        let response: StartWorkflowResponse =
                            decode(&[success.result.context("empty start response")?])?;
                        record_action(
                            self.args.info.as_mut().unwrap(),
                            ScheduleActionResult {
                                schedule_time: start.actual_time,
                                actual_time: response.real_start_time,
                                start_workflow_result: Some(WorkflowExecution {
                                    workflow_id,
                                    run_id: response.run_id,
                                }),
                                start_workflow_status: WorkflowExecutionStatus::Running as i32,
                            },
                            exclusive,
                            12,
                            10,
                        );
                    }
                }
                Job::CancelWorkflow(_) => {
                    commands.push(Command::CancelWorkflowExecution(Default::default()));
                    return Ok(WorkflowActivationCompletion::from_cmds(
                        activation.run_id,
                        commands,
                    ));
                }
                Job::UpdateRandomSeed(_) => {}
                other => bail!("unsupported scheduler job {other:?}"),
            }
        }
        if !query_only && self.pending.is_none() {
            if self.continue_requested && self.ready.is_empty() {
                commands.push(Command::ContinueAsNewWorkflowExecution(
                    ContinueAsNewWorkflowExecution {
                        workflow_type: NAME.into(),
                        task_queue: queue.into(),
                        arguments: vec![encode(&self.args)],
                        ..Default::default()
                    },
                ));
            } else if let Some(command) = self.next_start(&activation, queue)? {
                commands.push(command);
            }
        }
        Ok(WorkflowActivationCompletion::from_cmds(
            activation.run_id,
            commands,
        ))
    }

    fn next_start(
        &mut self,
        activation: &WorkflowActivation,
        queue: &str,
    ) -> anyhow::Result<Option<Command>> {
        let internal = self.args.state.as_mut().unwrap();
        let info = self.args.info.as_mut().unwrap();
        let schedule = self.args.schedule.as_mut().unwrap();
        let Some(Action::StartWorkflow(target)) =
            schedule.action.as_ref().and_then(|a| a.action.as_ref())
        else {
            internal.buffered_starts.clear();
            return Ok(None);
        };
        if self.ready.is_empty() {
            let action = process_buffer(
                std::mem::take(&mut internal.buffered_starts),
                !info.running_workflows.is_empty(),
                schedule.policies.as_ref().unwrap().overlap_policy(),
            );
            info.overlap_skipped = info.overlap_skipped.wrapping_add(action.overlap_skipped());
            internal.buffered_starts = action.new_buffer;
            self.ready
                .extend(action.overlapping_starts.into_iter().map(|s| (s, false)));
            self.ready
                .extend(action.non_overlapping_start.map(|s| (s, true)));
        }
        while let Some((start, exclusive)) = self.ready.pop_front() {
            if !can_take_scheduled_action(
                schedule.state.as_mut().unwrap(),
                internal,
                start.manual,
                true,
            ) {
                continue;
            }
            let seq = activation
                .history_length
                .checked_add(2)
                .context("activity ID overflow")?;
            let request_id = if start.request_id.is_empty() {
                uuid::Uuid::new_v5(
                    &uuid::Uuid::NAMESPACE_OID,
                    format!("{}:{seq}", activation.run_id).as_bytes(),
                )
                .to_string()
            } else {
                start.request_id.clone()
            };
            let req = start_request(target, internal, &start, request_id);
            let workflow_id = req.workflow_id.clone();
            self.pending = Some((seq, workflow_id, start, exclusive));
            let request = StartWorkflowRequest {
                request: Some(req),
                ..Default::default()
            };
            return Ok(Some(Command::ScheduleActivity(ScheduleActivity {
                seq,
                activity_id: seq.to_string(),
                activity_type: "StartWorkflow".into(),
                task_queue: queue.to_owned(),
                arguments: vec![encode(&request)],
                schedule_to_close_timeout: Some(Duration::from_secs(60).try_into()?),
                start_to_close_timeout: Some(Duration::from_secs(10).try_into()?),
                do_not_eagerly_execute: true,
                ..Default::default()
            })));
        }
        Ok(None)
    }
}

pub(super) fn start_request(
    target: &temporal_proto::temporal::api::workflow::v1::NewWorkflowExecutionInfo,
    internal: &temporal_proto::temporal::server::api::schedule::v1::InternalState,
    start: &BufferedStart,
    request_id: String,
) -> StartWorkflowExecutionRequest {
    let nominal = from_proto_timestamp(start.nominal_time.as_ref())
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string();
    let workflow_id = if start.workflow_id.is_empty() {
        format!("{}-{nominal}", target.workflow_id)
    } else {
        start.workflow_id.clone()
    };
    let mut attributes = target.search_attributes.clone().unwrap_or_default();
    attributes.indexed_fields.insert(
        "TemporalScheduledStartTime".into(),
        payload::from_string(&nominal),
    );
    attributes.indexed_fields.insert(
        "TemporalScheduledById".into(),
        payload::from_string(&internal.schedule_id),
    );
    let mut req = StartWorkflowExecutionRequest {
        workflow_id: workflow_id.clone(),
        workflow_type: target.workflow_type.clone(),
        task_queue: target.task_queue.clone(),
        input: target.input.clone(),
        workflow_execution_timeout: target.workflow_execution_timeout,
        workflow_run_timeout: target.workflow_run_timeout,
        workflow_task_timeout: target.workflow_task_timeout,
        identity: format!(
            "temporal-scheduler-{}-{}",
            internal.namespace, internal.schedule_id
        ),
        request_id,
        workflow_id_reuse_policy: if start.manual {
            WorkflowIdReusePolicy::AllowDuplicate
        } else {
            WorkflowIdReusePolicy::RejectDuplicate
        } as i32,
        retry_policy: target.retry_policy.clone(),
        memo: target.memo.clone(),
        search_attributes: Some(attributes),
        header: target.header.clone(),
        user_metadata: target.user_metadata.clone(),
        priority: target.priority.clone(),
        versioning_override: target.versioning_override.clone(),
        ..Default::default()
    };
    if start.overlap_policy != Policy::AllowAll as i32 {
        req.last_completion_result = internal.last_completion_result.clone();
        req.continued_failure = internal.continued_failure.clone();
    }
    req
}
