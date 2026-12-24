use std::sync::atomic::{AtomicI64, Ordering};

use async_trait::async_trait;
use temporal_proto::temporal::api::{
    command::v1::{Command, command::Attributes as CommandAttributes},
    common::v1::{WorkflowExecution, WorkflowType},
    enums::v1::{CommandType, EventType},
    history::v1::{
        History, TimerFiredEventAttributes, TimerStartedEventAttributes,
        WorkflowExecutionStartedEventAttributes, WorkflowExecutionUpdateAcceptedEventAttributes,
        WorkflowExecutionUpdateAdmittedEventAttributes,
        WorkflowExecutionUpdateCompletedEventAttributes, WorkflowTaskCompletedEventAttributes,
        WorkflowTaskStartedEventAttributes,
    },
    sdk::v1::WorkflowTaskCompletedMetadata,
    taskqueue::v1::TaskQueue,
    update::v1::Input,
    workflowservice::v1::{PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedRequest},
};

use super::*;
use crate::{
    Completion, Duration, Heartbeat, Registry, Responder, Run, WorkerOptions, WorkflowTask,
    history::tests::NoPages, replay, value,
};

struct NoHeartbeat;

#[async_trait]
impl Responder for NoHeartbeat {
    async fn heartbeat(&self, _: RespondWorkflowTaskCompletedRequest) -> Result<Heartbeat, String> {
        Err("no heartbeat expected".to_owned())
    }
}

fn number(input: Option<&Payloads>) -> Result<i64, DecodeError> {
    value::from_json(value::first(input))
}

/// Adds up numbers, each after a second, and ends once the sum is 3.
async fn add_up(context: Context, _: Option<Payloads>) -> crate::WorkflowResult {
    let sum = Arc::new(AtomicI64::new(0));
    let add = {
        let sum = sum.clone();
        move |context: Context, n: i64| {
            let sum = sum.clone();
            async move {
                context.sleep(Duration::from_secs(1)).await?;
                let sum = sum.fetch_add(n, Ordering::Relaxed) + n;
                Ok(Some(value::single(value::json(&sum))))
            }
        }
    };
    let check = |n: &i64| match n {
        ..0 => Err(plain("negative")),
        0 => panic!("zero"),
        _ => Ok(()),
    };
    context.set_update_handler("add", number, check, add).await;
    context
        .wait_until(|| sum.load(Ordering::Relaxed) >= 3 && context.all_handlers_finished())
        .await?;
    Ok(None)
}

fn registry() -> Arc<Registry> {
    let mut registry = Registry::new();
    registry.workflow("AddUp", add_up);
    Arc::new(registry)
}

fn new_run(flags_supported: bool) -> Run {
    let options = WorkerOptions {
        supports_sdk_metadata: flags_supported,
        ..Default::default()
    };
    Run::new(registry(), Arc::new(options))
}

fn add(id: &str, name: &str, n: i64) -> Request {
    Request {
        meta: Some(Meta {
            update_id: id.to_owned(),
            ..Default::default()
        }),
        input: Some(Input {
            name: name.to_owned(),
            args: Some(value::single(value::json(&n))),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn sent(id: &str, name: &str, n: i64, event_id: i64) -> Message {
    let body = add(id, name, n);
    request(
        format!("{id}/request"),
        id.to_owned(),
        event_id,
        Some(&body),
    )
}

/// Numbers the events from 1.
fn events(attributes: Vec<Attributes>) -> Vec<HistoryEvent> {
    use Attributes::*;
    let kind = |attributes: &Attributes| match attributes {
        WorkflowExecutionStartedEventAttributes(_) => EventType::WorkflowExecutionStarted,
        WorkflowTaskScheduledEventAttributes(_) => EventType::WorkflowTaskScheduled,
        WorkflowTaskStartedEventAttributes(_) => EventType::WorkflowTaskStarted,
        WorkflowTaskCompletedEventAttributes(_) => EventType::WorkflowTaskCompleted,
        TimerStartedEventAttributes(_) => EventType::TimerStarted,
        TimerFiredEventAttributes(_) => EventType::TimerFired,
        WorkflowExecutionUpdateAdmittedEventAttributes(_) => {
            EventType::WorkflowExecutionUpdateAdmitted
        }
        WorkflowExecutionUpdateAcceptedEventAttributes(_) => {
            EventType::WorkflowExecutionUpdateAccepted
        }
        WorkflowExecutionUpdateCompletedEventAttributes(_) => {
            EventType::WorkflowExecutionUpdateCompleted
        }
        WorkflowExecutionCompletedEventAttributes(_) => EventType::WorkflowExecutionCompleted,
        other => panic!("unexpected {other:?}"),
    };
    (1..)
        .zip(attributes)
        .map(|(event_id, attributes)| HistoryEvent {
            event_id,
            event_type: kind(&attributes) as i32,
            attributes: Some(attributes),
            ..Default::default()
        })
        .collect()
}

fn started() -> Attributes {
    Attributes::WorkflowExecutionStartedEventAttributes(WorkflowExecutionStartedEventAttributes {
        task_queue: Some(TaskQueue {
            name: "queue".to_owned(),
            ..Default::default()
        }),
        ..Default::default()
    })
}

fn task_scheduled() -> Attributes {
    Attributes::WorkflowTaskScheduledEventAttributes(Default::default())
}

fn task_started(scheduled_event_id: i64) -> Attributes {
    Attributes::WorkflowTaskStartedEventAttributes(WorkflowTaskStartedEventAttributes {
        scheduled_event_id,
        ..Default::default()
    })
}

fn task_completed(flags: &[u32]) -> Attributes {
    Attributes::WorkflowTaskCompletedEventAttributes(WorkflowTaskCompletedEventAttributes {
        sdk_metadata: Some(WorkflowTaskCompletedMetadata {
            lang_used_flags: flags.to_vec(),
            ..Default::default()
        }),
        ..Default::default()
    })
}

fn accepted(id: &str, event_id: i64, body: Option<Request>) -> Attributes {
    Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(
        WorkflowExecutionUpdateAcceptedEventAttributes {
            protocol_instance_id: id.to_owned(),
            accepted_request_message_id: format!("{id}/request"),
            accepted_request_sequencing_event_id: event_id,
            accepted_request: body,
        },
    )
}

fn completed(id: &str) -> Attributes {
    Attributes::WorkflowExecutionUpdateCompletedEventAttributes(
        WorkflowExecutionUpdateCompletedEventAttributes {
            meta: Some(Meta {
                update_id: id.to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
}

fn timer_started(id: &str) -> Attributes {
    Attributes::TimerStartedEventAttributes(TimerStartedEventAttributes {
        timer_id: id.to_owned(),
        ..Default::default()
    })
}

fn timer_fired(id: &str, started_event_id: i64) -> Attributes {
    Attributes::TimerFiredEventAttributes(TimerFiredEventAttributes {
        timer_id: id.to_owned(),
        started_event_id,
    })
}

/// A workflow task with the events after `previous`. The last one is its start.
async fn process(
    run: &mut Run,
    events: &[HistoryEvent],
    previous: i64,
    skip: usize,
    messages: Vec<Message>,
) -> Result<RespondWorkflowTaskCompletedRequest, TaskError> {
    let response = PollWorkflowTaskQueueResponse {
        workflow_type: Some(WorkflowType {
            name: "AddUp".to_owned(),
        }),
        previous_started_event_id: previous,
        started_event_id: events.last().unwrap().event_id,
        history: Some(History {
            events: events[skip..].to_vec(),
        }),
        messages,
        ..Default::default()
    };
    let pages = Box::new(NoPages);
    let mut task = WorkflowTask { response, pages };
    match run.process(&mut task, &NoHeartbeat).await? {
        Some(Completion::Task(request)) => Ok(*request),
        other => panic!("unexpected {other:?}"),
    }
}

fn types(commands: &[Command]) -> Vec<CommandType> {
    commands.iter().map(Command::command_type).collect()
}

fn ids(messages: &[Message]) -> Vec<&str> {
    messages.iter().map(|m| m.id.as_str()).collect()
}

fn body<T: prost::Message + Name + Default>(message: &Message) -> T {
    message.body.as_ref().unwrap().to_msg().unwrap()
}

/// The history in which the first task brought an update that adds 3.
fn whole_history() -> Vec<HistoryEvent> {
    events(vec![
        started(),
        task_scheduled(),
        task_started(2),
        task_completed(&[3, 4]),
        accepted("u", 2, Some(add("u", "add", 3))),
        timer_started("6"),
        timer_fired("6", 6),
        task_scheduled(),
        task_started(8),
        task_completed(&[]),
        completed("u"),
        Attributes::WorkflowExecutionCompletedEventAttributes(Default::default()),
    ])
}

#[tokio::test]
async fn an_update_that_comes_with_the_first_task_waits_for_its_handler() {
    let history = whole_history();
    let mut run = new_run(true);
    let messages = vec![sent("u", "add", 3, 2)];
    let first = process(&mut run, &history[..3], 0, 0, messages)
        .await
        .unwrap();
    assert_eq!(
        types(&first.commands),
        [CommandType::ProtocolMessage, CommandType::StartTimer]
    );
    assert_eq!(first.sdk_metadata.unwrap().lang_used_flags, [3, 4]);
    let Some(CommandAttributes::ProtocolMessageCommandAttributes(command)) =
        &first.commands[0].attributes
    else {
        panic!("unexpected {:?}", first.commands[0]);
    };
    assert_eq!(command.message_id, "u/accept");
    assert_eq!(ids(&first.messages), ["u/accept"]);
    let acceptance: Acceptance = body(&first.messages[0]);
    assert_eq!(acceptance.accepted_request_message_id, "u/request");
    assert_eq!(acceptance.accepted_request_sequencing_event_id, 2);
    assert_eq!(acceptance.accepted_request, Some(add("u", "add", 3)));

    // The commands of the handler show which update they are for, but not the message.
    assert!(first.commands[0].event_group_markers.is_empty());
    let update = UpdateInfo {
        id: "u".to_owned(),
        name: "add".to_owned(),
    };
    assert_eq!(
        first.commands[1].event_group_markers,
        [event_group(&update)]
    );

    let second = process(&mut run, &history[..9], 3, 3, Vec::new())
        .await
        .unwrap();
    assert_eq!(
        types(&second.commands),
        [
            CommandType::ProtocolMessage,
            CommandType::CompleteWorkflowExecution
        ]
    );
    assert_eq!(ids(&second.messages), ["u/complete"]);
    let response: Response = body(&second.messages[0]);
    assert_eq!(response.meta.unwrap().update_id, "u");
    let sum = value::single(value::json(&3));
    let success = Some(outcome::Value::Success(sum));
    assert_eq!(response.outcome.unwrap().value, success);
}

#[tokio::test]
async fn another_worker_takes_an_accepted_update_over() {
    let history = whole_history();
    let mut run = new_run(true);
    let second = process(&mut run, &history[..9], 3, 0, Vec::new())
        .await
        .unwrap();
    // What the first worker sent does not go out again.
    assert_eq!(ids(&second.messages), ["u/complete"]);
    assert_eq!(second.commands.len(), 2);
}

async fn replay_events(events: Vec<HistoryEvent>) -> Result<(), TaskError> {
    let mut events = events;
    if let Some(Attributes::WorkflowExecutionStartedEventAttributes(started)) =
        &mut events[0].attributes
    {
        started.workflow_type = Some(WorkflowType {
            name: "AddUp".to_owned(),
        });
    }
    let execution = WorkflowExecution::default();
    replay(registry(), "default", execution, History { events }).await
}

#[tokio::test]
async fn updates_are_part_of_a_replay() {
    let history = whole_history();
    replay_events(history.clone()).await.unwrap();
    // The last commands have no events yet, so there is nothing to compare them with.
    replay_events(history[..9].to_vec()).await.unwrap();
    replay_events(history[..3].to_vec()).await.unwrap();

    let mut other = history.clone();
    other[10].attributes = Some(completed("other"));
    let error = replay_events(other).await.unwrap_err();
    assert!(matches!(error, TaskError::Mismatch(_)), "{error}");

    let mut without_body = history;
    without_body[4].attributes = Some(accepted("u", 2, None));
    let error = replay_events(without_body).await.unwrap_err();
    let expected = "missing body in message for update ID u";
    assert_eq!(error.to_string(), expected);
}

#[tokio::test]
async fn the_request_of_an_admitted_update_is_in_its_own_event() {
    let admitted = Attributes::WorkflowExecutionUpdateAdmittedEventAttributes(
        WorkflowExecutionUpdateAdmittedEventAttributes {
            request: Some(add("u", "add", 3)),
            ..Default::default()
        },
    );
    let history = events(vec![
        started(),
        admitted,
        task_scheduled(),
        task_started(3),
        task_completed(&[3, 4]),
        accepted("u", 2, None),
        timer_started("7"),
        timer_fired("7", 7),
        task_scheduled(),
        task_started(9),
    ]);
    // The server does not send a message for it.
    let mut run = new_run(true);
    let first = process(&mut run, &history[..4], 0, 0, Vec::new())
        .await
        .unwrap();
    assert_eq!(ids(&first.messages), ["u/accept"]);
    let mut run = new_run(true);
    let second = process(&mut run, &history, 4, 0, Vec::new()).await.unwrap();
    assert_eq!(ids(&second.messages), ["u/complete"]);
}

#[tokio::test]
async fn refused_updates_leave_no_trace_in_the_history() {
    let history = whole_history();
    let mut run = new_run(true);
    let mut undecodable = sent("text", "add", 1, 2);
    let mut text = add("text", "add", 1);
    text.input.as_mut().unwrap().args = Some(value::single(value::json("text")));
    undecodable.body = Some(any(&text));
    let messages = vec![
        sent("minus", "add", -1, 2),
        sent("zero", "add", 0, 2),
        undecodable,
        sent("other", "multiply", 1, 2),
    ];
    let completion = process(&mut run, &history[..3], 0, 0, messages)
        .await
        .unwrap();
    assert!(completion.commands.is_empty());
    let sent: Vec<_> = completion
        .messages
        .iter()
        .map(|message| {
            let failure = body::<Rejection>(message).failure.unwrap();
            let kind = Error::from(failure.clone())
                .application_info()
                .unwrap()
                .r#type
                .clone();
            (message.id.as_str(), failure.message, kind)
        })
        .collect();
    let sent: Vec<_> = sent
        .iter()
        .map(|(id, message, kind)| (*id, message.as_str(), kind.as_str()))
        .collect();
    assert_eq!(sent[0], ("minus/reject", "negative", ""));
    let panic = "update validator panic: zero";
    assert_eq!(sent[1], ("zero/reject", panic, "PanicError"));
    let undecodable = "unable to decode the input for update \"add\": ";
    assert!(sent[2].1.starts_with(undecodable), "{}", sent[2].1);
    assert_eq!((sent[2].0, sent[2].2), ("text/reject", "wrapError"));
    let unknown = "unknown update multiply. KnownUpdates=[add]";
    assert_eq!(sent[3], ("other/reject", unknown, ""));
}

#[tokio::test]
async fn a_server_without_flags_gets_messages_without_commands() {
    let history = whole_history();
    let mut run = new_run(false);
    let messages = vec![sent("u", "add", 3, 2)];
    let first = process(&mut run, &history[..3], 0, 0, messages)
        .await
        .unwrap();
    assert_eq!(types(&first.commands), [CommandType::StartTimer]);
    assert_eq!(ids(&first.messages), ["u/accept"]);
}

#[tokio::test]
async fn an_update_cannot_be_requested_twice() {
    let history = whole_history();
    let mut run = new_run(true);
    let messages = vec![sent("u", "add", 3, 2), sent("u", "add", 3, 2)];
    let error = process(&mut run, &history[..3], 0, 0, messages)
        .await
        .unwrap_err();
    assert!(matches!(error, TaskError::IllegalState(_)), "{error}");
}

#[tokio::test]
async fn messages_of_other_protocols_are_ignored() {
    let history = whole_history();
    let mut run = new_run(true);
    let mut message = sent("u", "add", 3, 2);
    message.body.as_mut().unwrap().type_url = "type.googleapis.com/other.v1.Request".to_owned();
    let first = process(&mut run, &history[..3], 0, 0, vec![message])
        .await
        .unwrap();
    assert!(first.messages.is_empty() && first.commands.is_empty());
}
