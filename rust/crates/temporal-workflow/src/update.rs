//! Workflow updates (`internal_update.go` of the Go SDK).
//!
//! The server sends an update as a message with a workflow task. The worker answers with messages, and
//! those that change the history also have a command that says where in it they belong.

use std::{
    collections::HashMap,
    future::poll_fn,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    sync::Arc,
    task::Poll,
};

use prost::{Message as _, Name};
use prost_types::Any;
use temporal_proto::temporal::api::{
    common::v1::Payloads,
    history::v1::{HistoryEvent, history_event::Attributes},
    protocol::v1::{Message, message::SequencingId},
    sdk::v1::{EventGroupMarker, event_group_marker},
    update::v1::{Acceptance, Meta, Outcome, Rejection, Request, Response, outcome},
};

use crate::{
    Context, Error,
    command::IllegalState,
    context::plain,
    env::{Env, Outcome as Ended, Task, lock},
    events::Refused,
    flags,
    local::panic_message,
    registry::Boxed,
    task::TaskError,
    value::DecodeError,
};

/// The update whose handler runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpdateInfo {
    pub id: String,
    pub name: String,
}

/// An update whose arguments are decoded.
pub(crate) trait Call: Send {
    fn validate(&self) -> Result<(), Error>;
    fn run(self: Box<Self>, context: Context) -> Boxed<Ended>;
}

pub(crate) type UpdateHandler =
    Arc<dyn Fn(Option<&Payloads>) -> Result<Box<dyn Call>, DecodeError> + Send + Sync>;

struct Decoded<I, V, R> {
    input: I,
    functions: Arc<(V, R)>,
}

impl<I, V, R, F> Call for Decoded<I, V, R>
where
    I: Send + 'static,
    V: Fn(&I) -> Result<(), Error> + Send + Sync + 'static,
    R: Fn(Context, I) -> F + Send + Sync + 'static,
    F: Future<Output = Ended> + Send + 'static,
{
    fn validate(&self) -> Result<(), Error> {
        (self.functions.0)(&self.input)
    }

    fn run(self: Box<Self>, context: Context) -> Boxed<Ended> {
        let Self { input, functions } = *self;
        Box::pin((functions.1)(context, input))
    }
}

pub(crate) fn handler<I, F>(
    decode: fn(Option<&Payloads>) -> Result<I, DecodeError>,
    validate: impl Fn(&I) -> Result<(), Error> + Send + Sync + 'static,
    run: impl Fn(Context, I) -> F + Send + Sync + 'static,
) -> UpdateHandler
where
    I: Send + 'static,
    F: Future<Output = Ended> + Send + 'static,
{
    let functions = Arc::new((validate, run));
    Arc::new(move |input| {
        let input = decode(input)?;
        let functions = functions.clone();
        Ok(Box::new(Decoded { input, functions }) as Box<dyn Call>)
    })
}

/// The event that a message of a replay has to agree with.
#[derive(Clone, Debug)]
enum Expected {
    Accepted {
        request_message_id: String,
        sequencing_event_id: i64,
    },
    Completed,
}

/// A message to the server.
#[derive(Clone, Debug)]
pub(crate) struct Outgoing {
    pub message: Message,
    /// Nothing for a rejection, which leaves no trace in the history.
    expected: Option<Expected>,
}

impl Outgoing {
    pub fn matches(&self, event: &HistoryEvent) -> bool {
        let instance = &self.message.protocol_instance_id;
        match (&self.expected, &event.attributes) {
            (
                Some(Expected::Accepted {
                    request_message_id,
                    sequencing_event_id,
                }),
                Some(Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(accepted)),
            ) => {
                accepted.protocol_instance_id == *instance
                    && accepted.accepted_request_message_id == *request_message_id
                    && accepted.accepted_request_sequencing_event_id == *sequencing_event_id
            }
            (
                Some(Expected::Completed),
                Some(Attributes::WorkflowExecutionUpdateCompletedEventAttributes(completed)),
            ) => completed.meta.as_ref().map_or("", |meta| &meta.update_id) == instance,
            _ => false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Requested,
    Accepted,
    Completed,
}

/// How far an update is.
#[derive(Debug)]
struct Protocol {
    state: State,
    request: Request,
    request_message_id: String,
    sequencing_event_id: i64,
}

/// The updates of a run by the ID of their protocol, and what to tell the server about them.
#[derive(Debug, Default)]
pub(crate) struct Updates {
    protocols: HashMap<String, Protocol>,
    pub outbox: Vec<Outgoing>,
}

impl Updates {
    pub fn forget_completed(&mut self) {
        self.protocols
            .retain(|_, protocol| protocol.state != State::Completed);
    }

    fn advance(
        &mut self,
        instance: &str,
        action: &str,
        from: State,
        to: State,
    ) -> Result<&mut Protocol, IllegalState> {
        let invalid = |protocol: Option<&Protocol>| {
            IllegalState(format!(
                "[TMPRL1100] invalid action {action:?} in update protocol {instance}: {:?}",
                protocol.map(|protocol| protocol.state)
            ))
        };
        match self.protocols.get_mut(instance) {
            Some(protocol) if protocol.state == from => {
                protocol.state = to;
                Ok(protocol)
            }
            protocol => Err(invalid(protocol.as_deref())),
        }
    }
}

fn message<T: prost::Message + Name>(instance: &str, step: &str, body: &T) -> Message {
    Message {
        id: format!("{instance}/{step}"),
        protocol_instance_id: instance.to_owned(),
        body: Some(any(body)),
        ..Default::default()
    }
}

fn any<T: prost::Message + Name>(body: &T) -> Any {
    Any {
        type_url: T::type_url(),
        value: body.encode_to_vec(),
    }
}

/// A request as the server sends it, made from an event.
pub(crate) fn request(
    id: String,
    instance: String,
    event_id: i64,
    request: Option<&Request>,
) -> Message {
    Message {
        id,
        protocol_instance_id: instance,
        sequencing_id: Some(SequencingId::EventId(event_id)),
        body: request.map(any),
    }
}

/// The event after which the workflow may see a message.
pub(crate) fn event_id(message: &Message) -> i64 {
    match message.sequencing_id {
        Some(SequencingId::EventId(id)) => id,
        _ => 0,
    }
}

impl Env {
    fn emit(&mut self, message: Message, expected: Option<Expected>) -> Result<(), IllegalState> {
        // Go asks for the flag even if there is no command to send.
        if self.try_use(flags::PROTOCOL_MESSAGE_COMMAND) && expected.is_some() {
            self.commands.protocol_message(message.id.clone())?;
        }
        self.updates.outbox.push(Outgoing { message, expected });
        Ok(())
    }

    fn accept_update(&mut self, instance: &str) -> Result<(), IllegalState> {
        let protocol =
            self.updates
                .advance(instance, "accept", State::Requested, State::Accepted)?;
        let acceptance = Acceptance {
            accepted_request_message_id: protocol.request_message_id.clone(),
            accepted_request_sequencing_event_id: protocol.sequencing_event_id,
            accepted_request: Some(std::mem::take(&mut protocol.request)),
        };
        let expected = Expected::Accepted {
            request_message_id: protocol.request_message_id.clone(),
            sequencing_event_id: protocol.sequencing_event_id,
        };
        self.emit(message(instance, "accept", &acceptance), Some(expected))
    }

    fn reject_update(&mut self, instance: &str, error: Error) -> Result<(), IllegalState> {
        let protocol =
            self.updates
                .advance(instance, "reject", State::Requested, State::Completed)?;
        let rejection = Rejection {
            rejected_request_message_id: protocol.request_message_id.clone(),
            rejected_request_sequencing_event_id: protocol.sequencing_event_id,
            rejected_request: Some(std::mem::take(&mut protocol.request)),
            failure: Some(error.into()),
        };
        self.emit(message(instance, "reject", &rejection), None)
    }

    fn complete_update(&mut self, instance: &str, result: Ended) -> Result<(), IllegalState> {
        self.updates
            .advance(instance, "complete", State::Accepted, State::Completed)?;
        let outcome = match result {
            Ok(result) => outcome::Value::Success(result.unwrap_or_default()),
            Err(error) => outcome::Value::Failure(error.into()),
        };
        let response = Response {
            meta: Some(Meta {
                update_id: instance.to_owned(),
                ..Default::default()
            }),
            outcome: Some(Outcome {
                value: Some(outcome),
            }),
        };
        let message = message(instance, "complete", &response);
        self.emit(message, Some(Expected::Completed))
    }

    /// Lets the coroutines of updates run that waited for this handler.
    pub fn start_queued_updates(&mut self, name: &str) {
        let queued = self.queued_updates.remove(name).unwrap_or_default();
        self.spawned_eagerly.extend(queued);
    }

    /// Once the workflow cannot go on, nobody will set a handler for the updates that are left. False
    /// if there are none.
    pub fn start_unhandled_updates(&mut self) -> bool {
        let queued = std::mem::take(&mut self.queued_updates);
        self.spawned_eagerly.extend(queued.into_values().flatten());
        !self.spawned_eagerly.is_empty()
    }
}

/// Takes a message of the server. The workflow sees it when it runs next.
pub(crate) fn receive(context: &Context, received: &Message) -> Result<(), Refused> {
    let body = received.body.as_ref();
    let full_name = body.map_or("", |body| {
        body.type_url.rsplit('/').next().unwrap_or_default()
    });
    // Go ignores the messages of protocols that it does not know.
    if full_name.rsplit_once('.').map(|(package, _)| package) != Some(Request::PACKAGE) {
        return Ok(());
    }
    let error = |message| Refused::Task(TaskError::History(message));
    if full_name != Request::full_name() {
        return Err(error(format!(
            "mismatched message type: got {:?}, want {full_name:?}",
            Request::full_name()
        )));
    }
    let request = Request::decode(body.map_or(&[][..], |body| &body.value))
        .map_err(|e| error(e.to_string()))?;
    let input = request.input.clone().unwrap_or_default();
    let update = UpdateInfo {
        id: request.meta.clone().unwrap_or_default().update_id,
        name: input.name.clone(),
    };
    let instance = received.protocol_instance_id.clone();
    let mut env = lock(&context.env);
    if env.updates.protocols.contains_key(&instance) {
        return Err(Refused::Illegal(IllegalState(format!(
            "[TMPRL1100] invalid action \"update request\" in update protocol {instance}"
        ))));
    }
    let protocol = Protocol {
        state: State::Requested,
        request,
        request_message_id: received.id.clone(),
        sequencing_event_id: event_id(received),
    };
    env.updates.protocols.insert(instance.clone(), protocol);

    let has_priority = env.try_use(flags::PRIORITY_UPDATE_HANDLING);
    let has_handlers = !env.update_handlers.is_empty();
    let name = update.name.clone();
    let task: Task = Box::pin(run(
        context.clone(),
        instance,
        update,
        input.args,
        has_priority,
    ));
    if !has_priority {
        env.spawned.push(task);
    } else if has_handlers {
        env.spawned_eagerly.push(task);
    } else {
        // The workflow has had no chance to set a handler yet.
        env.queued_updates.entry(name).or_default().push(task);
    }
    Ok(())
}

/// Lets the other coroutines run once. The caller says whether this counts as progress.
pub(crate) async fn yield_once() {
    let mut yielded = false;
    poll_fn(|_| {
        if std::mem::replace(&mut yielded, true) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
}

async fn run(
    context: Context,
    instance: String,
    update: UpdateInfo,
    input: Option<Payloads>,
    has_priority: bool,
) {
    if !has_priority && lock(&context.env).update_handlers.is_empty() {
        yield_once().await;
    }
    let reject = |error| context.with(|env| env.reject_update(&instance, error));
    let handler = {
        let env = lock(&context.env);
        env.update_handlers
            .get(&update.name)
            .cloned()
            .ok_or_else(|| {
                let known: Vec<_> = env.update_handlers.keys().map(String::as_str).collect();
                plain(format!(
                    "unknown update {}. KnownUpdates=[{}]",
                    update.name,
                    known.join(" ")
                ))
            })
    };
    let handler = match handler {
        Ok(handler) => handler,
        Err(error) => return reject(error),
    };
    let call = match handler(input.as_ref()) {
        Ok(call) => call,
        Err(error) => {
            let message = format!(
                "unable to decode the input for update {:?}: {error}",
                update.name
            );
            let error = Error::application(message, "wrapError", false).with_cause(plain(error));
            return reject(error);
        }
    };
    let replaying = {
        let mut env = lock(&context.env);
        env.running_updates
            .insert(update.id.clone(), update.name.clone());
        env.replaying
    };
    // The validation may change between versions, so a replay does not repeat it.
    if !replaying && let Err(error) = validate(&*call) {
        lock(&context.env).running_updates.remove(&update.id);
        return reject(error);
    }
    context.with(|env| env.accept_update(&instance));
    assert!(!update.id.is_empty(), "update ID must not be empty");
    let id = update.id.clone();
    let result = call.run(context.for_update(update)).await;
    context.with(|env| {
        env.complete_update(&instance, result)?;
        env.running_updates.remove(&id);
        Ok(())
    });
}

fn validate(call: &dyn Call) -> Result<(), Error> {
    catch_unwind(AssertUnwindSafe(|| call.validate())).unwrap_or_else(|panic| {
        if panic.is::<IllegalState>() {
            resume_unwind(panic);
        }
        let message = format!("update validator panic: {}", panic_message(&*panic));
        Err(Error::application(message, "PanicError", true))
    })
}

/// What the commands of an update handler are marked with.
pub(crate) fn event_group(update: &UpdateInfo) -> EventGroupMarker {
    use event_group_marker::{InboundUpdate, Variant};
    EventGroupMarker {
        variant: Some(Variant::InboundUpdate(InboundUpdate {
            inbound_update_id: update.id.clone(),
        })),
    }
}

#[cfg(test)]
mod tests;
