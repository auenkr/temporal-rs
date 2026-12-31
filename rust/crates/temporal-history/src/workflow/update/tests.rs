use async_trait::async_trait;
use temporal_common::error::ErrorKind;
use temporal_common::metrics::{Capture, Handler};
use temporal_proto::temporal::api::common::v1::{Payload, Payloads};
use temporal_proto::temporal::api::history::v1::{
    HistoryEvent, WorkflowExecutionUpdateCompletedEventAttributes as CompletedAttributes,
};
use temporal_proto::temporal::api::update::v1::{Input, Meta};
use temporal_proto::temporal::server::api::persistence::v1::update_info::Value as Info;
use temporal_proto::temporal::server::api::persistence::v1::{
    UpdateAcceptanceInfo, UpdateAdmissionInfo, UpdateCompletionInfo, UpdateInfo,
};

use super::*;
use crate::effect::{Buffer, Effect};

const ACCEPTED_EVENT: i64 = 1234;
const SEQUENCING_EVENT: i64 = 2203;
const LATER: Duration = Duration::from_millis(100);

#[derive(Default)]
struct Store {
    updates: Vec<(&'static str, UpdateInfo)>,
    completed: Option<Result<CompletedAttributes>>,
    context: Option<PropagatedSerializationContext>,
    version: i64,
    is_closed: bool,
}

impl Store {
    fn with(updates: Vec<(&'static str, Info)>) -> Self {
        let info = |(id, value)| {
            let info = UpdateInfo {
                value: Some(value),
                nexus_serialization_context: Some(context("stored")),
                ..Default::default()
            };
            (id, info)
        };
        Self {
            updates: updates.into_iter().map(info).collect(),
            ..Default::default()
        }
    }
}

#[async_trait]
impl UpdateStore for Store {
    fn updates(&self) -> Vec<(&str, &UpdateInfo)> {
        self.updates.iter().map(|(id, info)| (*id, info)).collect()
    }

    async fn completed_update(&self, _: &str) -> Result<CompletedAttributes> {
        let missing = || Err(Error::not_found("not found"));
        self.completed.clone().unwrap_or_else(missing)
    }

    fn nexus_context(&self, _: &str) -> Option<PropagatedSerializationContext> {
        self.context.clone()
    }

    fn current_version(&self) -> i64 {
        self.version
    }

    fn is_running(&self) -> bool {
        !self.is_closed
    }
}

/// Records what is written.
#[derive(Default)]
struct Events {
    effects: Buffer,
    is_closed: bool,
    accepted: Vec<(i64, Option<Request>)>,
    completed: Vec<i64>,
    callbacks: Vec<WorkflowUpdateOptionsUpdate>,
    rejected: usize,
    /// Request IDs whose callbacks are stored.
    attached: Vec<&'static str>,
    callbacks_error: Option<Error>,
}

impl Controller for Events {
    fn on_after_commit(&mut self, effect: Effect) {
        self.effects.on_after_commit(effect);
    }

    fn on_after_rollback(&mut self, effect: Effect) {
        self.effects.on_after_rollback(effect);
    }
}

impl EventStore for Events {
    fn add_accepted(
        &mut self,
        update_id: &str,
        request_message_id: &str,
        request_sequencing_event_id: i64,
        request: Option<Request>,
    ) -> Result<i64> {
        assert_eq!(request_message_id, format!("{update_id}/request"));
        self.accepted.push((request_sequencing_event_id, request));
        Ok(ACCEPTED_EVENT)
    }

    fn add_completed(&mut self, accepted_event_id: i64, _: Response) -> Result<()> {
        self.completed.push(accepted_event_id);
        Ok(())
    }

    fn add_callbacks(&mut self, options: WorkflowUpdateOptionsUpdate) -> Result<()> {
        if let Some(error) = &self.callbacks_error {
            return Err(error.clone());
        }
        self.callbacks.push(options);
        Ok(())
    }

    fn can_add_event(&self) -> bool {
        !self.is_closed
    }

    fn reject(&mut self, _: &str, _: Option<&Failure>) -> Result<()> {
        self.rejected += 1;
        Ok(())
    }

    fn has_callbacks(&self, _: &str, request_id: &str) -> Result<bool> {
        Ok(self.attached.contains(&request_id))
    }
}

fn context(endpoint: &str) -> PropagatedSerializationContext {
    PropagatedSerializationContext {
        endpoint: endpoint.to_owned(),
        ..Default::default()
    }
}

fn admission() -> Info {
    Info::Admission(UpdateAdmissionInfo::default())
}

fn acceptance() -> Info {
    Info::Acceptance(UpdateAcceptanceInfo {
        event_id: ACCEPTED_EVENT,
    })
}

fn registry(store: &Store, limits: Limits) -> Registry {
    let limits: LimitsFn = Box::new(move || limits);
    Registry::new(store, "namespace".to_owned(), Handler::noop(), limits)
}

fn empty_registry() -> Registry {
    registry(&Store::default(), Limits::default())
}

async fn create(registry: &Registry, id: &str) -> Arc<Update> {
    let created = registry.find_or_create(&Store::default(), id).await;
    let (update, existed) = created.unwrap();
    assert!(!existed);
    update
}

fn meta(id: &str) -> Option<Meta> {
    Some(Meta {
        update_id: id.to_owned(),
        ..Default::default()
    })
}

fn request(update: &str, request_id: &str, callbacks: usize) -> Request {
    Request {
        meta: meta(update),
        input: Some(Input {
            name: "name".to_owned(),
            ..Default::default()
        }),
        request_id: request_id.to_owned(),
        completion_callbacks: vec![Callback::default(); callbacks],
        ..Default::default()
    }
}

fn admit(update: &Arc<Update>, events: &mut Events) {
    let request = request(&update.id, "", 0);
    update.admit(&request, events).unwrap();
    events.effects.apply();
}

fn send(update: &Update, include_already_sent: bool) -> Option<Message> {
    update.send(
        include_already_sent,
        SequencingId::EventId(SEQUENCING_EVENT),
    )
}

fn message<M: prost::Name>(body: &M) -> Message {
    Message {
        protocol_instance_id: "u".to_owned(),
        body: Some(Any::from_msg(body).unwrap()),
        ..Default::default()
    }
}

fn accept(update: &Arc<Update>, events: &mut Events) -> Result<()> {
    let body = Acceptance {
        accepted_request_message_id: "message".to_owned(),
        accepted_request_sequencing_event_id: SEQUENCING_EVENT,
        ..Default::default()
    };
    update.on_protocol_message(&message(&body), events)
}

fn rejection() -> Failure {
    Failure {
        message: "rejection failure".to_owned(),
        ..Default::default()
    }
}

fn reject(update: &Arc<Update>, events: &mut Events) -> Result<()> {
    let body = Rejection {
        failure: Some(rejection()),
        ..Default::default()
    };
    update.on_protocol_message(&message(&body), events)
}

fn success() -> Outcome {
    Outcome {
        value: Some(Value::Success(Payloads {
            payloads: vec![Payload::default()],
        })),
    }
}

fn respond(update: &Arc<Update>, events: &mut Events) -> Result<()> {
    let body = Response {
        meta: meta(&update.id),
        outcome: Some(success()),
    };
    update.on_protocol_message(&message(&body), events)
}

const STAGES: [Stage; 4] = [
    Stage::Unspecified,
    Stage::Admitted,
    Stage::Accepted,
    Stage::Completed,
];

/// The answers for all stages without waiting.
async fn stages(update: &Update) -> Vec<Result<Status>> {
    let mut answers = Vec::new();
    for stage in STAGES {
        let status = update.wait_lifecycle_stage(stage, Duration::ZERO, None);
        answers.push(status.await);
    }
    answers
}

async fn assert_stage(update: &Update, stage: Stage) {
    assert_eq!(stages(update).await, vec![Ok(Status::at(stage)); 4]);
}

async fn assert_completed(update: &Update, outcome: Outcome) {
    let expected = Ok(Status::completed(outcome));
    assert_eq!(stages(update).await, vec![expected; 4]);
}

async fn assert_failed(update: &Update, error: Error) {
    assert_eq!(stages(update).await, vec![Err(error); 4]);
}

fn assert_error(result: Result<()>, text: &str) {
    let error = result.unwrap_err().to_string();
    assert!(error.contains(text), "{error}");
}

fn waiter(update: &Arc<Update>, stage: Stage) -> tokio::task::JoinHandle<Result<Status>> {
    let update = Arc::clone(update);
    tokio::spawn(async move { update.wait_lifecycle_stage(stage, LATER, None).await })
}

#[test]
fn abort_matrix() {
    use AbortReason::*;
    let states = [
        State::Created,
        State::ProvisionallyAdmitted,
        State::Admitted,
        State::Sent,
        State::ProvisionallyAccepted,
        State::Accepted,
        State::ProvisionallyCompleted,
        State::ProvisionallyCompletedAfterAccepted,
        State::Completed,
        State::ProvisionallyAborted,
        State::Aborted,
    ];
    // c: cleared, e: error, f: failure
    for (reason, expected) in [
        (RegistryCleared, "cccccccc---"),
        (WorkflowCompleted, "eeeeffff---"),
        (WorkflowContinuing, "eeeeffff---"),
        (WorkflowTaskFailed, "ccce-------"),
    ] {
        let actual = states.map(|state| match reason.abort(state) {
            None => '-',
            Some(Abort::Failure(_)) => 'f',
            Some(Abort::Error(AbortError::RegistryCleared)) => 'c',
            Some(Abort::Error(AbortError::Error(_))) => 'e',
        });
        assert_eq!(String::from_iter(actual), expected, "{reason}");
    }
}

#[tokio::test(start_paused = true)]
async fn admission_is_checked() {
    let registry = empty_registry();
    let update = create(&registry, "u").await;
    let mut events = Events::default();
    let mut refused = |request: &Request, text: &str| {
        let result = update.admit(request, &mut events);
        assert_error(result, &format!("invalid *update.Request: {text}"));
    };
    refused(&Request::default(), "meta is not set");
    let valid = request("u", "", 0);
    let with = |change: fn(&mut Request)| {
        let mut request = valid.clone();
        change(&mut request);
        request
    };
    refused(
        &with(|r| r.meta = Some(Meta::default())),
        "meta.update_id is not set",
    );
    refused(&with(|r| r.meta = meta("other")), "meta.update_id != u");
    refused(&with(|r| r.input = None), "input is not set");
    refused(
        &with(|r| r.input = Some(Input::default())),
        "input.name is not set",
    );
    refused(
        &with(|r| r.completion_callbacks = vec![Callback::default()]),
        "request_id is required when completion_callbacks are set",
    );

    // Rolled back, then written.
    assert!(send(&update, true).is_none());
    update.admit(&valid, &mut events).unwrap();
    let in_state = |state| format!("received *update.Acceptance message while in state {state}");
    assert_error(
        accept(&update, &mut events),
        &in_state("ProvisionallyAdmitted"),
    );
    events.effects.cancel();
    assert_error(accept(&update, &mut events), &in_state("Created"));
    admit(&update, &mut events);
    assert_stage(&update, Stage::Admitted).await;
    // Another request is ignored, even an invalid one.
    update.admit(&Request::default(), &mut events).unwrap();
    assert!(!events.effects.apply());
}

#[tokio::test(start_paused = true)]
async fn admission_to_closed_workflow() {
    let registry = empty_registry();
    let update = create(&registry, "u").await;
    let waiter = waiter(&update, Stage::Accepted);
    let mut events = Events {
        is_closed: true,
        ..Default::default()
    };
    let refused = update.admit(&request("u", "", 0), &mut events);
    assert_eq!(refused, Err(aborted_by_closing_workflow()));
    events.effects.apply();
    assert_eq!(waiter.await.unwrap(), Err(aborted_by_closing_workflow()));
    assert_failed(&update, aborted_by_closing_workflow()).await;
}

#[tokio::test(start_paused = true)]
async fn timeouts() {
    let capture = Arc::new(Capture::default());
    let registry = Registry::new(
        &Store::default(),
        "namespace".to_owned(),
        capture.handler(),
        Box::new(Limits::default),
    );
    let update = create(&registry, "u").await;
    admit(&update, &mut Events::default());
    for stage in [Stage::Accepted, Stage::Completed] {
        let deadline = Some(Instant::now() + LATER / 2);
        let status = update.wait_lifecycle_stage(stage, LATER, deadline).await;
        let Err(Error::Service(error)) = status else {
            panic!("the request has timed out");
        };
        assert!(matches!(error.kind(), ErrorKind::DeadlineExceeded));

        let deadline = Some(Instant::now() + LATER * 2);
        let status = update.wait_lifecycle_stage(stage, LATER, deadline).await;
        assert_eq!(status, Ok(Status::at(Stage::Admitted)));
    }
    assert_eq!(capture.named("workflow_update_client_timeout").len(), 2);
    assert_eq!(capture.named("workflow_update_server_timeout").len(), 2);
}

#[tokio::test(start_paused = true)]
async fn accepted_then_completed() {
    // The worker can answer an update that was not sent since the registry was cleared.
    for is_sent in [true, false] {
        let registry = empty_registry();
        let update = create(&registry, "u").await;
        let mut events = Events::default();
        admit(&update, &mut events);
        if is_sent {
            let sent = send(&update, false).unwrap();
            assert_eq!(sent.id, "u/request");
            assert_eq!(sent.protocol_instance_id, "u");
            let body = Body::decode(sent.body.as_ref().unwrap()).unwrap();
            assert!(body.is_none(), "a request is not an answer");
            assert!(send(&update, false).is_none());
            assert!(send(&update, true).is_some());
        }
        assert_error(
            respond(&update, &mut events),
            "received *update.Response message while in state",
        );

        let accepted = waiter(&update, Stage::Accepted);
        accept(&update, &mut events).unwrap();
        let (sequencing_id, stored) = events.accepted.pop().unwrap();
        assert_eq!(sequencing_id, SEQUENCING_EVENT);
        assert_eq!(stored, Some(request("u", "", 0)));
        assert_stage(&update, Stage::Admitted).await;
        assert_eq!(update.accepted_event_id(), EMPTY_EVENT_ID);
        events.effects.apply();
        assert_eq!(accepted.await.unwrap(), Ok(Status::at(Stage::Accepted)));
        assert_stage(&update, Stage::Accepted).await;
        assert_eq!(update.accepted_event_id(), ACCEPTED_EVENT);
        assert!(send(&update, true).is_none());
        assert_error(
            reject(&update, &mut events),
            "received *update.Rejection message while in state Accepted",
        );

        let completed = waiter(&update, Stage::Completed);
        respond(&update, &mut events).unwrap();
        assert_eq!(events.completed.pop(), Some(ACCEPTED_EVENT));
        events.effects.cancel();
        assert_stage(&update, Stage::Accepted).await;
        respond(&update, &mut events).unwrap();
        assert!(!update.is_completed());
        assert_eq!(registry.len(), 1);
        events.effects.apply();
        assert!(update.is_completed());
        assert_eq!(registry.len(), 0);
        assert_eq!(registry.total(), 1);
        assert_eq!(completed.await.unwrap(), Ok(Status::completed(success())));
        assert_completed(&update, success()).await;
    }
}

#[tokio::test(start_paused = true)]
async fn invalid_answers() {
    let registry = empty_registry();
    let update = create(&registry, "u").await;
    let mut events = Events::default();
    admit(&update, &mut events);
    let mut refused = |message: &Message, text: &str| {
        assert_error(update.on_protocol_message(message, &mut events), text);
    };
    refused(
        &Message::default(),
        "Update u received message with nil body",
    );
    let junk = Any {
        type_url: "nonsense".to_owned(),
        value: b"nonsense".to_vec(),
    };
    let junk = Message {
        body: Some(junk),
        ..Default::default()
    };
    refused(&junk, "unable to unmarshal request");
    refused(&message(&HistoryEvent::default()), "not supported");
    refused(
        &message(&Acceptance {
            accepted_request_sequencing_event_id: 1,
            ..Default::default()
        }),
        "accepted_request_message_id is not set",
    );
    refused(
        &message(&Acceptance {
            accepted_request_message_id: "message".to_owned(),
            ..Default::default()
        }),
        "accepted_request_sequencing_event_id is not set",
    );

    accept(&update, &mut events).unwrap();
    events.effects.apply();
    for (response, text) in [
        (Response::default(), "meta is not set"),
        (
            Response {
                meta: meta(""),
                ..Default::default()
            },
            "meta.update_id is not set",
        ),
        (
            Response {
                meta: meta("u"),
                ..Default::default()
            },
            "outcome is not set",
        ),
    ] {
        let result = update.on_protocol_message(&message(&response), &mut events);
        assert_error(result, text);
    }
    assert!(!events.effects.apply());
}

#[tokio::test(start_paused = true)]
async fn rejection_of_the_worker() {
    // A rejection is possible although the workflow is closed.
    for is_closed in [false, true] {
        let registry = empty_registry();
        let update = create(&registry, "u").await;
        let mut events = Events::default();
        admit(&update, &mut events);
        send(&update, false).unwrap();
        events.is_closed = is_closed;
        reject(&update, &mut events).unwrap();
        events.effects.cancel();
        assert_stage(&update, Stage::Admitted).await;

        let waiter = waiter(&update, Stage::Completed);
        reject(&update, &mut events).unwrap();
        assert_eq!(events.rejected, 2);
        assert_eq!(registry.len(), 1);
        events.effects.apply();
        // Not counted.
        assert_eq!((registry.len(), registry.total()), (0, 0));
        let outcome = failed(rejection());
        let status = Ok(Status::completed(outcome.clone()));
        assert_eq!(waiter.await.unwrap(), status);
        assert_completed(&update, outcome.clone()).await;
        for reason in [AbortReason::RegistryCleared, AbortReason::WorkflowCompleted] {
            update.abort(reason, &mut Immediate);
        }
        assert_completed(&update, outcome).await;
    }
}

/// The waiter for the acceptance must get the outcome too.
#[tokio::test(start_paused = true)]
async fn accepted_and_ended_in_one_transaction() {
    for is_completed in [true, false] {
        let registry = empty_registry();
        let update = create(&registry, "u").await;
        let mut events = Events::default();
        admit(&update, &mut events);
        send(&update, false).unwrap();
        let end = |events: &mut Events| {
            accept(&update, events).unwrap();
            if is_completed {
                respond(&update, events).unwrap();
            } else {
                registry.abort_accepted(AbortReason::WorkflowCompleted, events);
            }
        };
        end(&mut events);
        events.effects.cancel();
        assert_eq!(update.state(), State::Sent);

        let waiters = [Stage::Accepted, Stage::Completed].map(|stage| waiter(&update, stage));
        end(&mut events);
        assert_stage(&update, Stage::Admitted).await;
        events.effects.apply();
        let outcome = if is_completed {
            success()
        } else {
            failed(workflow_completed_failure())
        };
        for waiter in waiters {
            let status = waiter.await.unwrap();
            assert_eq!(status, Ok(Status::completed(outcome.clone())));
        }
        assert_completed(&update, outcome).await;
        // An aborted update stays.
        assert_eq!(registry.len(), usize::from(!is_completed));
    }
}

#[tokio::test(start_paused = true)]
async fn answers_after_the_workflow_closed() {
    let registry = empty_registry();
    let mut events = Events::default();
    let update = create(&registry, "u").await;
    admit(&update, &mut events);
    events.is_closed = true;
    accept(&update, &mut events).unwrap();
    assert!(events.accepted.is_empty());
    events.effects.apply();
    assert_failed(&update, aborted_by_closing_workflow()).await;

    let registry = self::registry(&Store::with(vec![("u", acceptance())]), Limits::default());
    let update = registry.find(&Store::default(), "u").await.unwrap();
    respond(&update, &mut events).unwrap();
    assert!(events.completed.is_empty());
    events.effects.apply();
    assert_completed(&update, failed(workflow_completed_failure())).await;
}

#[tokio::test(start_paused = true)]
async fn aborts() {
    for reason in [
        AbortReason::RegistryCleared,
        AbortReason::WorkflowCompleted,
        AbortReason::WorkflowContinuing,
        AbortReason::WorkflowTaskFailed,
    ] {
        for steps in 0..3 {
            let registry = empty_registry();
            let update = create(&registry, "u").await;
            let mut events = Events::default();
            if steps > 0 {
                admit(&update, &mut events);
            }
            if steps > 1 {
                send(&update, false).unwrap();
            }
            update.abort(reason, &mut events);
            events.effects.cancel();
            assert_stage(&update, Stage::Admitted).await;
            update.abort(reason, &mut events);
            events.effects.apply();
            let error = match reason {
                AbortReason::RegistryCleared => aborted_by_server(),
                AbortReason::WorkflowCompleted => aborted_by_closing_workflow(),
                AbortReason::WorkflowContinuing => workflow_closing(),
                AbortReason::WorkflowTaskFailed if steps < 2 => aborted_by_server(),
                AbortReason::WorkflowTaskFailed => ServiceError::workflow_not_ready(
                    "Unable to perform workflow execution update due to unexpected workflow task \
                     failure.",
                )
                .into(),
            };
            assert_failed(&update, error).await;
        }

        let store = Store::with(vec![("u", acceptance())]);
        let registry = registry(&store, Limits::default());
        let update = registry.find(&store, "u").await.unwrap();
        registry.abort(reason);
        match reason {
            // Waiters for the outcome learn that the update was accepted.
            AbortReason::RegistryCleared | AbortReason::WorkflowTaskFailed => {
                assert_stage(&update, Stage::Accepted).await;
            }
            AbortReason::WorkflowCompleted | AbortReason::WorkflowContinuing => {
                assert_completed(&update, failed(workflow_completed_failure())).await;
            }
        }
        assert_eq!(registry.len(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn clearing_wakes_waiters() {
    let store = Store::with(vec![("u", admission())]);
    let registry = registry(&store, Limits::default());
    let update = registry.find(&store, "u").await.unwrap();
    let waiter = waiter(&update, Stage::Accepted);
    tokio::task::yield_now().await;
    registry.clear();
    assert!(registry.is_empty());
    assert_eq!(waiter.await.unwrap(), Err(aborted_by_server()));
}

#[tokio::test(start_paused = true)]
async fn stored_updates() {
    let completion = Info::Completion(UpdateCompletionInfo::default());
    let mut store = Store::with(vec![
        ("admitted", admission()),
        ("accepted", acceptance()),
        ("completed", completion),
    ]);
    store.version = 42;
    let registry = registry(&store, Limits::default());
    assert_eq!((registry.len(), registry.total()), (2, 3));
    assert_eq!(registry.failover_version(), 42);

    let admitted = registry.find(&store, "admitted").await.unwrap();
    assert_stage(&admitted, Stage::Admitted).await;
    assert_eq!(admitted.nexus_context(), Some(context("stored")));
    // The worker gets the request with the event, and the accepted event does not repeat it.
    assert!(registry.send(false, 7).is_empty());
    assert_eq!(admitted.state(), State::Sent);
    let mut events = Events::default();
    accept(&admitted, &mut events).unwrap();
    assert_eq!(events.accepted, [(SEQUENCING_EVENT, None)]);

    let accepted = registry.find(&store, "accepted").await.unwrap();
    assert_stage(&accepted, Stage::Accepted).await;
    assert_eq!(accepted.accepted_event_id(), ACCEPTED_EVENT);
    assert_eq!(accepted.nexus_context(), Some(context("stored")));

    // Completed updates are loaded when they are needed.
    assert!(registry.find(&store, "completed").await.is_none());
    store.context = Some(context("completed"));
    store.completed = Some(Ok(CompletedAttributes {
        accepted_event_id: ACCEPTED_EVENT,
        outcome: Some(success()),
        ..Default::default()
    }));
    let completed = registry.find(&store, "completed").await.unwrap();
    assert!(completed.is_completed());
    assert_completed(&completed, success()).await;
    assert_eq!(completed.accepted_event_id(), ACCEPTED_EVENT);
    assert_eq!(completed.nexus_context(), Some(context("completed")));
    store.completed = Some(Err(Error::internal("lost")));
    let lost = registry.find(&store, "completed").await.unwrap();
    assert_failed(&lost, Error::internal("lost")).await;

    let mut closed = Store::with(vec![("u", acceptance())]);
    closed.is_closed = true;
    let registry = self::registry(&closed, Limits::default());
    let update = registry.find(&closed, "u").await.unwrap();
    assert_completed(&update, failed(workflow_completed_failure())).await;
    assert_eq!(registry.len(), 1);
}

#[tokio::test]
async fn duplicate_request_keeps_the_context() {
    let registry = empty_registry();
    let update = create(&registry, "u").await;
    let mut events = Events::default();
    let mut request = request("u", "first", 0);
    request.propagated_nexus_serialization_context = Some(context("first"));
    update.admit(&request, &mut events).unwrap();
    let found = registry.find_or_create(&Store::default(), "u").await;
    let (duplicate, existed) = found.unwrap();
    assert!(existed && Arc::ptr_eq(&update, &duplicate));
    request.propagated_nexus_serialization_context = Some(context("second"));
    duplicate.admit(&request, &mut events).unwrap();
    assert_eq!(update.nexus_context(), Some(context("first")));

    use EventType::*;
    assert_eq!(
        update.event_link_type("first"),
        WorkflowExecutionUpdateAccepted
    );
    assert_eq!(
        update.event_link_type("second"),
        WorkflowExecutionOptionsUpdated
    );
}

/// A registry whose limits can be changed.
fn limited_registry(limits: Limits) -> (Registry, Arc<Mutex<Limits>>) {
    let limits = Arc::new(Mutex::new(limits));
    let current = Arc::clone(&limits);
    let read: LimitsFn = Box::new(move || *current.lock().unwrap());
    let store = Store::default();
    let registry = Registry::new(&store, "namespace".to_owned(), Handler::noop(), read);
    (registry, limits)
}

async fn create_error(registry: &Registry, id: &str) -> ErrorKind {
    let result = registry.find_or_create(&Store::default(), id).await;
    match result.map(|_| ()) {
        Err(Error::Service(error)) => error.kind().clone(),
        other => panic!("the update should be refused: {other:?}"),
    }
}

#[tokio::test]
async fn limit_of_updates_in_flight() {
    let (registry, limits) = limited_registry(Limits {
        in_flight: 1,
        ..Default::default()
    });
    let mut events = Events::default();
    let first = create(&registry, "1").await;
    for step in 0..3 {
        match step {
            1 => admit(&first, &mut events),
            2 => assert!(send(&first, false).is_some()),
            _ => {}
        }
        let refused = create_error(&registry, "2").await;
        assert!(matches!(refused, ErrorKind::ResourceExhausted(_)));
        assert_eq!(registry.len(), 1);
    }
    limits.lock().unwrap().in_flight = 2;
    create(&registry, "2").await;
    reject(&first, &mut events).unwrap();
    events.effects.apply();
    create(&registry, "3").await;
    limits.lock().unwrap().in_flight = 0;
    create(&registry, "4").await;
    assert_eq!(registry.len(), 3);
}

#[tokio::test]
async fn limit_of_all_updates() {
    let (registry, limits) = limited_registry(Limits {
        total: 1,
        ..Default::default()
    });
    let mut events = Events::default();
    let rejected = create(&registry, "0").await;
    admit(&rejected, &mut events);
    let refused = create_error(&registry, "1").await;
    assert!(matches!(refused, ErrorKind::FailedPrecondition));
    reject(&rejected, &mut events).unwrap();
    events.effects.apply();

    let completed = create(&registry, "1").await;
    admit(&completed, &mut events);
    accept(&completed, &mut events).unwrap();
    events.effects.apply();
    create_error(&registry, "2").await;
    respond(&completed, &mut events).unwrap();
    events.effects.apply();
    assert!(registry.is_empty());
    create_error(&registry, "2").await;
    limits.lock().unwrap().total = 2;
    create(&registry, "2").await;
}

#[tokio::test]
async fn limit_of_the_size() {
    let probe = empty_registry();
    let update = create(&probe, "1").await;
    // The ID as key and as a part of the update.
    assert_eq!(probe.size(), 2);
    let mut events = Events::default();
    admit(&update, &mut events);
    let request = request("1", "", 0);
    let size = 2 + Any::from_msg(&request).unwrap().encoded_len();
    assert_eq!(probe.size(), size);

    let limit = 2 + request.encoded_len() as i64;
    let (registry, limits) = limited_registry(Limits {
        in_flight_size: limit,
        ..Default::default()
    });
    let update = create(&registry, "1").await;
    let refused = update.admit(&request, &mut events);
    assert_error(refused, &format!("has been reached ({limit} bytes)"));
    assert!(registry.is_empty(), "the refused update is removed");
    let update = create(&registry, "1").await;
    limits.lock().unwrap().in_flight_size += 1;
    admit(&update, &mut events);
}

#[tokio::test]
async fn limit_includes_go_map_entries_in_pending_updates() {
    let mut first = request("1", "", 0);
    let payload = Payload {
        metadata: [("k".to_owned(), Default::default())].into(),
        ..Default::default()
    };
    first.input.as_mut().unwrap().args = Some(Payloads {
        payloads: vec![payload],
    });
    // Go writes the empty metadata value as a tag and a zero length.
    let packed = Any::from_msg(&first).unwrap().encoded_len() + 2;
    let second = request("2", "", 0);
    let limit = (4 + packed + second.encoded_len()) as i64;
    let (registry, _) = limited_registry(Limits {
        in_flight_size: limit,
        ..Default::default()
    });
    let mut events = Events::default();
    let one = create(&registry, "1").await;
    one.admit(&first, &mut events).unwrap();
    events.effects.apply();
    assert_eq!(registry.size(), 2 + packed);
    let two = create(&registry, "2").await;
    let refused = two.admit(&second, &mut events);
    assert_error(refused, &format!("has been reached ({limit} bytes)"));
    assert_eq!(registry.size(), 2 + packed);
}

#[tokio::test]
async fn suggestion_to_continue_as_new() {
    let (registry, limits) = limited_registry(Limits {
        total: 4,
        suggest_continue_as_new: 0.5,
        ..Default::default()
    });
    assert!(!registry.suggest_continue_as_new());
    create(&registry, "1").await;
    assert!(!registry.suggest_continue_as_new());
    create(&registry, "2").await;
    assert!(registry.suggest_continue_as_new());
    for (total, fraction, expected) in [
        (10, 0.5, false),
        (1, 0.5, true),
        (1, 0.0, false),
        (0, 1.0, false),
    ] {
        let mut limits = limits.lock().unwrap();
        limits.total = total;
        limits.suggest_continue_as_new = fraction;
        drop(limits);
        assert_eq!(registry.suggest_continue_as_new(), expected);
    }
}

#[tokio::test]
async fn messages_for_the_worker() {
    let registry = empty_registry();
    let mut events = Events::default();
    // Their IDs sort differently.
    let first = create(&registry, "b").await;
    let second = create(&registry, "a").await;
    assert!(registry.send(true, 10).is_empty());
    assert!(!registry.has_outgoing_messages(true));
    let ids = |include_already_sent| {
        let messages = registry.send(include_already_sent, 10).into_iter();
        let ids = messages.map(|message| {
            assert_eq!(message.sequencing_id, Some(SequencingId::EventId(9)));
            message.protocol_instance_id
        });
        ids.collect::<Vec<_>>()
    };
    admit(&first, &mut events);
    assert!(registry.has_outgoing_messages(false));
    assert_eq!(ids(false), ["b"]);
    assert!(ids(false).is_empty());
    assert!(!registry.has_outgoing_messages(false));
    assert!(registry.has_outgoing_messages(true));
    admit(&second, &mut events);
    assert_eq!(ids(false), ["a"]);
    assert_eq!(ids(true), ["b", "a"]);
}

#[tokio::test(start_paused = true)]
async fn updates_that_the_worker_ignores() {
    let registry = empty_registry();
    let mut events = Events::default();
    let sent = create(&registry, "sent").await;
    let admitted = create(&registry, "admitted").await;
    admit(&sent, &mut events);
    assert!(registry.reject_unprocessed(&mut events).is_empty());
    send(&sent, false).unwrap();
    admit(&admitted, &mut events);
    let other = request("sent", "other", 1);
    assert_eq!(sent.attach_callbacks(&other, &mut events), Ok(false));

    assert_eq!(registry.reject_unprocessed(&mut events), ["sent"]);
    events.effects.cancel();
    // The rollback keeps the callbacks.
    let in_flight = registry.in_flight_callbacks().unwrap();
    assert_eq!(in_flight.len(), 1);
    assert_eq!(in_flight[0].request_id, "other");
    assert_eq!(registry.reject_unprocessed(&mut events), ["sent"]);
    assert!(registry.reject_unprocessed(&mut events).is_empty());
    events.effects.apply();
    assert_completed(&sent, failed(abort::unprocessed_failure())).await;
    assert_eq!(registry.len(), 1);
    assert!(events.callbacks.is_empty());
}

#[tokio::test(start_paused = true)]
async fn resurrection() {
    let (registry, _) = limited_registry(Limits {
        in_flight: 1,
        total: 3,
        ..Default::default()
    });
    create(&registry, "other").await;
    let request = request("u", "request", 0);
    let bodies = [
        message(&Acceptance {
            accepted_request: Some(request.clone()),
            ..Default::default()
        }),
        message(&Rejection {
            rejected_request: Some(request.clone()),
            ..Default::default()
        }),
    ];
    for body in bodies {
        let update = registry.try_resurrect(&body).unwrap().unwrap();
        assert_eq!(update.id(), "u");
        assert_stage(&update, Stage::Admitted).await;
        assert_eq!(registry.len(), 2);
        let mut events = Events::default();
        accept(&update, &mut events).unwrap();
        assert_eq!(events.accepted[0].1, Some(request.clone()));
    }

    for ignored in [
        Message::default(),
        message(&Acceptance::default()),
        message(&Response::default()),
        message(&success()),
    ] {
        assert!(registry.try_resurrect(&ignored).unwrap().is_none());
    }
    let invalid = Message {
        body: Some(Any {
            type_url: "invalid".to_owned(),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(registry.try_resurrect(&invalid).is_err());

    let (registry, _) = limited_registry(Limits {
        total: 1,
        ..Default::default()
    });
    create(&registry, "other").await;
    let message = message(&Acceptance {
        accepted_request: Some(request),
        ..Default::default()
    });
    assert!(registry.try_resurrect(&message).is_err());
    assert_eq!(registry.len(), 1);
}

#[tokio::test]
async fn callbacks_of_other_requests() {
    let registry = empty_registry();
    let update = create(&registry, "u").await;
    let mut events = Events {
        attached: vec!["known"],
        ..Default::default()
    };
    let in_flight = || {
        let callbacks = registry.in_flight_callbacks().unwrap().into_iter();
        let callbacks = callbacks.map(|c| (c.request_id, c.callbacks.len()));
        callbacks.collect::<Vec<_>>()
    };
    let pair = |id: &str, callbacks| (id.to_owned(), callbacks);
    let attach = |events: &mut Events, id| update.attach_callbacks(&request("u", id, 1), events);

    // Not kept in these states.
    assert_eq!(attach(&mut events, "other"), Ok(false));
    update.admit(&request("u", "own", 2), &mut events).unwrap();
    assert_eq!(attach(&mut events, "other"), Ok(false));
    assert_eq!(in_flight(), [pair("own", 2)]);
    events.effects.apply();

    assert_eq!(attach(&mut events, "own"), Ok(false));
    assert_eq!(attach(&mut events, "other"), Ok(false));
    send(&update, false).unwrap();
    assert_eq!(attach(&mut events, "other"), Ok(false));
    assert_eq!(attach(&mut events, "known"), Ok(false));
    let expected = [pair("own", 2), pair("other", 1), pair("known", 1)];
    assert_eq!(in_flight(), expected);
    let without_id = update.attach_callbacks(&request("u", "", 1), &mut events);
    assert_error(without_id.map(|_| ()), "request_id is required");
    let nothing = update.attach_callbacks(&request("u", "", 0), &mut events);
    assert_eq!(nothing, Ok(false));

    events.callbacks_error = Some(Error::internal("lost"));
    assert_eq!(accept(&update, &mut events), Err(Error::internal("lost")));
    events.callbacks_error = None;
    accept(&update, &mut events).unwrap();
    let ids = |events: &mut Events| {
        let options = std::mem::take(&mut events.callbacks).into_iter();
        let options = options.map(|o| (o.update_id, o.attached_request_id));
        options.collect::<Vec<_>>()
    };
    let stored = |id: &str| ("u".to_owned(), id.to_owned());
    assert_eq!(ids(&mut events), [stored("other")]);
    assert!(in_flight().is_empty(), "stored with the accepted event");
    let busy = attach(&mut events, "late").unwrap_err();
    assert!(
        matches!(&busy, Error::Service(e) if matches!(e.kind(), ErrorKind::ResourceExhausted(_)))
    );
    events.effects.apply();

    assert_eq!(attach(&mut events, "known"), Ok(false));
    assert!(events.callbacks.is_empty());
    assert_eq!(attach(&mut events, "late"), Ok(true));
    assert_eq!(ids(&mut events), [stored("late")]);
    events.callbacks_error = Some(Error::internal("lost"));
    assert_eq!(attach(&mut events, "later"), Err(Error::internal("lost")));

    respond(&update, &mut events).unwrap();
    events.effects.apply();
    assert_eq!(attach(&mut events, "later"), Ok(false));
}
