//! How workflow tasks and activities end, through the API of the engine and a real shard.

use temporal_common::headers::{self, client_name};
use temporal_proto::temporal::api::command::v1::command::Attributes;
use temporal_proto::temporal::api::command::v1::{
    Command, FailWorkflowExecutionCommandAttributes, RecordMarkerCommandAttributes,
    ScheduleActivityTaskCommandAttributes, StartTimerCommandAttributes,
};
use temporal_proto::temporal::api::common::v1::{
    ActivityType, RetryPolicy as ProtoRetryPolicy, WorkflowExecution, WorkflowType,
};
use temporal_proto::temporal::api::enums::v1::{
    CommandType, EventType, RetryState, WorkflowTaskFailedCause as Cause,
};
use temporal_proto::temporal::api::history::v1::HistoryEvent;
use temporal_proto::temporal::api::history::v1::history_event::Attributes as EventAttributes;
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::api::workflowservice::v1 as frontend;
use temporal_proto::temporal::server::api::historyservice::v1 as api;
use temporal_proto::temporal::server::api::token::v1::Task as Token;
use tonic::Code;
use tonic::metadata::MetadataMap;

use super::*;
use crate::engine::WorkflowApi;
use crate::error::Error;
use crate::time::to_proto_duration;
use crate::workflow::cache::Cache;

pub(super) struct Run {
    pub(super) host: Host,
    /// The API has only a weak reference.
    _shard: Arc<dyn ShardContext>,
    pub(super) api: WorkflowApi,
    pub(super) execution: WorkflowExecution,
    polls: usize,
}

pub(super) fn queue() -> TaskQueue {
    TaskQueue {
        name: "task-queue".into(),
        kind: 1,
        ..Default::default()
    }
}

pub(super) fn command(kind: CommandType, attributes: Attributes) -> Command {
    Command {
        command_type: kind as i32,
        attributes: Some(attributes),
        ..Default::default()
    }
}

fn invalid_timer() -> Command {
    let timer = StartTimerCommandAttributes::default();
    let attributes = Attributes::StartTimerCommandAttributes(timer);
    command(CommandType::StartTimer, attributes)
}

pub(super) fn activity(retry_policy: Option<ProtoRetryPolicy>) -> Command {
    let attributes = ScheduleActivityTaskCommandAttributes {
        activity_id: "a".into(),
        activity_type: Some(ActivityType {
            name: "activity".into(),
        }),
        task_queue: Some(queue()),
        start_to_close_timeout: Some(to_proto_duration(Duration::MINUTE)),
        retry_policy,
        ..Default::default()
    };
    command(
        CommandType::ScheduleActivityTask,
        Attributes::ScheduleActivityTaskCommandAttributes(attributes),
    )
}

pub(super) fn message(error: &Error, code: Code) -> &str {
    let Error::Service(error) = error else {
        panic!("{error:?}")
    };
    assert_eq!(error.code(), code, "{error:?}");
    error.message()
}

pub(super) fn types(events: &[HistoryEvent]) -> Vec<EventType> {
    events.iter().map(HistoryEvent::event_type).collect()
}

impl Run {
    pub(super) async fn start(retry_policy: Option<ProtoRetryPolicy>) -> Self {
        let host = Host::new().await;
        let shard: Arc<dyn ShardContext> = host.shard().await;
        let api = WorkflowApi::new(
            &shard,
            Cache::new(SHARD, 8, Duration::HOUR),
            Collection::new(Arc::new(temporal_dynamicconfig::StaticClient::default())),
            |_| Default::default(),
        );
        let request = api::StartWorkflowExecutionRequest {
            namespace_id: LOCAL_NS.into(),
            attempt: 1,
            start_request: Some(frontend::StartWorkflowExecutionRequest {
                workflow_id: "wf".into(),
                request_id: "start".into(),
                task_queue: Some(queue()),
                workflow_type: Some(WorkflowType {
                    name: "type".into(),
                }),
                retry_policy,
                ..Default::default()
            }),
            ..Default::default()
        };
        let started = Box::pin(api.start_workflow_execution(request))
            .await
            .unwrap();
        Self {
            host,
            _shard: shard,
            api,
            execution: WorkflowExecution {
                workflow_id: "wf".into(),
                run_id: started.run_id,
            },
            polls: 0,
        }
    }

    fn last_transfer(&self) -> Task {
        let mut tasks = self.host.store.tasks(Category::TRANSFER);
        tasks.retain(|task| task.workflow_key.run_id == self.execution.run_id);
        tasks.pop().unwrap()
    }

    fn token(&self) -> Token {
        Token {
            namespace_id: LOCAL_NS.into(),
            workflow_id: self.execution.workflow_id.clone(),
            run_id: self.execution.run_id.clone(),
            ..Default::default()
        }
    }

    pub(super) async fn poll(&mut self) -> (api::RecordWorkflowTaskStartedResponse, Token) {
        let transfer = self.last_transfer();
        let dispatch = Box::pin(self.api.prepare_workflow_transfer(&transfer))
            .await
            .unwrap()
            .expect("a workflow task");
        self.polls += 1;
        let request = api::RecordWorkflowTaskStartedRequest {
            namespace_id: LOCAL_NS.into(),
            workflow_execution: Some(self.execution.clone()),
            scheduled_event_id: dispatch.scheduled_event_id,
            stamp: dispatch.stamp,
            request_id: format!("poll-{}", self.polls),
            clock: dispatch.clock,
            poll_request: Some(frontend::PollWorkflowTaskQueueRequest {
                identity: "worker".into(),
                task_queue: Some(queue()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let task = Box::pin(self.api.record_workflow_task_started(request))
            .await
            .unwrap();
        let token = Token {
            scheduled_event_id: task.scheduled_event_id,
            started_event_id: task.started_event_id,
            started_time: task.started_time,
            attempt: task.attempt,
            clock: task.clock,
            version: task.version,
            ..self.token()
        };
        (task, token)
    }

    pub(super) async fn complete(
        &self,
        token: &Token,
        request: frontend::RespondWorkflowTaskCompletedRequest,
    ) -> Result<api::RespondWorkflowTaskCompletedResponse, Error> {
        let request = api::RespondWorkflowTaskCompletedRequest {
            namespace_id: LOCAL_NS.into(),
            complete_request: Some(request),
        };
        Box::pin(
            self.api
                .respond_workflow_task_completed(token.clone(), request),
        )
        .await
    }

    pub(super) async fn commands(
        &self,
        token: &Token,
        commands: Vec<Command>,
    ) -> Result<(), Error> {
        let request = frontend::RespondWorkflowTaskCompletedRequest {
            commands,
            ..Default::default()
        };
        self.complete(token, request).await.map(|_| ())
    }

    async fn fail_task(&self, token: &Token) -> Result<(), Error> {
        let request = api::RespondWorkflowTaskFailedRequest {
            namespace_id: LOCAL_NS.into(),
            failed_request: Some(frontend::RespondWorkflowTaskFailedRequest {
                cause: Cause::NonDeterministicError as i32,
                ..Default::default()
            }),
        };
        Box::pin(
            self.api
                .respond_workflow_task_failed(token.clone(), request),
        )
        .await
        .map(|_| ())
    }

    pub(super) async fn start_activity(&self) -> Token {
        let transfer = self.last_transfer();
        let dispatch = Box::pin(self.api.prepare_activity_transfer(&transfer))
            .await
            .unwrap()
            .expect("an activity task");
        let request = api::RecordActivityTaskStartedRequest {
            namespace_id: LOCAL_NS.into(),
            workflow_execution: Some(self.execution.clone()),
            scheduled_event_id: dispatch.scheduled_event_id,
            request_id: "activity-poll".into(),
            stamp: dispatch.stamp,
            clock: dispatch.clock,
            poll_request: Some(frontend::PollActivityTaskQueueRequest {
                task_queue: dispatch.task_queue,
                ..Default::default()
            }),
            ..Default::default()
        };
        let started = Box::pin(self.api.record_activity_task_started(request))
            .await
            .unwrap();
        Token {
            scheduled_event_id: dispatch.scheduled_event_id,
            activity_id: "a".into(),
            attempt: started.attempt,
            clock: started.clock,
            version: started.version,
            start_version: started.start_version,
            ..self.token()
        }
    }

    pub(super) async fn fail_activity(
        &self,
        token: &Token,
        non_retryable: bool,
    ) -> Result<(), Error> {
        let failure = temporal_common::failure::server("activity error", non_retryable);
        let request = api::RespondActivityTaskFailedRequest {
            namespace_id: LOCAL_NS.into(),
            failed_request: Some(frontend::RespondActivityTaskFailedRequest {
                failure: Some(failure),
                ..Default::default()
            }),
        };
        Box::pin(
            self.api
                .respond_activity_task_failed(token.clone(), request),
        )
        .await
        .map(|_| ())
    }

    /// The events that are written, which is all that the CLI gets.
    pub(super) async fn history(&self) -> Vec<HistoryEvent> {
        self.history_for(client_name::CLI, 100).await
    }

    async fn history_for(&self, client: &str, page_size: i32) -> Vec<HistoryEvent> {
        let mut metadata = MetadataMap::new();
        headers::set(&mut metadata, headers::CLIENT_NAME, client);
        headers::scope::scope(metadata, self.all_pages(page_size)).await
    }

    /// The types of the events after the first four, which must have the next IDs.
    async fn unwritten(&self, client: &str, page_size: i32) -> Vec<EventType> {
        let events = self.history_for(client, page_size).await;
        for (id, event) in (1..).zip(&events) {
            assert_eq!(event.event_id, id);
        }
        events[4..].iter().map(HistoryEvent::event_type).collect()
    }

    async fn all_pages(&self, page_size: i32) -> Vec<HistoryEvent> {
        let mut request = api::GetWorkflowExecutionHistoryRequest {
            namespace_id: LOCAL_NS.into(),
            request: Some(frontend::GetWorkflowExecutionHistoryRequest {
                execution: Some(self.execution.clone()),
                maximum_page_size: page_size,
                ..Default::default()
            }),
        };
        let mut events = Vec::new();
        loop {
            let page = Box::pin(self.api.get_workflow_execution_history(request.clone()))
                .await
                .unwrap();
            events.extend(page.history.unwrap().events);
            let token = page.response.unwrap().next_page_token;
            if token.is_empty() {
                return events;
            }
            let input = request.request.as_mut().unwrap();
            assert_ne!(input.next_page_token, token);
            input.next_page_token = token;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn invalid_commands_fail_the_workflow_task() {
    let mut run = Run::start(None).await;
    let (_, token) = run.poll().await;
    let marker = Attributes::RecordMarkerCommandAttributes(RecordMarkerCommandAttributes {
        marker_name: "dropped".into(),
        ..Default::default()
    });
    let marker = command(CommandType::RecordMarker, marker);
    let error = run
        .commands(&token, vec![marker, invalid_timer()])
        .await
        .unwrap_err();
    let error = message(&error, Code::InvalidArgument);
    assert!(error.starts_with("BadStartTimerAttributes: "), "{error}");
    let events = run.history().await;
    assert_eq!(events.len(), 4);
    let Some(EventAttributes::WorkflowTaskFailedEventAttributes(failed)) = &events[3].attributes
    else {
        panic!("{:?}", events[3])
    };
    assert_eq!(failed.cause(), Cause::BadStartTimerAttributes);
    assert_eq!(failed.failure.as_ref().unwrap().message, error);

    // The next attempt is not in the history until it succeeds, but SDKs get its events.
    let scheduled = EventType::WorkflowTaskScheduled;
    let started = EventType::WorkflowTaskStarted;
    assert_eq!(run.unwritten(client_name::GO_SDK, 100).await, [scheduled]);
    assert!(run.unwritten(client_name::UI, 100).await.is_empty());
    let (task, retry) = run.poll().await;
    assert_eq!(
        run.unwritten(client_name::GO_SDK, 1).await,
        [scheduled, started]
    );
    assert!(run.unwritten(client_name::CLI, 1).await.is_empty());
    assert_eq!(task.attempt, 2);
    assert_eq!(task.history.unwrap().events.len(), 6);
    let error = run.commands(&token, Vec::new()).await.unwrap_err();
    message(&error, Code::NotFound);
    // It is not failed again, but times out.
    let writes = run.host.store.count("update");
    let error = run
        .commands(&retry, vec![invalid_timer()])
        .await
        .unwrap_err();
    message(&error, Code::InvalidArgument);
    assert_eq!(run.host.store.count("update"), writes);

    run.fail_task(&retry).await.unwrap();
    let error = run.fail_task(&retry).await.unwrap_err();
    message(&error, Code::NotFound);
    assert_eq!(run.history().await.len(), 4);
    let (task, token) = run.poll().await;
    assert_eq!(task.attempt, 3);
    run.commands(&token, Vec::new()).await.unwrap();
    assert_eq!(
        types(&run.history().await)[3..],
        [
            EventType::WorkflowTaskFailed,
            EventType::WorkflowTaskScheduled,
            EventType::WorkflowTaskStarted,
            EventType::WorkflowTaskCompleted,
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn worker_keeps_the_workflow_task() {
    let mut run = Run::start(None).await;
    let (_, token) = run.poll().await;
    let marker = Attributes::RecordMarkerCommandAttributes(RecordMarkerCommandAttributes {
        marker_name: "local activity".into(),
        ..Default::default()
    });
    let heartbeat = frontend::RespondWorkflowTaskCompletedRequest {
        force_create_new_workflow_task: true,
        return_new_workflow_task: true,
        ..Default::default()
    };
    let request = frontend::RespondWorkflowTaskCompletedRequest {
        commands: vec![command(CommandType::RecordMarker, marker)],
        ..heartbeat.clone()
    };
    let transfers = run.host.store.keys(Category::TRANSFER).len();
    let response = run.complete(&token, request).await.unwrap();
    // Matching does not see the task.
    assert_eq!(run.host.store.keys(Category::TRANSFER).len(), transfers);
    assert!(response.started_response.unwrap().history.is_none());
    let task = response.new_workflow_task.unwrap();
    assert_eq!(task.previous_started_event_id, 3);
    assert_eq!(task.started_event_id, 7);
    assert_eq!(
        types(&task.history.unwrap().events),
        [
            EventType::WorkflowTaskCompleted,
            EventType::MarkerRecorded,
            EventType::WorkflowTaskScheduled,
            EventType::WorkflowTaskStarted,
        ]
    );

    let token = Token::decode(task.task_token).unwrap();
    let response = run.complete(&token, heartbeat.clone()).await.unwrap();
    let task = response.new_workflow_task.unwrap();
    assert_eq!(task.started_event_id, 10);
    let now = add(start_time(), Duration::from_mins(31));
    run.host.time.update(now);
    let token = Token::decode(task.task_token).unwrap();
    let error = run.complete(&token, heartbeat).await.unwrap_err();
    let error = message(&error, Code::NotFound);
    assert_eq!(error, "workflow task heartbeat timeout");
    let events = run.history().await;
    assert_eq!(events[10].event_type(), EventType::WorkflowTaskTimedOut);
}

#[tokio::test(start_paused = true)]
async fn activity_failures() {
    let policy = ProtoRetryPolicy {
        maximum_attempts: 3,
        ..Default::default()
    };
    for non_retryable in [false, true] {
        let mut run = Run::start(None).await;
        let (_, token) = run.poll().await;
        run.commands(&token, vec![activity(Some(policy.clone()))])
            .await
            .unwrap();
        let token = run.start_activity().await;
        run.fail_activity(&token, non_retryable).await.unwrap();
        // The attempt of the token is over.
        let error = run.fail_activity(&token, non_retryable).await.unwrap_err();
        message(&error, Code::NotFound);
        let timers = run.host.store.tasks(Category::TIMER);
        let retries = timers
            .iter()
            .filter(|task| matches!(task.kind, TaskKind::ActivityRetry { .. }))
            .count();
        let events = run.history().await;
        if non_retryable {
            assert_eq!(retries, 0);
            assert_eq!(
                types(&events[4..]),
                [
                    EventType::ActivityTaskScheduled,
                    EventType::ActivityTaskStarted,
                    EventType::ActivityTaskFailed,
                    EventType::WorkflowTaskScheduled,
                ]
            );
        } else {
            assert_eq!(retries, 1);
            assert_eq!(events.len(), 5);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn failed_workflow_is_retried() {
    let policy = ProtoRetryPolicy {
        initial_interval: Some(to_proto_duration(Duration::SECOND)),
        backoff_coefficient: 2.0,
        maximum_interval: Some(to_proto_duration(Duration::MINUTE)),
        maximum_attempts: 2,
        ..Default::default()
    };
    let mut run = Run::start(Some(policy)).await;
    let (_, token) = run.poll().await;
    let failure = temporal_common::failure::server("workflow error", false);
    let attributes = Attributes::FailWorkflowExecutionCommandAttributes(
        FailWorkflowExecutionCommandAttributes {
            failure: Some(failure),
        },
    );
    let fail = command(CommandType::FailWorkflowExecution, attributes);
    run.commands(&token, vec![fail]).await.unwrap();
    let events = run.history().await;
    let last = events.last().unwrap();
    let Some(EventAttributes::WorkflowExecutionFailedEventAttributes(failed)) = &last.attributes
    else {
        panic!("{last:?}")
    };
    assert_eq!(failed.retry_state(), RetryState::InProgress);
    assert!(!failed.new_execution_run_id.is_empty());
    assert_ne!(failed.new_execution_run_id, run.execution.run_id);
}

#[tokio::test(start_paused = true)]
async fn upsert_stores_sql_fields_and_replays_aliases() {
    use temporal_proto::temporal::api::command::v1::UpsertWorkflowSearchAttributesCommandAttributes;
    use temporal_proto::temporal::api::common::v1::SearchAttributes;
    use temporal_searchattribute::{encode_keyword, testing::TestMapper};

    let mut run = Run::start(None).await;
    let translator = temporal_validation::search_attributes::testing::translator(TestMapper {
        namespace: "local".into(),
        with_custom_schedule_id: false,
    });
    let search = crate::engine::HistorySearchAttributes::new(
        &Collection::new(Arc::new(temporal_dynamicconfig::StaticClient::default())),
        translator,
        temporal_common::metrics::Handler::noop(),
    );
    run.api = run.api.with_search_attributes(Arc::new(search));
    let upsert = |name: &str| {
        let fields = [(name.to_owned(), encode_keyword("blue"))];
        let attr = UpsertWorkflowSearchAttributesCommandAttributes {
            search_attributes: Some(SearchAttributes {
                indexed_fields: fields.into(),
            }),
        };
        command(
            CommandType::UpsertWorkflowSearchAttributes,
            Attributes::UpsertWorkflowSearchAttributesCommandAttributes(attr),
        )
    };
    let (_, token) = run.poll().await;
    run.commands(&token, vec![upsert("AliasForKeyword01")])
        .await
        .unwrap();
    let stored = run.describe(false, &run.execution.run_id).await.unwrap();
    let state = stored.database_mutable_state.unwrap();
    let fields = state.execution_info.unwrap().search_attributes;
    assert_eq!(fields["Keyword01"], encode_keyword("blue"));
    assert!(!fields.contains_key("AliasForKeyword01"));
    let request = api::GetWorkflowExecutionHistoryReverseRequest {
        namespace_id: LOCAL_NS.into(),
        request: Some(frontend::GetWorkflowExecutionHistoryReverseRequest {
            execution: Some(run.execution.clone()),
            maximum_page_size: 100,
            ..Default::default()
        }),
    };
    let page = Box::pin(run.api.get_workflow_execution_history_reverse(request))
        .await
        .unwrap();
    let events = page.response.unwrap().history.unwrap().events;
    let Some(EventAttributes::UpsertWorkflowSearchAttributesEventAttributes(attr)) =
        &events[0].attributes
    else {
        panic!("missing upsert")
    };
    let fields = &attr.search_attributes.as_ref().unwrap().indexed_fields;
    assert_eq!(fields["AliasForKeyword01"], encode_keyword("blue"));
    assert!(!fields.contains_key("Keyword01"));
}

#[tokio::test(start_paused = true)]
async fn mutable_state_poll_returns_snapshot_when_shard_stops() {
    let run = Run::start(None).await;
    let request = api::GetMutableStateRequest {
        namespace_id: LOCAL_NS.into(),
        execution: Some(run.execution.clone()),
        ..Default::default()
    };
    let snapshot = run
        .api
        .get_mutable_state(request.clone(), None)
        .await
        .unwrap();
    let poll = run.api.get_mutable_state(
        api::GetMutableStateRequest {
            expected_next_event_id: snapshot.next_event_id,
            ..request
        },
        None,
    );
    tokio::pin!(poll);
    let tick = std::time::Duration::from_millis(100);
    assert!(tokio::time::timeout(tick, &mut poll).await.is_err());
    run._shard.unload_for_ownership_lost();
    let result = tokio::time::timeout(tick, poll).await.unwrap().unwrap();
    assert_eq!(result, snapshot);
}

#[tokio::test(start_paused = true)]
async fn mutable_state_poll_reserves_the_callers_last_second() {
    let run = Run::start(None).await;
    let request = api::GetMutableStateRequest {
        namespace_id: LOCAL_NS.into(),
        execution: Some(run.execution.clone()),
        expected_next_event_id: 3,
        ..Default::default()
    };
    let deadline = chrono::Utc::now() + chrono::Duration::milliseconds(500);
    let poll = run.api.get_mutable_state(request, Some(deadline));
    let state = tokio::time::timeout(std::time::Duration::from_millis(100), poll)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state.next_event_id, 3);
}
