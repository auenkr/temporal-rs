//! Histories on their way to clients (`service/history/api/get_history_util.go`).

use temporal_common::{error::ServiceError, failure};
use temporal_proto::temporal::{
    api::{
        enums::v1::{EventType, TimeoutType},
        history::v1::{
            History, HistoryEvent, WorkflowExecutionContinuedAsNewEventAttributes,
            history_event::Attributes,
        },
    },
    server::api::historyservice::v1::GetWorkflowExecutionHistoryResponse,
};

use crate::search_attributes::Translator;

/// How a client wants a history.
#[derive(Clone, Copy, Debug)]
pub struct View {
    /// Only the last event, for the result of the workflow.
    pub close_event_only: bool,
    /// The client supports [`temporal_common::headers::FEATURE_FOLLOWS_NEXT_RUN_ID`].
    pub follows_next_run_id: bool,
}

/// The history service may leave the preparation of events to its callers, and then puts them in a
/// field of its own.
pub async fn process_internal(
    translator: &Translator,
    response: &mut GetWorkflowExecutionHistoryResponse,
    namespace: &str,
    view: View,
) -> Result<(), ServiceError> {
    let Some(mut history) = response.history.take() else {
        return Ok(());
    };
    if view.close_event_only {
        let before_last = history.events.len().saturating_sub(1);
        history.events.drain(..before_last);
    }
    translator
        .outgoing_events(&mut history.events, namespace)
        .await?;
    fix_follow_events(&mut history, view);
    response.response.get_or_insert_default().history = Some(history);
    Ok(())
}

/// Clients from before September 2021 find the next run only through a continued-as-new event. When
/// they wait for a result, they get one in place of the real event.
pub fn fix_follow_events(history: &mut History, view: View) {
    if view.close_event_only
        && !view.follows_next_run_id
        && let Some(last) = history.events.last_mut()
        && let Some(event) = as_continued_as_new(last)
    {
        *last = event;
    }
}

#[allow(deprecated)] // failure
fn as_continued_as_new(event: &HistoryEvent) -> Option<HistoryEvent> {
    let (run_id, result, failure) = match event.attributes.as_ref()? {
        Attributes::WorkflowExecutionCompletedEventAttributes(a) => {
            (&a.new_execution_run_id, a.result.clone(), None)
        }
        Attributes::WorkflowExecutionFailedEventAttributes(a) => {
            (&a.new_execution_run_id, None, a.failure.clone())
        }
        Attributes::WorkflowExecutionTimedOutEventAttributes(a) => {
            let failure = failure::timeout("workflow timeout", TimeoutType::StartToClose);
            (&a.new_execution_run_id, None, Some(failure))
        }
        _ => return None,
    };
    if run_id.is_empty() {
        return None;
    }
    let attributes = WorkflowExecutionContinuedAsNewEventAttributes {
        new_execution_run_id: run_id.clone(),
        last_completion_result: result,
        failure,
        ..Default::default()
    };
    Some(HistoryEvent {
        event_id: event.event_id,
        event_time: event.event_time,
        event_type: EventType::WorkflowExecutionContinuedAsNew.into(),
        version: event.version,
        task_id: event.task_id,
        attributes: Some(Attributes::WorkflowExecutionContinuedAsNewEventAttributes(
            attributes,
        )),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use temporal_common::payload;
    use temporal_proto::temporal::api::{
        common::v1::{Payloads, SearchAttributes},
        failure::v1::{Failure, failure::FailureInfo},
        history::v1::{
            WorkflowExecutionCompletedEventAttributes, WorkflowExecutionFailedEventAttributes,
            WorkflowExecutionStartedEventAttributes, WorkflowExecutionTimedOutEventAttributes,
        },
        workflowservice::v1::GetWorkflowExecutionHistoryResponse as ClientResponse,
    };
    use temporal_searchattribute::testing::TestMapper;

    use super::*;
    use crate::search_attributes::testing::translator;

    fn event(attributes: Attributes) -> HistoryEvent {
        HistoryEvent {
            event_id: 5,
            version: 6,
            task_id: 7,
            attributes: Some(attributes),
            ..Default::default()
        }
    }

    fn started() -> HistoryEvent {
        let field = ("Keyword01".to_owned(), payload::from_string("value"));
        event(Attributes::WorkflowExecutionStartedEventAttributes(
            WorkflowExecutionStartedEventAttributes {
                search_attributes: Some(SearchAttributes {
                    indexed_fields: [field].into(),
                }),
                ..Default::default()
            },
        ))
    }

    fn view(close_event_only: bool, follows_next_run_id: bool) -> View {
        View {
            close_event_only,
            follows_next_run_id,
        }
    }

    #[test]
    #[allow(deprecated)] // failure
    fn replaces_close_events_for_old_clients() {
        let run_id = "new-run".to_owned();
        let completed = |new_execution_run_id| {
            event(Attributes::WorkflowExecutionCompletedEventAttributes(
                WorkflowExecutionCompletedEventAttributes {
                    result: Some(Payloads::default()),
                    new_execution_run_id,
                    ..Default::default()
                },
            ))
        };
        let failed = event(Attributes::WorkflowExecutionFailedEventAttributes(
            WorkflowExecutionFailedEventAttributes {
                failure: Some(Failure {
                    message: "failed".into(),
                    ..Default::default()
                }),
                new_execution_run_id: run_id.clone(),
                ..Default::default()
            },
        ));
        let timed_out = event(Attributes::WorkflowExecutionTimedOutEventAttributes(
            WorkflowExecutionTimedOutEventAttributes {
                new_execution_run_id: run_id.clone(),
                ..Default::default()
            },
        ));

        for last in [completed(String::new()), started()] {
            let mut history = History { events: vec![last] };
            let before = history.clone();
            fix_follow_events(&mut history, view(true, false));
            assert_eq!(history, before);
        }
        for (last, message) in [
            (completed(run_id.clone()), None),
            (failed, Some("failed")),
            (timed_out, Some("workflow timeout")),
        ] {
            let mut history = History { events: vec![last] };
            let before = history.clone();
            fix_follow_events(&mut history, view(false, false));
            fix_follow_events(&mut history, view(true, true));
            assert_eq!(history, before);

            fix_follow_events(&mut history, view(true, false));
            let event = &history.events[0];
            assert_eq!((event.event_id, event.version, event.task_id), (5, 6, 7));
            assert_eq!(
                event.event_type(),
                EventType::WorkflowExecutionContinuedAsNew
            );
            let Some(Attributes::WorkflowExecutionContinuedAsNewEventAttributes(a)) =
                &event.attributes
            else {
                panic!("{event:?}");
            };
            assert_eq!(a.new_execution_run_id, run_id);
            assert_eq!(a.last_completion_result.is_some(), message.is_none());
            assert_eq!(a.failure.as_ref().map(|f| f.message.as_str()), message);
            if message == Some("workflow timeout") {
                let info = a.failure.as_ref().unwrap().failure_info.as_ref();
                let Some(FailureInfo::TimeoutFailureInfo(info)) = info else {
                    panic!("{info:?}");
                };
                assert_eq!(info.timeout_type(), TimeoutType::StartToClose);
            }
        }
    }

    #[tokio::test]
    async fn processes_only_histories_that_are_not_ready() {
        let translator = translator(TestMapper::default());
        let ready = GetWorkflowExecutionHistoryResponse {
            response: Some(ClientResponse {
                history: Some(History {
                    events: vec![started()],
                }),
                next_page_token: "next".into(),
                ..Default::default()
            }),
            history: None,
        };
        let namespace = "test-namespace";
        let mut response = ready.clone();
        let result = process_internal(&translator, &mut response, namespace, view(false, true));
        result.await.unwrap();
        assert_eq!(response, ready);

        for (close_event_only, count) in [(false, 2), (true, 1)] {
            let mut response = ready.clone();
            response.history = Some(History {
                events: vec![started(), started()],
            });
            let view = view(close_event_only, true);
            let result = process_internal(&translator, &mut response, namespace, view);
            result.await.unwrap();
            assert_eq!(response.history, None);
            let response = response.response.unwrap();
            assert_eq!(response.next_page_token, "next");
            let events = response.history.unwrap().events;
            assert_eq!(events.len(), count);
            for event in &events {
                let field = temporal_searchattribute::event_field(event);
                let fields = &field.unwrap().as_ref().unwrap().indexed_fields;
                assert_eq!(fields.len(), 1);
                assert_eq!(fields["AliasForKeyword01"].metadata["type"], "Keyword");
            }
        }

        let mut response = GetWorkflowExecutionHistoryResponse {
            history: Some(History::default()),
            ..Default::default()
        };
        let result = process_internal(&translator, &mut response, namespace, view(true, false));
        result.await.unwrap();
        assert_eq!(response.response.unwrap().history, Some(History::default()));
    }
}
