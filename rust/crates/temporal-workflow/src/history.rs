//! Splits a history into what each workflow task got to see (`history` in the Go SDK).

use std::collections::VecDeque;

use async_trait::async_trait;
use temporal_proto::temporal::api::{
    enums::v1::EventType,
    history::v1::{HistoryEvent, history_event::Attributes},
    protocol::v1::Message,
};

use crate::{flags, task::TaskError, update};

/// The pages of a history after the one that came with the workflow task.
#[async_trait]
pub trait HistoryPages: Send {
    fn has_next(&self) -> bool;

    async fn next(&mut self) -> Result<Vec<HistoryEvent>, String>;

    /// Lets [`Self::next`] start with the first event of the workflow.
    async fn restart(&mut self) -> Result<(), String>;
}

/// What the events up to the start of a workflow task say, and what the worker answered.
#[derive(Debug, Default)]
pub(crate) struct Batch {
    pub events: Vec<HistoryEvent>,
    /// The markers that the workflow recorded in this workflow task. They are in the events of the next one.
    pub markers: Vec<HistoryEvent>,
    /// The updates that the workflow accepted in this workflow task. Also from the next one's events.
    pub accepted: Vec<Message>,
    /// The updates that the server put into the history before the workflow saw them.
    pub admitted: Vec<Message>,
    pub flags: Vec<u32>,
    pub sdk_name: String,
    pub sdk_version: String,
}

pub(crate) struct Query<'a> {
    pub query_type: &'a str,
    /// The query sees the workflow as it was after this workflow task.
    pub previous_started_event_id: i64,
}

pub(crate) struct History<'a> {
    pages: &'a mut dyn HistoryPages,
    query: Option<Query<'a>>,
    events: VecDeque<HistoryEvent>,
    next_event_id: i64,
    /// 0 for all events that there are.
    last_event_id: i64,
    pub last_handled_event_id: i64,
    next: Option<Batch>,
}

pub(crate) fn is_command_event(event: &HistoryEvent) -> bool {
    use EventType::*;
    matches!(
        event.event_type(),
        WorkflowExecutionCompleted
            | WorkflowExecutionFailed
            | WorkflowExecutionCanceled
            | WorkflowExecutionContinuedAsNew
            | ActivityTaskScheduled
            | ActivityTaskCancelRequested
            | TimerStarted
            | TimerCanceled
            | MarkerRecorded
            | StartChildWorkflowExecutionInitiated
            | RequestCancelExternalWorkflowExecutionInitiated
            | SignalExternalWorkflowExecutionInitiated
            | UpsertWorkflowSearchAttributes
            | WorkflowPropertiesModified
            | WorkflowExecutionUpdateAccepted
            | WorkflowExecutionUpdateCompleted
            | WorkflowExecutionUpdateRejected
            | NexusOperationScheduled
            | NexusOperationCancelRequested
    )
}

impl<'a> History<'a> {
    pub fn new(
        events: Vec<HistoryEvent>,
        pages: &'a mut dyn HistoryPages,
        started_event_id: i64,
        last_handled_event_id: i64,
        query: Option<Query<'a>>,
    ) -> Self {
        Self {
            pages,
            query,
            next_event_id: events.first().map_or(0, |event| event.event_id),
            events: events.into(),
            last_event_id: started_event_id,
            last_handled_event_id,
            next: None,
        }
    }

    pub fn is_beyond_query(&self, event_id: i64) -> bool {
        self.query
            .as_ref()
            .is_some_and(|query| event_id > query.previous_started_event_id)
    }

    /// Whether the batch after the last one that was returned is empty.
    pub fn at_end(&self) -> bool {
        self.next.as_ref().is_none_or(|next| next.events.is_empty())
    }

    /// The next batch, which is empty at the end.
    pub async fn next_batch(&mut self) -> Result<Batch, TaskError> {
        let mut batch = match self.next.take() {
            Some(batch) => batch,
            None => self.read_batch().await?,
        };
        // Its own markers were for the batch before.
        batch.markers.clear();
        batch.accepted.clear();
        if let Some(last) = batch.events.last()
            && !self.is_beyond_query(last.event_id)
        {
            let mut next = self.read_batch().await?;
            batch.markers = std::mem::take(&mut next.markers);
            batch.accepted = std::mem::take(&mut next.accepted);
            self.next = Some(next);
        } else {
            // Go returns the same batch again here, but nobody asks for it.
            self.next = Some(Batch::default());
        }
        Ok(batch)
    }

    /// Loads pages until there is an event. False at the end of the history.
    async fn load(&mut self) -> Result<bool, TaskError> {
        while self.events.is_empty() {
            if !self.pages.has_next() {
                return Ok(false);
            }
            self.events
                .extend(self.pages.next().await.map_err(TaskError::History)?);
        }
        Ok(true)
    }

    fn check_end(&self) -> Result<(), TaskError> {
        let (last, next) = (self.last_event_id, self.next_event_id);
        if last > 0 && next <= last {
            return Err(TaskError::History(format!(
                "history_events: premature end of stream, expectedLastEventID={last} but no more \
                 events after eventID={}",
                next - 1
            )));
        }
        if last > 0 && next != last + 1 {
            tracing::warn!(
                expected = last,
                processed = next - 1,
                "history_events: processed events past the expected lastEventID"
            );
        }
        Ok(())
    }

    async fn read_batch(&mut self) -> Result<Batch, TaskError> {
        let mut batch = Batch::default();
        loop {
            if !self.load().await? {
                self.check_end()?;
                return Ok(batch);
            }
            let Some(event) = self.events.pop_front() else {
                return Ok(batch);
            };
            let id = event.event_id;
            if self.next_event_id == 0 {
                self.next_event_id = id;
            }
            if id != self.next_event_id {
                return Err(TaskError::History(format!(
                    "missing history events, expectedNextEventID={} but receivedNextEventID={id}",
                    self.next_event_id
                )));
            }
            self.next_event_id += 1;
            if id <= self.last_handled_event_id {
                continue;
            }
            self.last_handled_event_id = id;
            match event.event_type() {
                EventType::WorkflowTaskStarted => {
                    if self.is_beyond_query(id) || self.read_answer(id, &mut batch).await? {
                        batch.events.push(event);
                        return Ok(batch);
                    }
                }
                EventType::WorkflowTaskScheduled | EventType::WorkflowTaskTimedOut => {}
                EventType::MarkerRecorded => {
                    batch.markers.push(event.clone());
                    batch.events.push(event);
                }
                _ => {
                    match &event.attributes {
                        Some(Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(a)) => {
                            batch.accepted.push(update::request(
                                a.accepted_request_message_id.clone(),
                                a.protocol_instance_id.clone(),
                                a.accepted_request_sequencing_event_id,
                                a.accepted_request.as_ref(),
                            ));
                        }
                        Some(Attributes::WorkflowExecutionUpdateAdmittedEventAttributes(a)) => {
                            let meta = a.request.as_ref().and_then(|r| r.meta.clone());
                            let update_id = meta.unwrap_or_default().update_id;
                            batch.admitted.push(update::request(
                                format!("{update_id}/request"),
                                update_id,
                                id,
                                a.request.as_ref(),
                            ));
                        }
                        _ => {}
                    }
                    batch.events.push(event);
                }
            }
        }
    }

    /// Looks at the event after the start of a workflow task. False if the workflow task failed, so
    /// that the workflow never got it.
    async fn read_answer(&mut self, started: i64, batch: &mut Batch) -> Result<bool, TaskError> {
        self.load().await?;
        let answer = self.events.front();
        let completed = answer.and_then(|event| match &event.attributes {
            Some(Attributes::WorkflowTaskCompletedEventAttributes(completed)) => Some(completed),
            _ => None,
        });
        if let Some(query) = &self.query
            && started == query.previous_started_event_id
            && completed.is_none()
        {
            return Err(TaskError::History(format!(
                "cannot replay query {:?}: workflow task started at event {started} has not \
                 completed",
                query.query_type
            )));
        }
        if let Some(sdk) = completed.and_then(|completed| completed.sdk_metadata.as_ref()) {
            if let Some(unknown) = sdk
                .lang_used_flags
                .iter()
                .find(|flag| !flags::is_known(**flag))
            {
                return Err(TaskError::UnknownFlag(*unknown));
            }
            batch.flags.extend(&sdk.lang_used_flags);
            batch.sdk_name.clone_from(&sdk.sdk_name);
            batch.sdk_version.clone_from(&sdk.sdk_version);
        }
        let failed = answer.is_some_and(|event| {
            matches!(
                event.event_type(),
                EventType::WorkflowTaskTimedOut | EventType::WorkflowTaskFailed
            )
        });
        Ok(!failed)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) struct NoPages;

    #[async_trait]
    impl HistoryPages for NoPages {
        fn has_next(&self) -> bool {
            false
        }

        async fn next(&mut self) -> Result<Vec<HistoryEvent>, String> {
            Ok(Vec::new())
        }

        async fn restart(&mut self) -> Result<(), String> {
            Err("there are no pages".to_owned())
        }
    }

    fn events(types: &[EventType]) -> Vec<HistoryEvent> {
        (1..)
            .zip(types)
            .map(|(event_id, event_type)| HistoryEvent {
                event_id,
                event_type: *event_type as i32,
                ..Default::default()
            })
            .collect()
    }

    fn ids(events: &[HistoryEvent]) -> Vec<i64> {
        events.iter().map(|event| event.event_id).collect()
    }

    #[tokio::test]
    async fn failed_workflow_tasks_do_not_end_a_batch() {
        use EventType::*;
        let events = events(&[
            WorkflowExecutionStarted,
            WorkflowTaskScheduled,
            WorkflowTaskStarted,
            WorkflowTaskTimedOut,
            WorkflowTaskScheduled,
            WorkflowTaskStarted,
            WorkflowTaskCompleted,
            MarkerRecorded,
            TimerStarted,
        ]);
        let mut pages = NoPages;
        let mut history = History::new(events.clone(), &mut pages, 0, 0, None);
        let first = history.next_batch().await.unwrap();
        assert_eq!(
            (ids(&first.events), ids(&first.markers)),
            (vec![1, 6], vec![8])
        );
        assert!(!history.at_end());
        let second = history.next_batch().await.unwrap();
        assert_eq!(
            (ids(&second.events), ids(&second.markers)),
            (vec![7, 8, 9], vec![])
        );
        assert!(history.next_batch().await.unwrap().events.is_empty());

        let mut history = History::new(events.clone(), &mut pages, 12, 0, None);
        // Reading ahead for the markers already finds the end.
        assert!(history.next_batch().await.is_err());
        let mut history = History::new(events, &mut pages, 0, 7, None);
        assert_eq!(ids(&history.next_batch().await.unwrap().events), [8, 9]);
    }
}
