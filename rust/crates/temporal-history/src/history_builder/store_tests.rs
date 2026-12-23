//! Ported from `history_builder_test.go` and `history_builder_categorization_test.go`.

use std::sync::Mutex;

use prost::Message;
use temporal_proto::temporal::api::common::v1::{Callback, Link, Payloads, callback, link};
use temporal_proto::temporal::api::update::v1::{Meta, Request};
use temporal_proto::temporal::api::workflowservice::v1::StartWorkflowExecutionRequest as Start;
use temporal_proto::temporal::server::api::historyservice::v1::StartWorkflowExecutionRequest;
use temporal_proto::temporal::server::api::workflow::v1::ParentExecutionInfo;

use super::*;
use crate::time;

const VERSION: i64 = 42;
const NEXT_EVENT_ID: i64 = 100;

fn now() -> Time {
    Time::from_timestamp(1_700_000_000, 5).unwrap()
}

fn builder_with(db_buffer: Vec<HistoryEvent>, max_batch_bytes: usize) -> HistoryBuilder {
    let next = Mutex::new(1000);
    let task_ids: TaskIdGenerator = Arc::new(move |count| {
        let mut next = next.lock().unwrap();
        let first = *next;
        *next += count as i64;
        Ok((first..*next).collect())
    });
    HistoryBuilder::new(
        Arc::new(now),
        task_ids,
        VERSION,
        NEXT_EVENT_ID,
        db_buffer.into_iter().map(Stored::new).collect(),
        max_batch_bytes,
    )
}

fn builder() -> HistoryBuilder {
    builder_with(Vec::new(), 0)
}

fn event_of_type(event_type: EventType) -> HistoryEvent {
    HistoryEvent {
        event_type: event_type as i32,
        ..Default::default()
    }
}

fn buffered(attributes: impl EventAttributes) -> HistoryEvent {
    HistoryEvent {
        event_id: BUFFERED_EVENT_ID,
        ..create_event(attributes, now(), VERSION)
    }
}

fn timer_fired(timer_id: &str) -> history::TimerFiredEventAttributes {
    history::TimerFiredEventAttributes {
        timer_id: timer_id.to_owned(),
        started_event_id: 3,
    }
}

fn activity_started(scheduled_event_id: i64) -> history::ActivityTaskStartedEventAttributes {
    history::ActivityTaskStartedEventAttributes {
        scheduled_event_id,
        ..Default::default()
    }
}

fn activity_completed(scheduled_event_id: i64) -> history::ActivityTaskCompletedEventAttributes {
    history::ActivityTaskCompletedEventAttributes {
        scheduled_event_id,
        started_event_id: BUFFERED_EVENT_ID,
        ..Default::default()
    }
}

fn marker(size: usize) -> history::MarkerRecordedEventAttributes {
    history::MarkerRecordedEventAttributes {
        marker_name: "m".repeat(size),
        ..Default::default()
    }
}

fn signal(size: usize) -> history::WorkflowExecutionSignaledEventAttributes {
    history::WorkflowExecutionSignaledEventAttributes {
        signal_name: "s".repeat(size),
        ..Default::default()
    }
}

fn ids(events: &[Stored<HistoryEvent>]) -> Vec<i64> {
    events.iter().map(|event| event.event_id).collect()
}

fn types(events: &[Stored<HistoryEvent>]) -> Vec<EventType> {
    events.iter().map(|event| event.event_type()).collect()
}

#[test]
fn every_event_type_has_attributes() {
    let known = (0..=100).filter_map(|n| EventType::try_from(n).ok());
    // 60 types besides UNSPECIFIED at the pinned API version, one attribute message each.
    assert_eq!(known.count(), 61);
}

#[test]
fn buffered_event_types() {
    use EventType::*;
    let buffered: Vec<_> = (1..=60)
        .map(|n| EventType::try_from(n).unwrap())
        .filter(|event_type| is_buffered(*event_type))
        .collect();
    let expected = [
        ActivityTaskStarted,
        ActivityTaskCompleted,
        ActivityTaskFailed,
        ActivityTaskTimedOut,
        ActivityTaskCanceled,
        TimerFired,
        WorkflowExecutionCancelRequested,
        RequestCancelExternalWorkflowExecutionFailed,
        ExternalWorkflowExecutionCancelRequested,
        WorkflowExecutionSignaled,
        StartChildWorkflowExecutionFailed,
        ChildWorkflowExecutionStarted,
        ChildWorkflowExecutionCompleted,
        ChildWorkflowExecutionFailed,
        ChildWorkflowExecutionCanceled,
        ChildWorkflowExecutionTimedOut,
        ChildWorkflowExecutionTerminated,
        SignalExternalWorkflowExecutionFailed,
        ExternalWorkflowExecutionSignaled,
        WorkflowExecutionUpdateRejected,
        WorkflowPropertiesModifiedExternally,
        ActivityPropertiesModifiedExternally,
        WorkflowExecutionUpdateAdmitted,
        NexusOperationStarted,
        NexusOperationCompleted,
        NexusOperationFailed,
        NexusOperationCanceled,
        NexusOperationTimedOut,
        WorkflowExecutionOptionsUpdated,
        NexusOperationCancelRequestCompleted,
        NexusOperationCancelRequestFailed,
        WorkflowExecutionPaused,
        WorkflowExecutionUnpaused,
        WorkflowExecutionTimeSkippingTransitioned,
    ];
    assert_eq!(buffered, expected);
}

#[test]
fn started_event_copies_request() {
    let mut builder = builder();
    let links = vec![Link {
        variant: Some(link::Variant::BatchJob(link::BatchJob {
            job_id: "job".to_owned(),
        })),
    }];
    let request = StartWorkflowExecutionRequest {
        start_request: Some(Start {
            workflow_id: "wf".to_owned(),
            links: links.clone(),
            ..Default::default()
        }),
        parent_execution_info: Some(ParentExecutionInfo {
            namespace: "parent-ns".to_owned(),
            initiated_id: 7,
            ..Default::default()
        }),
        attempt: 2,
        ..Default::default()
    };
    let start = now() - chrono::TimeDelta::seconds(5);
    let event = builder.add_workflow_execution_started(
        start,
        &request,
        None,
        "prev".to_owned(),
        "first".to_owned(),
        "original".to_owned(),
    );
    assert_eq!(event.event_id, NEXT_EVENT_ID);
    assert_eq!(event.event_time, Some(to_proto_timestamp(start)));
    assert_eq!(event.version, VERSION);
    assert_eq!(event.task_id, EMPTY_EVENT_TASK_ID);
    assert_eq!(event.links, links);
    let attributes = history::WorkflowExecutionStartedEventAttributes::of(&event).unwrap();
    assert_eq!(attributes.workflow_id, "wf");
    assert_eq!(attributes.parent_workflow_namespace, "parent-ns");
    assert_eq!(attributes.parent_initiated_event_id, 7);
    assert_eq!(attributes.continued_execution_run_id, "prev");
    assert_eq!(attributes.first_execution_run_id, "first");
    assert_eq!(attributes.original_execution_run_id, "original");
    assert_eq!(attributes.attempt, 2);
    assert!(history::TimerFiredEventAttributes::of(&event).is_err());
}

#[test]
fn time_skipping_target_is_clamped() {
    let hour = chrono::TimeDelta::hours(1);
    for (target, expected) in [
        (Some(now() + hour), Some(now() + hour)),
        (Some(now() - hour), Some(now())),
        (Some(now()), Some(now())),
        (Some(time::ZERO), None),
        (None, None),
    ] {
        let event = builder().add_time_skipping_transitioned(target, true);
        assert!(event.worker_may_ignore);
        assert_eq!(
            history::WorkflowExecutionTimeSkippingTransitionedEventAttributes::of(&event),
            Ok(
                &history::WorkflowExecutionTimeSkippingTransitionedEventAttributes {
                    target_time: expected.map(to_proto_timestamp),
                    disabled_after_fast_forward: true,
                    wall_clock_time: Some(to_proto_timestamp(now())),
                }
            )
        );
    }
}

#[test]
fn update_accepted_copies_nexus_callback_links() {
    let link = |id: &str| Link {
        variant: Some(link::Variant::BatchJob(link::BatchJob {
            job_id: id.to_owned(),
        })),
    };
    let request = Request {
        completion_callbacks: vec![
            Callback {
                variant: Some(callback::Variant::Nexus(callback::Nexus::default())),
                links: vec![link("a"), link("b")],
            },
            Callback {
                variant: Some(callback::Variant::Internal(callback::Internal::default())),
                links: vec![link("c")],
            },
        ],
        ..Default::default()
    };
    let mut builder = builder();
    let (event, _) = builder.add_workflow_execution_update_accepted(
        "protocol".to_owned(),
        "message".to_owned(),
        1,
        Some(request),
    );
    assert_eq!(event.links, [link("a"), link("b")]);
    // The links count towards the batch size.
    assert_eq!(builder.mem_latest_batch_bytes, event.encoded_len());
}

#[test]
fn events_are_batched_or_buffered() {
    let mut builder = builder();
    assert!(!builder.is_dirty());
    let (first, first_batch) = builder.record(marker(1));
    let (second, second_batch) = builder.record(marker(1));
    assert_eq!((first.event_id, first_batch), (100, 100));
    assert_eq!((second.event_id, second_batch), (101, 100));
    assert_eq!(builder.last_buffered_event_index(), None);

    let (event, batch) = builder.record(signal(1));
    assert_eq!((event.event_id, batch), (BUFFERED_EVENT_ID, EMPTY_EVENT_ID));
    assert_eq!(builder.last_buffered_event_index(), Some(0));
    assert_eq!(builder.next_event_id(), 102);
    assert_eq!(
        builder.size_in_bytes_of_buffered_events(),
        event.encoded_len()
    );
    assert_eq!(builder.last_event_version(), Some(VERSION));
    assert!(builder.is_dirty());

    builder.flush_and_create_new_batch();
    assert_eq!(builder.latest_event_batch_id(), EMPTY_EVENT_ID);
    assert_eq!(builder.last_event_version(), Some(VERSION));
    assert_eq!(builder.record(marker(1)).1, 102);
}

#[test]
fn finish_keeps_or_flushes_buffers() {
    for flush in [false, true] {
        let in_db = buffered(timer_fired("db"));
        let mut builder = builder_with(vec![in_db.clone()], 0);
        builder.record(marker(1));
        let (in_memory, _) = builder.record(signal(1));
        assert_eq!(builder.last_buffered_event_index(), Some(1));

        let mutation = builder.finish(flush).unwrap();
        assert_eq!(mutation.db_clear_buffer, flush);
        if flush {
            let [batch] = &mutation.db_events_batches[..] else {
                panic!("{mutation:?}");
            };
            assert_eq!(ids(batch), [100, 101, 102]);
            assert_eq!(
                types(batch),
                [
                    EventType::MarkerRecorded,
                    EventType::TimerFired,
                    EventType::WorkflowExecutionSignaled
                ]
            );
            let task_ids: Vec<_> = batch.iter().map(|event| event.task_id).collect();
            assert_eq!(task_ids, [1000, 1001, 1002]);
            assert_eq!(mutation.db_buffer_batch, []);
            assert_eq!(mutation.mem_buffer_batch, []);
        } else {
            assert_eq!(ids(&mutation.db_events_batches[0]), [100]);
            assert_eq!(mutation.db_buffer_batch, [Stored::new(in_memory.clone())]);
            assert_eq!(
                mutation.mem_buffer_batch,
                [in_db, in_memory].map(Stored::new)
            );
        }
    }
}

#[test]
fn completions_are_reordered_and_wired() {
    let mut builder = builder_with(
        vec![
            buffered(activity_completed(5)),
            buffered(activity_started(5)),
        ],
        0,
    );
    builder.record(history::ChildWorkflowExecutionTimedOutEventAttributes {
        initiated_event_id: 6,
        started_event_id: 77,
        ..Default::default()
    });
    builder.record(history::ChildWorkflowExecutionStartedEventAttributes {
        initiated_event_id: 6,
        ..Default::default()
    });
    // Started in an earlier transaction, so its started event id is already right.
    builder.record(history::ActivityTaskFailedEventAttributes {
        scheduled_event_id: 8,
        started_event_id: 9,
        ..Default::default()
    });

    let expected = BTreeMap::from([(5, 100), (6, 101)]);
    let flushed = builder.flush_buffer_to_current_batch();
    assert_eq!(flushed.scheduled_to_started, expected);

    let mutation = builder.finish(true).unwrap();
    let batch = &mutation.db_events_batches[0];
    assert_eq!(
        types(batch),
        [
            EventType::ActivityTaskStarted,
            EventType::ChildWorkflowExecutionStarted,
            EventType::ActivityTaskCompleted,
            EventType::ChildWorkflowExecutionTimedOut,
            EventType::ActivityTaskFailed,
        ]
    );
    assert_eq!(ids(batch), [100, 101, 102, 103, 104]);
    let completed = history::ActivityTaskCompletedEventAttributes::of(&batch[2]).unwrap();
    assert_eq!(completed.started_event_id, 100);
    let child = history::ChildWorkflowExecutionTimedOutEventAttributes::of(&batch[3]).unwrap();
    assert_eq!(child.started_event_id, 101);
    let failed = history::ActivityTaskFailedEventAttributes::of(&batch[4]).unwrap();
    assert_eq!(failed.started_event_id, 9);
    assert_eq!(mutation.buffered_event_ids.scheduled_to_started, expected);
}

#[test]
fn request_ids_are_wired_by_buffer_position() {
    let mut builder = builder();
    // Reordered to the end, so later events have a lower id than their position suggests.
    builder.record(activity_completed(5));
    builder.record(history::WorkflowExecutionSignaledEventAttributes {
        request_id: "signal".to_owned(),
        ..Default::default()
    });
    let admitted = history::WorkflowExecutionUpdateAdmittedEventAttributes {
        request: Some(Request {
            meta: Some(Meta {
                update_id: "update".to_owned(),
                ..Default::default()
            }),
            request_id: "request".to_owned(),
            completion_callbacks: vec![Callback::default()],
            ..Default::default()
        }),
        ..Default::default()
    };
    builder.record(admitted.clone());
    builder.record(admitted);

    let flushed = builder.flush_buffer_to_current_batch();
    assert_eq!(
        flushed.request_to_event,
        BTreeMap::from([("signal".to_owned(), 100)])
    );
    let event_type = EventType::WorkflowExecutionUpdateAdmitted as i32;
    let mirror = |buffered_event_index| CallbackMirrorEventKey {
        request_id: "request".to_owned(),
        event_type,
        buffered_event_index,
    };
    assert_eq!(
        flushed.callback_mirrors,
        BTreeMap::from([(mirror(2), 101), (mirror(3), 102)])
    );
    let key = UpdateCallbackRequestKey {
        update_id: "update".to_owned(),
        request_id: "request".to_owned(),
        event_type,
    };
    assert_eq!(flushed.update_callbacks, BTreeMap::from([(key, 101)]));
}

#[test]
fn buffers_are_dropped_after_workflow_finish() {
    let mut builder = builder();
    builder.record(signal(1));
    builder.record(history::WorkflowExecutionCompletedEventAttributes::default());
    let mutation = builder.finish(true).unwrap();
    assert_eq!(
        types(&mutation.db_events_batches[0]),
        [EventType::WorkflowExecutionCompleted]
    );
    assert_eq!(mutation.mem_buffer_batch, []);
    assert!(!mutation.db_clear_buffer);
}

#[test]
#[should_panic(expected = "after workflow finish")]
fn no_events_after_workflow_finish() {
    let mut builder = builder();
    builder.record(history::WorkflowExecutionCompletedEventAttributes::default());
    builder.record(marker(1));
}

#[test]
#[should_panic(expected = "not in mutable state")]
fn sealed_after_finish() {
    let mut builder = builder();
    builder.finish(true).unwrap();
    builder.record(marker(1));
}

#[test]
fn immutable_builder_keeps_events() {
    let event = HistoryEvent {
        event_id: 9,
        version: 3,
        task_id: 55,
        ..event_of_type(EventType::MarkerRecorded)
    };
    let event = Stored::new(event);
    let mut builder = HistoryBuilder::immutable(vec![vec![event.clone()]]).unwrap();
    assert_eq!(builder.next_event_id(), 10);
    assert_eq!(builder.version(), 3);
    let mutation = builder.finish(true).unwrap();
    assert_eq!(mutation.db_events_batches, [[event]]);
    assert!(HistoryBuilder::immutable(vec![vec![]]).is_err());

    let item = VersionHistoryItem {
        event_id: 20,
        version: 4,
    };
    let mut builder = HistoryBuilder::immutable_at(&item);
    assert_eq!(builder.next_event_id(), 21);
    assert_eq!(builder.finish(true), Ok(HistoryMutation::default()));
}

#[test]
fn batches_roll_over_at_the_size_limit() {
    let size = |attributes| builder().record(attributes).0.encoded_len();
    let limit = size(marker(500)) * 5 / 2;

    let mut split = builder_with(Vec::new(), limit);
    let batch_ids: Vec<_> = (0..5).map(|_| split.record(marker(500)).1).collect();
    assert_eq!(batch_ids, [100, 100, 102, 102, 104]);
    let mutation = split.finish(true).unwrap();
    let batches: Vec<_> = mutation.db_events_batches.iter().map(|b| ids(b)).collect();
    assert_eq!(batches, [vec![100, 101], vec![102, 103], vec![104]]);

    // A single event above the limit is stored in a batch of its own.
    let mut oversized = builder_with(Vec::new(), 10);
    assert_eq!(oversized.record(marker(500)).1, 100);
    assert_eq!(oversized.record(marker(500)).1, 101);

    // The first batch of a workflow is never split.
    let mut first = builder_with(Vec::new(), 10);
    first.next_event_id = FIRST_EVENT_ID;
    for _ in 0..3 {
        assert_eq!(first.record(marker(500)).1, FIRST_EVENT_ID);
    }

    let mut flushed = builder_with(Vec::new(), limit);
    for _ in 0..5 {
        flushed.record(signal(500));
    }
    flushed.flush_buffer_to_current_batch();
    let lengths: Vec<_> = flushed.mem_events_batches.iter().map(Vec::len).collect();
    assert_eq!(lengths, [2, 2]);
    assert_eq!(flushed.mem_latest_batch.len(), 1);
}

#[test]
fn activity_finish_events_are_found_everywhere() {
    let mut builder = builder_with(vec![buffered(activity_completed(1))], 0);
    builder.record(activity_started(3));
    builder.record(history::ActivityTaskCanceledEventAttributes {
        scheduled_event_id: 2,
        ..Default::default()
    });
    assert!(builder.has_activity_finish_event(1));
    assert!(builder.has_activity_finish_event(2));
    assert!(!builder.has_activity_finish_event(3));
    builder.flush_buffer_to_current_batch();
    assert!(builder.has_activity_finish_event(2));
    builder.flush_and_create_new_batch();
    assert!(builder.has_activity_finish_event(2));
}

#[test]
fn buffered_timer_fire_events_can_be_removed() {
    let mut builder = builder_with(vec![buffered(timer_fired("db"))], 0);
    builder.record(timer_fired("memory"));
    assert_eq!(builder.get_and_remove_timer_fire_event("other"), None);
    assert!(!builder.db_clear_buffer);
    for timer_id in ["db", "memory"] {
        let event = builder.get_and_remove_timer_fire_event(timer_id).unwrap();
        assert_eq!(event, buffered(timer_fired(timer_id)));
    }
    assert!(!builder.has_buffer_events());
    assert!(builder.finish(true).unwrap().db_clear_buffer);
}

#[test]
fn out_of_order_events_are_reported() {
    #[derive(Default)]
    struct Recorder(Mutex<Vec<EventType>>);
    impl Observer for Recorder {
        fn out_of_order_event(&self, completion: EventType) {
            self.0.lock().unwrap().push(completion);
        }
    }
    let recorder = Arc::new(Recorder::default());
    let mut builder = builder();
    builder.set_observer(recorder.clone());
    builder.record(activity_started(1));
    builder.record(activity_completed(1));
    builder.record(activity_completed(2));
    builder.record(activity_started(2));
    builder.flush_buffer_to_current_batch();
    assert_eq!(
        *recorder.0.lock().unwrap(),
        [EventType::ActivityTaskCompleted]
    );
}

#[test]
fn size_of_buffered_payloads() {
    let mut builder = builder();
    let (event, _) = builder.record(history::WorkflowExecutionSignaledEventAttributes {
        input: Some(Payloads::default()),
        ..signal(10)
    });
    assert_eq!(
        builder.size_in_bytes_of_buffered_events(),
        event.encoded_len()
    );
    builder.flush_buffer_to_current_batch();
    assert_eq!(builder.size_in_bytes_of_buffered_events(), 0);
}
