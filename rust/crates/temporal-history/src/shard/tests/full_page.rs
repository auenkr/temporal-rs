//! Exercise the engine's public page boundary over superseded physical writes.

use temporal_persistence::serialization::serialize_events;
use temporal_proto::temporal::api::history::v1::{History, HistoryEvent};
use temporal_proto::temporal::api::workflowservice::v1 as frontend;
use temporal_proto::temporal::server::api::adminservice::v1 as admin;
use temporal_proto::temporal::server::api::historyservice::v1 as api;

use super::workflow_tasks::{Run, activity};
use super::*;

// Each pair gives the number of events in the selected batch and the number
// of older versions of that same node immediately following it on disk.
async fn fixture(layout: &[(usize, i64)]) -> (Run, Vec<HistoryEvent>) {
    let mut run = Run::start(None).await;
    let (_, token) = run.poll().await;
    run.commands(&token, vec![activity(None)]).await.unwrap();
    let events = run.history().await;
    assert_eq!(events.len(), 5);
    {
        let mut rows = run.host.store.rows();
        // Reverse reads start at the transaction recorded in mutable state.
        let last_tx = rows.history.last().unwrap().node.transaction_id;
        let mut batch = rows.history[0].clone();
        rows.history.clear();
        let mut offset = 0;
        let mut previous = 0;
        for &(count, stale) in layout {
            let current = if offset + count == events.len() {
                last_tx
            } else {
                previous + stale + 1
            };
            assert!(current - stale > previous);
            let mut payload: Vec<_> = events[offset..offset + count].to_vec();
            for tx in (current - stale..=current).rev() {
                if tx < current {
                    payload[0].task_id = -tx;
                }
                let stored: Vec<_> = payload.iter().cloned().map(Stored::new).collect();
                batch.node = types::HistoryNode {
                    node_id: payload[0].event_id,
                    transaction_id: tx,
                    prev_transaction_id: previous,
                    events: serialize_events(&stored).unwrap(),
                };
                rows.history.push(batch.clone());
            }
            previous = current;
            offset += count;
        }
        assert_eq!(offset, events.len());
    }
    (run, events)
}

async fn assert_pages(layout: &[(usize, i64)], size: i32, lengths: &[usize]) {
    let (run, expected) = fixture(layout).await;
    let mut request = api::GetWorkflowExecutionHistoryRequest {
        namespace_id: LOCAL_NS.into(),
        request: Some(frontend::GetWorkflowExecutionHistoryRequest {
            execution: Some(run.execution.clone()),
            maximum_page_size: size,
            ..Default::default()
        }),
    };
    let mut offset = 0;
    for (index, &len) in lengths.iter().enumerate() {
        let page = Box::pin(run.api.get_workflow_execution_history(request.clone()))
            .await
            .unwrap();
        let events = page.history.unwrap().events;
        assert_eq!(events.len(), len, "page {index}, requested {size}");
        assert_eq!(events, expected[offset..offset + len]);
        offset += len;
        let next = page.response.unwrap().next_page_token;
        assert_eq!(next.is_empty(), index + 1 == lengths.len());
        let input = request.request.as_mut().unwrap();
        if !next.is_empty() {
            assert_ne!(next, input.next_page_token);
        }
        input.next_page_token = next;
    }
    assert_eq!(offset, expected.len());
}

#[tokio::test(start_paused = true)]
async fn skips_consecutive_superseded_pages() {
    assert_pages(&[(2, 2), (1, 1), (2, 0)], 1, &[2, 1, 2]).await;
}

#[tokio::test(start_paused = true)]
async fn stops_when_only_superseded_rows_remain() {
    assert_pages(&[(2, 0), (3, 2)], 1, &[2, 3, 0]).await;
}

#[tokio::test(start_paused = true)]
async fn fills_short_reads_without_splitting_batches() {
    // Physical pages [1, stale], [2, 3], [4, 5] yield two public pages.
    let layout = [(1, 1), (1, 0), (1, 0), (1, 0), (1, 0)];
    assert_pages(&layout, 2, &[3, 2]).await;
    assert_pages(&layout, 10, &[5]).await;
}

#[tokio::test(start_paused = true)]
async fn stops_at_exact_event_limit_and_returns_short_tail() {
    assert_pages(&[(2, 1), (1, 0), (1, 0), (1, 0)], 2, &[2, 2, 1]).await;
}

async fn reverse_pages(size: i32, lengths: &[usize]) {
    let (run, mut expected) = fixture(&[(2, 1), (1, 2), (2, 0)]).await;
    expected.reverse();
    let mut request = api::GetWorkflowExecutionHistoryReverseRequest {
        namespace_id: LOCAL_NS.into(),
        request: Some(frontend::GetWorkflowExecutionHistoryReverseRequest {
            execution: Some(run.execution.clone()),
            maximum_page_size: size,
            ..Default::default()
        }),
    };
    let mut offset = 0;
    for (index, &len) in lengths.iter().enumerate() {
        let response = Box::pin(
            run.api
                .get_workflow_execution_history_reverse(request.clone()),
        )
        .await
        .unwrap()
        .response
        .unwrap();
        assert_eq!(
            response.history.unwrap().events,
            expected[offset..offset + len]
        );
        offset += len;
        let input = request.request.as_mut().unwrap();
        assert_eq!(
            response.next_page_token.is_empty(),
            index + 1 == lengths.len()
        );
        assert_ne!(response.next_page_token, input.next_page_token);
        input.next_page_token = response.next_page_token;
    }
    assert_eq!(offset, expected.len());
}

#[tokio::test(start_paused = true)]
async fn reverse_skips_empty_reads_before_selected_transaction() {
    reverse_pages(1, &[2, 1, 2]).await;
}

#[tokio::test(start_paused = true)]
async fn reverse_fills_short_reads_through_first_event() {
    reverse_pages(2, &[2, 3]).await;
}

// Both admin APIs expose one physical read per call, including empty
// pages. Keep following the cursor even when there is no visible batch.
async fn raw_pages(v2: bool, size: i32, expected_ids: &[&[i64]]) {
    let (run, expected) = fixture(&[(2, 2), (1, 0), (2, 1)]).await;
    let mut token = Vec::<u8>::new();
    let mut events = Vec::new();
    for (index, &ids) in expected_ids.iter().enumerate() {
        let (nodes, batches, next) = if v2 {
            let request = api::GetWorkflowExecutionRawHistoryV2Request {
                namespace_id: LOCAL_NS.into(),
                request: Some(admin::GetWorkflowExecutionRawHistoryV2Request {
                    namespace_id: LOCAL_NS.into(),
                    execution: Some(run.execution.clone()),
                    end_event_id: 6,
                    maximum_page_size: size,
                    next_page_token: token.clone().into(),
                    ..Default::default()
                }),
            };
            let page = Box::pin(run.api.get_workflow_execution_raw_history_v2(request))
                .await
                .unwrap()
                .response
                .unwrap();
            (
                page.history_node_ids,
                page.history_batches,
                page.next_page_token.to_vec(),
            )
        } else {
            let request = api::GetWorkflowExecutionRawHistoryRequest {
                namespace_id: LOCAL_NS.into(),
                request: Some(admin::GetWorkflowExecutionRawHistoryRequest {
                    namespace_id: LOCAL_NS.into(),
                    execution: Some(run.execution.clone()),
                    end_event_id: 5,
                    maximum_page_size: size,
                    next_page_token: token.clone().into(),
                    ..Default::default()
                }),
            };
            let page = Box::pin(run.api.get_workflow_execution_raw_history(request))
                .await
                .unwrap()
                .response
                .unwrap();
            (
                page.history_node_ids,
                page.history_batches,
                page.next_page_token.to_vec(),
            )
        };
        assert_eq!(nodes, ids);
        assert_eq!(batches.len(), ids.len());
        for batch in batches {
            events.extend(History::decode(&batch.data[..]).unwrap().events);
        }
        assert_eq!(next.is_empty(), index + 1 == expected_ids.len());
        assert_ne!(next, token);
        token = next;
    }
    assert_eq!(events, expected);
}

#[tokio::test(start_paused = true)]
async fn raw_v1_preserves_filtered_storage_pages() {
    raw_pages(false, 1, &[&[1], &[], &[], &[3], &[4], &[]]).await;
    raw_pages(false, 2, &[&[1], &[3], &[4]]).await;
}

#[tokio::test(start_paused = true)]
async fn raw_v2_preserves_filtered_storage_pages() {
    raw_pages(true, 1, &[&[1], &[], &[], &[3], &[4], &[]]).await;
    raw_pages(true, 2, &[&[1], &[3], &[4]]).await;
}
