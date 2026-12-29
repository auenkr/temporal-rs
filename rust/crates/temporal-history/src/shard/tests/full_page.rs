//! Exercise the engine's public page boundary over superseded physical writes.

use temporal_persistence::serialization::serialize_events;
use temporal_proto::temporal::api::history::v1::HistoryEvent;
use temporal_proto::temporal::api::workflowservice::v1 as frontend;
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
        let mut batch = rows.history[0].clone();
        rows.history.clear();
        let mut offset = 0;
        let mut previous = 0;
        for &(count, stale) in layout {
            let current = previous + stale + 1;
            let mut payload: Vec<_> = events[offset..offset + count].to_vec();
            for tx in (previous + 1..=current).rev() {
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
