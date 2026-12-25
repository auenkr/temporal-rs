//! Tasks from outside, such as those of a dead letter queue (`addtasks/api_test.go`).

use temporal_proto::temporal::server::api::historyservice::v1::{
    AddTasksRequest, add_tasks_request::Task as Added,
};

use super::*;
use crate::error::Error;
use crate::handler::dlq::add_tasks;
use crate::tasks::serialization::serialize;

fn added(task: &Task) -> Added {
    Added {
        category_id: task.category().id,
        blob: Some(serialize(task).unwrap().into()),
    }
}

/// A request for the shard of the workflow of the tests.
fn request(tasks: Vec<Added>) -> AddTasksRequest {
    AddTasksRequest {
        shard_id: transfer_task().shard_id(4),
        tasks,
    }
}

#[tokio::test(start_paused = true)]
async fn adds_tasks_with_one_write_for_each_workflow() {
    let host = Host::new().await;
    let shard = host.shard().await;
    let target = transfer_task().shard_id(4);
    let mut other = transfer_task();
    other.workflow_key.workflow_id = (0..)
        .map(|i| format!("other-{i}"))
        .find(|id| {
            let mut task = transfer_task();
            task.workflow_key.workflow_id.clone_from(id);
            task.shard_id(4) == target
        })
        .unwrap();
    let tasks = [
        transfer_task(),
        other,
        timer_task(start_time()),
        transfer_task(),
    ];
    let input = request(tasks.iter().map(added).collect());
    add_tasks(shard.as_ref(), input).await.unwrap();

    let mut written: Vec<_> = host.engines.last().take();
    written.sort_by_key(|tasks| tasks.len());
    let counts: Vec<Vec<_>> = written
        .iter()
        .map(|tasks| tasks.values().map(Vec::len).collect())
        .collect();
    assert_eq!(counts, [vec![1], vec![2, 1]]);
    assert_eq!(host.store.keys(Category::TRANSFER).len(), 3);
    assert_eq!(host.store.keys(Category::TIMER).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn refuses_all_tasks_if_one_is_bad() {
    let host = Host::new().await;
    let shard = host.shard().await;
    let good = added(&transfer_task());
    let mut elsewhere = request(vec![good.clone()]);
    let task_shard = elsewhere.shard_id;
    elsewhere.shard_id += 1;
    let wrong_shard = format!(
        "Task is for wrong shard: index = 0, task shard = {task_shard}, request shard = {}",
        elsewhere.shard_id
    );
    let bad = |change: fn(&mut Added)| {
        let mut task = good.clone();
        change(&mut task);
        request(vec![good.clone(), task])
    };
    for (input, message) in [
        (request(Vec::new()), "No tasks in request"),
        (
            request(vec![good.clone(); 1001]),
            "Too many tasks in request: 1001 > 1000",
        ),
        (bad(|t| t.category_id = 99), "Invalid task category id: 99"),
        (bad(|t| t.blob = None), "Task blob is nil at index: 1"),
        (elsewhere, wrong_shard.as_str()),
    ] {
        let error = add_tasks(shard.as_ref(), input).await.unwrap_err();
        assert_eq!(error, Error::invalid_argument(message));
    }
    let garbage = bad(|t| t.blob.as_mut().unwrap().data = vec![0xff].into());
    let error = add_tasks(shard.as_ref(), garbage).await.unwrap_err();
    assert!(matches!(error, Error::Persistence(_)), "{error:?}");
    assert!(host.engines.last().take().is_empty());
}

#[tokio::test(start_paused = true)]
async fn returns_the_error_of_a_write() {
    let host = Host::new().await;
    let shard = host.shard().await;
    let error = resource_exhausted();
    host.store.plan("add_tasks", [Plan::Fail(error.clone())]);
    let input = request(vec![added(&transfer_task())]);
    let result = add_tasks(shard.as_ref(), input).await;
    assert_eq!(result, Err(error.into()));
}
