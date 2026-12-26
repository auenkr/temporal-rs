use std::sync::Arc;

use scylla::client::session_builder::SessionBuilder;
use temporal_matching_cassandra::{CassandraQueues, Schema};
use temporal_persistence::manager::{Calls, task::TaskManager};
use temporal_persistence::types::{DeleteTaskQueueRequest, GetTaskQueueRequest};
use temporal_persistence::{PersistenceError, time};
use temporal_proto::temporal::server::api::persistence::v1::TaskQueueInfo;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let namespace_id = std::env::args().nth(1).expect("namespace UUID");
    let session = SessionBuilder::new()
        .known_node("127.0.0.1:9042")
        .build()
        .await?;
    session.use_keyspace("matching_test", false).await?;
    let session = Arc::new(session);
    for (schema, initial) in [(Schema::Classic, 10), (Schema::Fair, 20)] {
        let store = Arc::new(CassandraQueues::new(session.clone(), schema));
        let manager = TaskManager::new(store, Calls::default());
        for name in ["go-normal", "go-sticky", "go-exclusive"] {
            let get = GetTaskQueueRequest {
                namespace_id: namespace_id.clone(),
                task_queue: name.into(),
                task_type: 1,
            };
            let mut queue = manager.get_task_queue(&get).await?;
            assert_eq!(queue.range_id, initial);
            assert_eq!(queue.info.name, name);
            assert_eq!(queue.info.ack_level, 37);
            assert!(matches!(
                manager.create_task_queue(initial, &queue.info).await,
                Err(PersistenceError::ConditionFailed(_))
            ));
            queue.info.ack_level = 83;
            manager
                .update_task_queue(initial + 1, &queue.info, initial)
                .await?;
            queue.info.ack_level = 99;
            assert!(matches!(
                manager
                    .update_task_queue(initial + 2, &queue.info, initial)
                    .await,
                Err(PersistenceError::ConditionFailed(_))
            ));
            let delete = DeleteTaskQueueRequest {
                namespace_id: namespace_id.clone(),
                task_queue: name.into(),
                task_type: 1,
                range_id: initial,
            };
            assert!(matches!(
                manager.delete_task_queue(&delete).await,
                Err(PersistenceError::ConditionFailed(_))
            ));
        }
        for name in ["rust-created", "rust-deleted"] {
            let info = TaskQueueInfo {
                namespace_id: namespace_id.clone(),
                name: name.into(),
                task_type: 2,
                kind: 1,
                ack_level: 123,
                last_update_time: Some(time::to_proto(time::now())),
                ..Default::default()
            };
            manager.create_task_queue(initial, &info.into()).await?;
        }
        let delete = DeleteTaskQueueRequest {
            namespace_id: namespace_id.clone(),
            task_queue: "rust-deleted".into(),
            task_type: 2,
            range_id: initial,
        };
        manager.delete_task_queue(&delete).await?;
        let get = GetTaskQueueRequest {
            namespace_id: namespace_id.clone(),
            task_queue: delete.task_queue,
            task_type: 2,
        };
        assert!(matches!(
            manager.get_task_queue(&get).await,
            Err(PersistenceError::NotFound(_))
        ));
    }
    Ok(())
}
