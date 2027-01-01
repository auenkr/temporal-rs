use std::fs;
use temporal_config::Cassandra;
use temporal_matching_cassandra::{CassandraFactory, connect};
use temporal_persistence::{
    DataBlob, PersistenceError as E,
    serialization::{decode, encode},
    store::DataStoreFactory,
    tasks::{Category, Key},
    types::*,
};
use temporal_proto::temporal::server::api::persistence::v1::ReplicationTaskInfo;

fn blob(id: u8) -> DataBlob {
    DataBlob::proto3([8, id])
}
fn page(n: i32) -> PageRequest {
    PageRequest {
        page_size: n,
        next_page_token: vec![],
    }
}
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::path::PathBuf::from(std::env::args_os().nth(2).unwrap());
    let session = connect(&Cassandra {
        hosts: "127.0.0.1".into(),
        port: 9042,
        keyspace: "matching_test".into(),
        max_conns: 2,
        ..Default::default()
    })
    .await?;
    let factory = CassandraFactory::with_cluster(session, "alpha");
    let q = factory.new_queue_v2()?;
    let store = factory.new_execution_store()?;
    let east = GetReplicationTasksFromDlqRequest {
        source_cluster_name: "east".into(),
        request: GetHistoryTasksRequest {
            shard_id: 55,
            task_category: Category::REPLICATION,
            inclusive_min_task_key: Key::immediate(10),
            exclusive_max_task_key: Key::immediate(99),
            batch_size: 1,
            next_page_token: vec![],
        },
    };
    let west = GetReplicationTasksFromDlqRequest {
        source_cluster_name: "west".into(),
        ..east.clone()
    };
    match std::env::args().nth(1).unwrap().as_str() {
        "handoff" => {
            assert!(matches!(
                q.create_queue(1, "one").await,
                Err(E::QueueAlreadyExists(_))
            ));
            assert!(matches!(
                q.read_messages(2, "one", &page(1)).await,
                Err(E::NotFound(_))
            ));
            assert!(matches!(
                q.read_messages(1, "one", &page(0)).await,
                Err(E::InvalidPersistenceRequest(_))
            ));
            let mut p = page(1);
            p.next_page_token = fs::read(dir.join("list"))?;
            let next = q.list_queues(1, &p).await?;
            assert_eq!(next.queues.len(), 1);
            assert!(!next.next_page_token.is_empty());
            fs::write(dir.join("middle"), &next.queues[0].queue_name)?;
            fs::write(dir.join("list"), next.next_page_token)?;
            p.next_page_token = fs::read(dir.join("messages"))?;
            let next = q.read_messages(1, "one", &p).await?;
            assert_eq!(
                next.messages,
                vec![QueueV2Message {
                    id: 1,
                    data: blob(1)
                }]
            );
            fs::write(dir.join("messages"), next.next_page_token)?;
            assert_eq!(q.enqueue_message(1, "one", &blob(3)).await?, 3);
            assert_eq!(q.range_delete_messages(1, "one", 1).await?, Some(2));
            assert_eq!(q.range_delete_messages(1, "one", 1).await?, Some(0));
            assert_eq!(q.range_delete_messages(1, "two", 1).await?, Some(0));
            let mut req = east.clone();
            req.request.next_page_token = fs::read(dir.join("dlq"))?;
            let dlq = store.get_replication_tasks_from_dlq(&req).await?;
            assert_eq!(dlq.tasks.len(), 1);
            let task: ReplicationTaskInfo = decode(&dlq.tasks[0].blob)?;
            assert_eq!((task.task_id, task.workflow_id.as_str()), (11, "go"));
            fs::write(dir.join("dlq"), dlq.next_page_token)?;
            for source in ["east", "west"] {
                let put = PutReplicationTaskToDlqRequest {
                    shard_id: 55,
                    source_cluster_name: source.into(),
                    task_id: 13,
                    task_info: encode(&ReplicationTaskInfo {
                        task_id: 13,
                        workflow_id: "rust".into(),
                        ..Default::default()
                    }),
                };
                store.put_replication_task_to_dlq(&put).await?;
                store.put_replication_task_to_dlq(&put).await?;
            }
            store
                .range_delete_replication_task_from_dlq(&RangeDeleteReplicationTaskFromDlqRequest {
                    source_cluster_name: "east".into(),
                    request: RangeCompleteHistoryTasksRequest {
                        shard_id: 55,
                        task_category: Category::REPLICATION,
                        inclusive_min_task_key: Key::immediate(10),
                        exclusive_max_task_key: Key::immediate(12),
                        batch_size: 0,
                    },
                })
                .await?;
            assert_eq!(
                store.get_replication_tasks_from_dlq(&east).await?.tasks[0]
                    .key
                    .task_id,
                12
            );
        }
        "retry" => {
            assert!(store.is_replication_dlq_empty(&east).await?);
            let mut outside = west.clone();
            outside.request.exclusive_max_task_key = Key::immediate(11);
            assert!(
                store
                    .get_replication_tasks_from_dlq(&outside)
                    .await?
                    .tasks
                    .is_empty()
            );
            assert!(!store.is_replication_dlq_empty(&outside).await?);
            store
                .delete_replication_task_from_dlq(&DeleteReplicationTaskFromDlqRequest {
                    source_cluster_name: "west".into(),
                    request: CompleteHistoryTaskRequest {
                        shard_id: 55,
                        task_category: Category::REPLICATION,
                        task_key: Key::immediate(13),
                        best_effort: false,
                    },
                })
                .await?;
            assert!(store.is_replication_dlq_empty(&west).await?);
            q.create_queue(2, "one").await?;
            assert_eq!(q.enqueue_message(2, "one", &blob(0)).await?, 0);
            assert_eq!(
                q.read_messages(1, "one", &page(10)).await?.messages,
                vec![QueueV2Message {
                    id: 4,
                    data: blob(4)
                }]
            );
            assert_eq!(q.range_delete_messages(1, "one", 99).await?, Some(1));
            assert!(
                q.read_messages(1, "one", &page(10))
                    .await?
                    .messages
                    .is_empty()
            );
            assert_eq!(q.enqueue_message(1, "one", &blob(5)).await?, 5);
            let list = q.list_queues(1, &page(10)).await?;
            assert_eq!(list.queues.len(), 3);
            let one = list.queues.iter().find(|q| q.queue_name == "one").unwrap();
            assert_eq!((one.message_count, one.last_message_id), (1, 5));
        }
        _ => panic!("unexpected phase"),
    }
    Ok(())
}
