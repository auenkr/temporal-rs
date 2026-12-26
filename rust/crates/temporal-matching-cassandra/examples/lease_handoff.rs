use std::collections::BTreeMap;
use temporal_persistence::manager::task::{NewTask, UserDataUpdate};
use temporal_persistence::types::{
    CompleteTasksLessThanRequest, GetTasksRequest, ListTaskQueueUserDataEntriesRequest,
};
use temporal_proto::temporal::server::api::persistence::v1::{AllocatedTaskInfo, TaskInfo};

use temporal_matching_cassandra::{CassandraFactory, Schema};
use temporal_persistence::DataBlob;
use temporal_persistence::manager::{Calls, task::TaskManager};
use temporal_persistence::store::DataStoreFactory;
use temporal_persistence::types::{DeleteTaskQueueRequest, GetTaskQueueRequest};
use temporal_persistence::types::{ListNexusEndpointsRequest, NAMESPACE_REPLICATION_QUEUE_TYPE};
use temporal_persistence::{PersistenceError, time};
use temporal_proto::temporal::server::api::persistence::v1::TaskQueueInfo;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let namespace_id = std::env::args().nth(1).expect("namespace UUID");
    let dir = std::path::PathBuf::from(std::env::args().nth(2).expect("token directory"));
    let restart = std::env::args().nth(3).is_some();
    let session = temporal_matching_cassandra::connect(&temporal_config::Cassandra {
        hosts: "127.0.0.1".into(),
        keyspace: "matching_test".into(),
        ..Default::default()
    })
    .await?;
    let factory = CassandraFactory::new(session);
    let nexus = factory.new_nexus_endpoint_store()?;
    let mut endpoint = nexus.get_nexus_endpoint(&namespace_id).await?;
    if restart {
        nexus.delete_nexus_endpoint(2, &namespace_id).await?;
        assert!(matches!(
            nexus.get_nexus_endpoint(&namespace_id).await,
            Err(PersistenceError::NotFound(_))
        ));
    } else {
        assert_eq!(endpoint.data.data, b"go");
        let request = ListNexusEndpointsRequest {
            page_size: 10,
            ..Default::default()
        };
        let first = nexus.list_nexus_endpoints(&request).await?;
        assert_eq!(first.endpoints, [endpoint.clone()]);
        assert_eq!(first.table_version, 1);
        endpoint.data = DataBlob::proto3(b"rust".to_vec());
        nexus.create_or_update_nexus_endpoint(1, &endpoint).await?;
        assert_eq!(
            nexus.create_or_update_nexus_endpoint(2, &endpoint).await,
            Err(PersistenceError::nexus_endpoint_version_conflict())
        );
        assert_eq!(
            nexus.delete_nexus_endpoint(1, &namespace_id).await,
            Err(PersistenceError::nexus_table_version_conflict())
        );
        let queue = factory.new_queue(NAMESPACE_REPLICATION_QUEUE_TYPE)?;
        assert_eq!(queue.read_messages(-1, 10).await?[0].data, b"go");
        queue.enqueue_message(&endpoint.data).await?;
        let mut metadata = queue.get_ack_levels().await?;
        metadata.blob =
            DataBlob::from_row(br#"{"clusterAckLevels":{"west":"42"}}"#.to_vec(), "Json");
        queue.update_ack_level(&metadata).await?;
        assert!(matches!(
            queue.update_ack_level(&metadata).await,
            Err(PersistenceError::ConditionFailed(_))
        ));
        let (dead, _) = queue.read_messages_from_dlq(-1, 10, 10, &[]).await?;
        assert_eq!(dead[0].data, b"go");
        assert_eq!(queue.delete_unchanged_messages_from_dlq(&dead).await?, 1);
        assert_eq!(queue.enqueue_message_to_dlq(&endpoint.data).await?, 0);
        assert_eq!(queue.delete_unchanged_messages_from_dlq(&dead).await?, 0);
    }
    for (schema, initial) in [(Schema::Classic, 10), (Schema::Fair, 20)] {
        let store = match schema {
            Schema::Classic => factory.new_task_store()?,
            Schema::Fair => factory.new_fair_task_store()?,
        };
        let manager = TaskManager::new(store, Calls::default());
        let fair = schema == Schema::Fair;
        let pass = i64::from(fair);
        let path = dir.join(if fair { "tasks_v2" } else { "tasks" });
        let mut read = GetTasksRequest {
            namespace_id: namespace_id.clone(),
            task_queue: "go-normal".into(),
            task_type: 1,
            inclusive_min_pass: pass,
            inclusive_min_task_id: 0,
            exclusive_max_task_id: i64::MAX,
            subqueue: 2,
            page_size: 100,
            use_limit: false,
            next_page_token: vec![],
        };
        let get = GetTaskQueueRequest {
            namespace_id: namespace_id.clone(),
            task_queue: read.task_queue.clone(),
            task_type: 1,
        };
        let task = |task_id, subqueue| NewTask {
            task: AllocatedTaskInfo {
                task_id,
                task_pass: pass * 2,
                data: Some(TaskInfo {
                    workflow_id: "from-rust".into(),
                    ..Default::default()
                }),
            },
            subqueue,
        };
        if restart {
            let mut queue = manager.get_task_queue(&get).await?;
            assert_eq!(queue.range_id, initial + 2);
            queue.range_id -= 1;
            assert!(matches!(
                manager.create_tasks(&mut queue, &[task(6, 2)], false).await,
                Err(PersistenceError::ConditionFailed(_))
            ));
            let page = manager.get_tasks(&read).await?;
            assert_eq!(
                page.tasks
                    .iter()
                    .map(|item| item.task_id)
                    .collect::<Vec<_>>(),
                [3, 4, 5]
            );
            read.subqueue = 3;
            assert_eq!(manager.get_tasks(&read).await?.tasks[0].task_id, 7);
            continue;
        }
        if !fair {
            check_users(&manager, &namespace_id).await?;
        }
        read.page_size = 1;
        read.next_page_token = std::fs::read(&path)?;
        let page = manager.get_tasks(&read).await?;
        assert_eq!(page.tasks.len(), 1);
        assert_eq!(page.tasks[0].task_id, 2);
        assert_eq!(page.tasks[0].data.as_ref().unwrap().workflow_id, "from-go");
        assert!(!page.next_page_token.is_empty());
        std::fs::write(path, page.next_page_token)?;
        read.page_size = 100;
        read.next_page_token.clear();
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
        let mut queue = manager.get_task_queue(&get).await?;
        queue.range_id = initial;
        assert!(matches!(
            manager.create_tasks(&mut queue, &[task(6, 2)], true).await,
            Err(PersistenceError::ConditionFailed(_))
        ));
        queue.range_id += 1;
        assert!(
            manager
                .create_tasks(&mut queue, &[task(5, 2)], true)
                .await?
                .updated_metadata
        );
        queue.info.ack_level = 1000;
        let mut expiring = task(7, 3);
        let mut expiry = time::to_proto(time::now());
        expiry.seconds += 3600;
        expiring.task.data.as_mut().unwrap().expiry_time = Some(expiry);
        assert!(
            !manager
                .create_tasks(&mut queue, &[expiring], false)
                .await?
                .updated_metadata
        );
        let mut delete = CompleteTasksLessThanRequest {
            namespace_id: namespace_id.clone(),
            task_queue_name: read.task_queue.clone(),
            task_type: 1,
            exclusive_max_pass: pass,
            exclusive_max_task_id: 3,
            subqueue: 2,
            limit: 1,
            condition_range_id: initial,
        };
        let stale = manager.complete_tasks_less_than(&delete).await;
        if fair {
            assert!(matches!(stale, Err(PersistenceError::ConditionFailed(_))));
        } else {
            assert!(matches!(stale, Err(PersistenceError::Internal(_))));
        }
        assert_eq!(manager.get_tasks(&read).await?.tasks.len(), 5);
        if fair {
            read.use_limit = true;
            read.page_size = 2;
            assert_eq!(manager.get_tasks(&read).await?.tasks.len(), 2);
        }
        delete.condition_range_id = if fair { initial + 1 } else { 0 };
        assert_eq!(manager.complete_tasks_less_than(&delete).await?, -1);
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

async fn check_users(manager: &TaskManager, id: &str) -> Result<(), Box<dyn std::error::Error>> {
    let mut list = ListTaskQueueUserDataEntriesRequest {
        namespace_id: id.into(),
        page_size: 1,
        next_page_token: vec![],
    };
    let first = manager.list_task_queue_user_data_entries(&list).await?;
    assert_eq!(first.entries[0].0, "alpha");
    list.next_page_token = first.next_page_token;
    assert_eq!(
        manager
            .list_task_queue_user_data_entries(&list)
            .await?
            .entries[0]
            .0,
        "beta"
    );
    let user_data = manager.get_task_queue_user_data(id, "alpha").await?;
    assert_eq!(user_data.version, 1);
    let update = UserDataUpdate {
        user_data,
        build_ids_added: vec!["new".into()],
        build_ids_removed: vec!["old".into()],
    };
    let mut updates = BTreeMap::from([("alpha".to_owned(), update.clone())]);
    let (result, outcomes) = manager.update_task_queue_user_data(id, &updates).await;
    result?;
    assert!(outcomes["alpha"].applied);
    updates.insert("beta".into(), update);
    let (result, outcomes) = manager.update_task_queue_user_data(id, &updates).await;
    assert!(matches!(result, Err(PersistenceError::ConditionFailed(_))));
    assert!(outcomes["alpha"].conflicting);
    assert_eq!(outcomes["alpha"].conflict_version, Some(2));
    assert!(!outcomes["beta"].applied);
    assert_eq!(
        manager.get_task_queue_user_data(id, "beta").await?.version,
        1
    );
    assert_eq!(
        manager.get_task_queues_by_build_id(id, "old").await?,
        ["beta"]
    );
    assert_eq!(manager.count_task_queues_by_build_id(id, "new").await?, 1);
    Ok(())
}
