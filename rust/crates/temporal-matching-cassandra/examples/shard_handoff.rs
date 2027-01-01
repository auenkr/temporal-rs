use std::time::Duration;
use temporal_config::Cassandra;
use temporal_matching_cassandra::{CassandraFactory, connect};
use temporal_persistence::{
    DataBlob, PersistenceError,
    manager::{Calls, ShardManager},
    store::DataStoreFactory,
    types::GetOrCreateShardRequest,
};
use temporal_proto::temporal::server::api::persistence::v1::ShardInfo;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::path::PathBuf::from(std::env::args_os().nth(1).unwrap());
    let session = connect(&Cassandra {
        hosts: "127.0.0.1".into(),
        port: 9042,
        keyspace: "matching_test".into(),
        disable_initial_host_lookup: true,
        max_conns: 2,
        timeout: Duration::from_secs(10).into(),
        ..Default::default()
    })
    .await?;
    let factory = CassandraFactory::with_cluster(session, "alpha");
    assert!(matches!(
        factory.new_execution_store(),
        Err(PersistenceError::Unimplemented(_))
    ));
    assert!(matches!(
        factory.new_queue_v2(),
        Err(PersistenceError::Unimplemented(_))
    ));
    let store = factory.new_shard_store()?;
    assert_eq!(store.cluster_name(), "alpha");
    let manager = ShardManager::new(store.clone(), Calls::default());
    assert_eq!(manager.name(), "cassandra");
    assert!(matches!(
        store
            .get_or_create_shard(GetOrCreateShardRequest {
                shard_id: 42,
                create_shard_info: None,
            })
            .await,
        Err(PersistenceError::NotFound(_))
    ));
    assert!(matches!(
        manager.assert_shard_ownership(42, 0).await,
        Err(PersistenceError::ShardOwnershipLost { shard_id: 42, .. })
    ));
    let mut info = manager.get_or_create_shard(41, None).await?;
    assert_eq!((info.range_id, info.owner.as_str()), (7, "go"));
    assert_eq!(info.replication_dlq_ack_level["remote"], 88);
    manager.assert_shard_ownership(41, 7).await?;
    info.owner = "rust".into();
    info.range_id = 8;
    manager.update_shard(&mut info, 7).await?;
    info.range_id = 9;
    assert!(matches!(
        manager.update_shard(&mut info, 7).await,
        Err(PersistenceError::ShardOwnershipLost { shard_id: 41, .. })
    ));
    assert!(matches!(
        manager.assert_shard_ownership(41, 7).await,
        Err(PersistenceError::ShardOwnershipLost { shard_id: 41, .. })
    ));
    manager.assert_shard_ownership(41, 8).await?;
    let initial = ShardInfo {
        range_id: 11,
        owner: "rust".into(),
        ..Default::default()
    };
    manager.get_or_create_shard(42, Some(initial)).await?;
    // Force Go to insert after our miss and before our conditional insert.
    let winner = store
        .get_or_create_shard(GetOrCreateShardRequest {
            shard_id: 43,
            create_shard_info: Some(Box::new(move || {
                std::fs::write(dir.join("miss"), []).unwrap();
                let deadline = std::time::Instant::now() + Duration::from_secs(30);
                while !dir.join("created").exists() {
                    assert!(std::time::Instant::now() < deadline);
                    std::thread::sleep(Duration::from_millis(10));
                }
                Ok((99, DataBlob::proto3([1])))
            })),
        })
        .await?;
    let existing = manager.get_or_create_shard(43, None).await?;
    assert_eq!(winner, existing.to_blob()?);
    assert_eq!((existing.range_id, existing.owner.as_str()), (13, "go"));
    manager.assert_shard_ownership(43, 13).await?;
    Ok(())
}
