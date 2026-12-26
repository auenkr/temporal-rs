use scylla::client::session_builder::SessionBuilder;
use std::{sync::Arc, time::Duration};
use temporal_matching_cassandra::cluster::CassandraCluster;
use temporal_persistence::{
    PersistenceError,
    manager::{Calls, cluster_metadata::ClusterMetadataManager},
    store::ClusterMetadataStore,
    time,
    types::*,
};
use uuid::Uuid;
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let session = SessionBuilder::new()
        .known_node("127.0.0.1:9042")
        .build()
        .await?;
    session.use_keyspace("matching_test", false).await?;
    let store = Arc::new(CassandraCluster::new(Arc::new(session)));
    let manager = ClusterMetadataManager::new(store.clone(), Calls::default(), "alpha".into());
    let mut row = manager.get_current_cluster_metadata().await?;
    assert_eq!(row.version, 1);
    assert_eq!(row.metadata.history_shard_count, 16);
    let path = std::env::args().nth(1).unwrap();
    let page = manager
        .list_cluster_metadata(&PageRequest {
            page_size: 1,
            next_page_token: std::fs::read(&path)?,
        })
        .await?;
    assert_eq!(page.cluster_metadata[0].metadata.cluster_name, "beta");
    let first = store
        .list_cluster_metadata(&PageRequest {
            page_size: 1,
            ..Default::default()
        })
        .await?;
    assert_eq!(first.cluster_metadata.len(), 1);
    assert!(!first.next_page_token.is_empty());
    std::fs::write(path, first.next_page_token)?;
    row.metadata.cluster_address = "rust:7233".into();
    assert!(manager.save_cluster_metadata("alpha", &row).await?);
    let mut save = SaveClusterMetadataRequest {
        cluster_name: "alpha".into(),
        cluster_metadata: row.metadata.to_blob()?,
        version: 1,
    };
    for version in [1, 0] {
        save.version = version;
        assert!(matches!(
            store.save_cluster_metadata(&save).await,
            Err(PersistenceError::Unavailable(_))
        ));
    }
    row.metadata.cluster_name = "gamma".into();
    row.version = 0;
    assert!(manager.save_cluster_metadata("gamma", &row).await?);
    store.delete_cluster_metadata("remove").await?;
    assert!(matches!(
        store.get_cluster_metadata("remove").await,
        Err(PersistenceError::NotFound(_))
    ));
    let id = Uuid::parse_str("11111111-1111-4111-8111-111111111111")?
        .as_bytes()
        .to_vec();
    let mut filter = GetClusterMembersRequest {
        role_equals: ServiceType::Matching,
        host_id_equals: Some(id.clone()),
        rpc_address_equals: Some("127.0.0.1".parse()?),
        session_started_after: Some(time::epoch()),
        last_heartbeat_within: Some(Duration::from_secs(120)),
        ..Default::default()
    };
    let members = store.get_cluster_members(&filter).await?.active_members;
    assert_eq!(members.len(), 1);
    let go = &members[0];
    assert_eq!(go.rpc_port, 7235);
    assert!(go.record_expiry > time::now());
    filter.session_started_after = Some(go.session_start);
    assert!(
        store
            .get_cluster_members(&filter)
            .await?
            .active_members
            .is_empty()
    );
    for (host_id, port) in [(id, 7236), (vec![34; 16], 7237)] {
        store
            .upsert_cluster_membership(&UpsertClusterMembershipRequest {
                role: ServiceType::Matching,
                host_id,
                rpc_address: "::1".parse()?,
                rpc_port: port,
                session_start: go.session_start,
                record_expiry: Duration::from_secs(90),
            })
            .await?;
    }
    store.prune_cluster_membership().await?;
    let mut req = GetClusterMembersRequest {
        page_size: 1,
        ..Default::default()
    };
    let mut ports = vec![];
    for _ in 0..4 {
        let page = store.get_cluster_members(&req).await?;
        ports.extend(page.active_members.iter().map(|m| m.rpc_port));
        req.next_page_token = page.next_page_token;
        if req.next_page_token.is_empty() {
            break;
        }
    }
    ports.sort_unstable();
    assert_eq!(ports, [7236, 7237]);
    assert!(req.next_page_token.is_empty());
    Ok(())
}
