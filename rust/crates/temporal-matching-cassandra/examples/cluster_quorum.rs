//! Keep one Rust session open while the Go fixture removes and restores quorum.
use scylla::client::{execution_profile::ExecutionProfile, session_builder::SessionBuilder};
use scylla::statement::{Consistency, SerialConsistency};
use std::{
    io::{self, BufRead, Write},
    sync::Arc,
    time::Duration,
};
use temporal_matching_cassandra::cluster::CassandraCluster;
use temporal_persistence::{
    DataBlob, PersistenceError, store::ClusterMetadataStore, time, types::*,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let profile = ExecutionProfile::builder()
        .consistency(Consistency::LocalQuorum)
        .serial_consistency(Some(SerialConsistency::LocalSerial))
        .request_timeout(Some(Duration::from_secs(10)))
        .build();
    let session = SessionBuilder::new()
        .known_node(std::env::var("SEED")? + ":9042")
        .default_execution_profile_handle(profile.into_handle())
        .build()
        .await?;
    session.use_keyspace("matching_test", false).await?;
    let store = Arc::new(CassandraCluster::new(Arc::new(session)));
    let member = |port| UpsertClusterMembershipRequest {
        role: ServiceType::Matching,
        host_id: vec![42; 16],
        rpc_address: "127.0.0.1".parse().unwrap(),
        rpc_port: port,
        session_start: time::now(),
        record_expiry: Duration::from_secs(900),
    };
    let filter = |id| GetClusterMembersRequest {
        role_equals: ServiceType::Matching,
        host_id_equals: Some(vec![id; 16]),
        ..Default::default()
    };
    let save = |version| SaveClusterMetadataRequest {
        cluster_name: "rust".into(),
        cluster_metadata: DataBlob::proto3(vec![16, version as u8 + 1]),
        version,
    };
    let mut observed = None;
    for line in io::stdin().lock().lines() {
        let line = line?;
        match line.as_str() {
            "seed" => {
                assert!(store.save_cluster_metadata(&save(0)).await?);
                store.upsert_cluster_membership(&member(4201)).await?;
            }
            "pending" => {
                let m = member(4202);
                let s = save(1);
                let cas = store.save_cluster_metadata(&s);
                let upsert = store.upsert_cluster_membership(&m);
                tokio::pin!(cas, upsert);
                std::future::poll_fn(|cx| {
                    use std::future::Future;
                    assert!(cas.as_mut().poll(cx).is_pending());
                    assert!(upsert.as_mut().poll(cx).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
                println!("pending");
                io::stdout().flush()?;
                let (a, b) = tokio::join!(cas, upsert);
                eprintln!("Rust interrupted CAS={a:?} membership={b:?}");
                assert!(matches!(a, Err(PersistenceError::Unavailable(_))));
                assert!(matches!(b, Err(PersistenceError::Unavailable(_))));
                println!("interrupted");
                io::stdout().flush()?;
                continue;
            }
            "down" => {
                let a = store.get_cluster_metadata("rust").await;
                let b = store.get_cluster_members(&filter(42)).await;
                let c = store.save_cluster_metadata(&save(2)).await;
                let d = store.upsert_cluster_membership(&member(4299)).await;
                eprintln!("Rust down metadata={a:?} members={b:?} CAS={c:?} membership={d:?}");
                for err in [
                    a.unwrap_err(),
                    b.unwrap_err(),
                    c.unwrap_err(),
                    d.unwrap_err(),
                ] {
                    assert!(matches!(err, PersistenceError::Unavailable(_)));
                }
            }
            "before" | "snapshot" | "final" => {
                for (name, id) in [("go", 41), ("rust", 42)] {
                    let meta = store.get_cluster_metadata(name).await?;
                    assert_eq!(
                        meta.cluster_metadata,
                        DataBlob::proto3(vec![16, meta.version as u8])
                    );
                    let rows = store.get_cluster_members(&filter(id)).await?.active_members;
                    assert_eq!(rows.len(), 1);
                    let port = rows[0].rpc_port;
                    if name == "rust" && line == "snapshot" {
                        observed = Some((meta.version, port));
                    }
                    println!("{name} {} {port}", meta.version);
                }
            }
            "retry" => {
                let (version, port) = observed.take().expect("snapshot before retry");
                eprintln!(
                    "Rust retry CAS={} membership={}",
                    version == 1,
                    port == 4201
                );
                if version == 1 {
                    assert!(store.save_cluster_metadata(&save(1)).await?);
                }
                if port == 4201 {
                    store.upsert_cluster_membership(&member(4202)).await?;
                }
            }
            _ => panic!("unknown stage {line}"),
        }
        println!("{line}");
        io::stdout().flush()?;
    }
    Ok(())
}
