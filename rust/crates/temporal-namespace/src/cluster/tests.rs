//! The cases of `cluster/metadata_test.go`, and of the constructor and the refresh loop.

use std::collections::VecDeque;

use super::*;

type Page = Result<ClusterMetadataPage, ServiceError>;

/// Serves the pages one after the other. Fails when there are none left.
#[derive(Default)]
struct FakePersistence {
    pages: Mutex<VecDeque<Page>>,
    tokens: Mutex<Vec<Vec<u8>>>,
}

#[async_trait]
impl ClusterMetadataPersistence for FakePersistence {
    async fn list_cluster_metadata(&self, page_size: i32, page_token: Vec<u8>) -> Page {
        assert_eq!(page_size, 100);
        lock(&self.tokens).push(page_token);
        lock(&self.pages)
            .pop_front()
            .unwrap_or_else(|| Err(ServiceError::unavailable("no page")))
    }
}

fn info(initial_failover_version: i64) -> ClusterInformation {
    ClusterInformation {
        enabled: true,
        initial_failover_version,
        rpc_address: "host:7233".into(),
        shard_count: 1,
        version: 1,
        ..Default::default()
    }
}

fn record(name: &str, initial_failover_version: i64, version: i64) -> ClusterMetadataRecord {
    ClusterMetadataRecord {
        metadata: ClusterMetadata {
            cluster_name: name.into(),
            is_connection_enabled: true,
            initial_failover_version,
            history_shard_count: 1,
            cluster_address: "other:7233".into(),
            ..Default::default()
        },
        version,
    }
}

fn page(clusters: Vec<ClusterMetadataRecord>) -> Page {
    Ok(ClusterMetadataPage {
        clusters,
        next_page_token: Vec::new(),
    })
}

fn config() -> temporal_config::ClusterMetadata {
    temporal_config::ClusterMetadata {
        enable_global_namespace: true,
        failover_version_increment: 100,
        master_cluster_name: "first".into(),
        current_cluster_name: "first".into(),
        ..Default::default()
    }
}

/// Clusters `first`, `second` and `third` with the initial versions 1, 4 and 5.
fn metadata(pages: Vec<Page>) -> (Arc<Metadata>, Arc<FakePersistence>) {
    let clusters = [("first", 1), ("second", 4), ("third", 5)]
        .map(|(name, version)| (name.to_owned(), info(version)))
        .into();
    let persistence = Arc::new(FakePersistence {
        pages: Mutex::new(pages.into()),
        ..Default::default()
    });
    let metadata = Metadata::with_clusters(
        &config(),
        clusters,
        Some(persistence.clone()),
        Property::fixed(Duration::from_secs(1)),
    )
    .unwrap();
    (metadata, persistence)
}

/// Collects the changes that a callback gets.
fn record_changes(metadata: &Metadata) -> (ClusterCallbackId, Arc<Mutex<Vec<ClusterChanges>>>) {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let sink = calls.clone();
    let id = metadata.register_callback(move |changes| lock(&sink).push(changes.clone()));
    (id, calls)
}

#[test]
fn initialization() {
    let (metadata, _) = metadata(Vec::new());
    assert!(metadata.is_global_namespace_enabled());
    assert!(metadata.is_master_cluster());
    assert_eq!(metadata.master_cluster_name(), "first");
    assert_eq!(metadata.current_cluster_name(), "first");
    assert_eq!(metadata.failover_version_increment(), 100);
    assert_eq!(metadata.cluster_id(), 1);
}

#[test]
fn failover_versions() {
    let (metadata, _) = metadata(Vec::new());
    assert_eq!(metadata.next_failover_version("first", 102), 201);
    assert_eq!(metadata.next_failover_version("first", 101), 101);
    assert!(metadata.is_version_from_same_cluster(101, 1001));
    assert!(!metadata.is_version_from_same_cluster(101, 103));
}

#[test]
fn cluster_names() {
    let (metadata, _) = metadata(Vec::new());
    for (is_global, version, name) in [
        (true, 101, "first"),
        (true, 204, "second"),
        (true, 217, "unknown-cluster-17"),
        (true, 200, "unknown-cluster-100"),
        (true, 0, "unknown-cluster-0"),
        (false, 0, "first"),
    ] {
        assert_eq!(
            metadata.cluster_name_for_failover_version(is_global, version),
            name
        );
    }
    assert_eq!(
        metadata.cluster_name_for_cluster_id(4).as_deref(),
        Some("second")
    );
    assert_eq!(metadata.cluster_name_for_cluster_id(104), None);
}

#[test]
fn constructor_rejects_invalid_configuration() {
    let valid = temporal_config::ClusterMetadata {
        cluster_information: BTreeMap::from([(
            "first".to_owned(),
            temporal_config::ClusterInformation {
                enabled: true,
                initial_failover_version: 1,
                rpc_address: "host:7233".into(),
                ..Default::default()
            },
        )]),
        ..config()
    };
    let error = |change: fn(&mut temporal_config::ClusterMetadata)| {
        let mut config = valid.clone();
        change(&mut config);
        Metadata::new(&config, None, Property::fixed(Duration::from_secs(1)))
            .err()
            .map(|error| error.to_string())
    };
    assert_eq!(error(|_| {}), None);
    for (got, want) in [
        (
            error(|c| c.cluster_information.clear()),
            "Empty cluster information",
        ),
        (
            error(|c| c.master_cluster_name.clear()),
            "Master cluster name is empty",
        ),
        (
            error(|c| c.current_cluster_name.clear()),
            "Current cluster name is empty",
        ),
        (
            error(|c| c.failover_version_increment = 0),
            "Version increment <= 0 or > 2147483647",
        ),
        (
            error(|c| c.failover_version_increment = 1 << 31),
            "Version increment <= 0 or > 2147483647",
        ),
        (
            error(|c| c.current_cluster_name = "other".into()),
            "Current cluster is not specified in cluster info",
        ),
        (
            error(|c| c.master_cluster_name = "other".into()),
            "Master cluster is not specified in cluster info",
        ),
        (
            error(|c| {
                let first = c.cluster_information["first"].clone();
                c.cluster_information.insert("second".into(), first);
            }),
            r#"duplicate InitialFailoverVersion 1 for clusters "first" and "second""#,
        ),
    ] {
        assert_eq!(got.as_deref(), Some(want));
    }
}

#[test]
fn validates_cluster_information() {
    let valid = info(1);
    for (name, info, want) in [
        ("alpha", valid.clone(), None),
        (
            "alpha",
            ClusterInformation {
                enabled: false,
                rpc_address: String::new(),
                ..valid.clone()
            },
            None,
        ),
        ("", valid.clone(), Some("cluster name must not be empty")),
        (
            "alpha",
            info(0),
            Some(r#"cluster "alpha": InitialFailoverVersion must be > 0, got 0"#),
        ),
        (
            "alpha",
            info(-1),
            Some(r#"cluster "alpha": InitialFailoverVersion must be > 0, got -1"#),
        ),
        (
            "alpha",
            info(10),
            Some(
                r#"cluster "alpha": InitialFailoverVersion (10) must be < FailoverVersionIncrement (10)"#,
            ),
        ),
        (
            "alpha",
            info(11),
            Some(
                r#"cluster "alpha": InitialFailoverVersion (11) must be < FailoverVersionIncrement (10)"#,
            ),
        ),
        (
            "alpha",
            ClusterInformation {
                rpc_address: String::new(),
                ..valid
            },
            Some(r#"cluster "alpha": RPCAddress must not be empty when Enabled=true"#),
        ),
    ] {
        let error = validate_cluster_information(name, &info, 10).err();
        assert_eq!(error.map(|e| e.to_string()).as_deref(), want);
    }
}

#[test]
fn replication_needs_its_flag_only_if_separate() {
    let mut cluster = info(1);
    assert!(cluster.is_replication_enabled(false));
    assert!(!cluster.is_replication_enabled(true));
    cluster.replication_enabled = true;
    assert!(cluster.is_replication_enabled(true));
    cluster.enabled = false;
    assert!(!cluster.is_replication_enabled(false));
    assert!(!cluster.is_replication_enabled(true));
}

#[tokio::test]
async fn refresh_reports_new_updated_and_removed_clusters() {
    let mut third = record("third", 5, 2);
    third.metadata.tags = [("test".to_owned(), "test".to_owned())].into();
    let (metadata, _) = metadata(vec![page(vec![
        // Not newer than the cached one, so its different address is ignored.
        record("first", 1, 1),
        third.clone(),
        record("new", 2, 2),
    ])]);
    let (id, calls) = record_changes(&metadata);
    {
        let calls = lock(&calls);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].len(), 3);
        assert!(
            calls[0]
                .values()
                .all(|c| c.old.is_none() && c.new.is_some())
        );
    }

    metadata.refresh().await.unwrap();
    let want = ClusterChanges::from([
        (
            "new".to_owned(),
            ClusterChange {
                old: None,
                new: Some(record("new", 2, 2).into()),
            },
        ),
        (
            "second".to_owned(),
            ClusterChange {
                old: Some(info(4)),
                new: None,
            },
        ),
        (
            "third".to_owned(),
            ClusterChange {
                old: Some(info(5)),
                new: Some(third.clone().into()),
            },
        ),
    ]);
    assert_eq!(lock(&calls)[1], want);
    let clusters = metadata.all_cluster_info();
    assert_eq!(clusters.len(), 3);
    assert_eq!(clusters["first"], info(1));
    assert_eq!(clusters["third"], third.into());
    assert_eq!(metadata.cluster_name_for_cluster_id(4), None);
    assert_eq!(
        metadata.cluster_name_for_cluster_id(2).as_deref(),
        Some("new")
    );

    metadata.unregister_callback(id);
    assert!(lock(&metadata.callbacks).by_id.is_empty());
}

#[tokio::test]
async fn refresh_with_an_invalid_row_changes_nothing() {
    let (metadata, _) = metadata(vec![page(vec![
        record("first", 1, 1),
        record("second", 4, 1),
        record("third", 5, 1),
        record("bad", 0, 1),
    ])]);
    let (_, calls) = record_changes(&metadata);
    let before = metadata.all_cluster_info();
    assert_eq!(
        metadata.refresh().await.unwrap_err().to_string(),
        r#"rejecting cluster metadata refresh: cluster "bad": InitialFailoverVersion must be > 0, got 0"#
    );
    assert_eq!(metadata.all_cluster_info(), before);
    assert_eq!(lock(&calls).len(), 1);
}

#[tokio::test]
async fn loads_all_pages() {
    let (metadata, persistence) = metadata(vec![
        Ok(ClusterMetadataPage {
            clusters: vec![record("first", 1, 1)],
            next_page_token: vec![1],
        }),
        page(vec![record("new", 2, 2)]),
    ]);
    assert_eq!(metadata.load().await.unwrap().len(), 2);
    assert_eq!(*lock(&persistence.tokens), [vec![], vec![1]]);
}

#[tokio::test(start_paused = true)]
async fn refresh_loop_retries_after_half_the_interval() {
    let all = || {
        page(vec![
            record("first", 1, 1),
            record("second", 4, 1),
            record("third", 5, 1),
        ])
    };
    let (metadata, persistence) = metadata(vec![
        all(),
        Err(ServiceError::unavailable("down")),
        page(vec![record("first", 1, 1)]),
    ]);
    let wait = |ms| tokio::time::sleep(std::time::Duration::from_millis(ms));
    metadata.start().await.unwrap();
    assert_eq!(metadata.all_cluster_info().len(), 3);
    wait(1100).await;
    assert_eq!(lock(&persistence.tokens).len(), 2);
    assert_eq!(metadata.all_cluster_info().len(), 3);
    wait(500).await;
    assert_eq!(lock(&persistence.tokens).len(), 3);
    assert_eq!(metadata.all_cluster_info().len(), 1);
    metadata.stop();
    wait(5000).await;
    assert_eq!(lock(&persistence.tokens).len(), 3);
}

#[tokio::test]
async fn start_fails_if_the_database_does() {
    let (metadata, _) = metadata(Vec::new());
    assert!(metadata.start().await.is_err());
    assert!(lock(&metadata.refresher).is_none());
}

#[tokio::test(start_paused = true)]
async fn startup_counts_survive_failed_refresh_but_not_replacement() {
    let mut zero = record("first", 1, 2);
    zero.metadata.history_shard_count = 0;
    let mut replacement = zero.clone();
    replacement.version += 1;
    replacement.metadata.cluster_id = "replacement".into();
    let (metadata, _) = metadata(vec![
        page(vec![zero]),
        Err(ServiceError::unavailable("down")),
        page(vec![replacement]),
    ]);
    metadata.track_startup_shard_counts();
    metadata.start().await.unwrap();
    let count = || metadata.shard_count_with_startup_default("first", 4);
    assert_eq!(count(), Some(4));
    assert_eq!(metadata.all_cluster_info()["first"].shard_count, 0);
    assert!(metadata.refresh().await.is_err());
    assert_eq!(count(), Some(4));
    metadata.refresh().await.unwrap();
    assert_eq!(count(), Some(0));
    metadata.stop();
}

#[tokio::test]
async fn startup_counts_reject_partial_provider_results() {
    let (metadata, persistence) = metadata(vec![
        Ok(ClusterMetadataPage {
            clusters: vec![record("west", 2, 1)],
            next_page_token: vec![1],
        }),
        Err(ServiceError::unavailable("second page unavailable")),
    ]);
    metadata.track_startup_shard_counts();
    let error = metadata.start().await.unwrap_err();
    assert!(error.to_string().contains("second page unavailable"));
    assert_eq!(*lock(&persistence.tokens), [vec![], vec![1]]);
    assert_eq!(metadata.shard_count_with_startup_default("west", 4), None);
    assert!(lock(&metadata.refresher).is_none());
}
