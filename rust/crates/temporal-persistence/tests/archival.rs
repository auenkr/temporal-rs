use std::{env, path::PathBuf};

use temporal_common::archival::{ArchiveRequest, HistoryRequest, read_history_page};
use temporal_common::error::ErrorKind;
use temporal_config::{ARCHIVAL_ENABLED, ArchivalTarget, ArchiverProvider, FilestoreArchiver, Sql};
use temporal_persistence::Stored;
use temporal_persistence::archival::{HistoryProvider, VisibilityProvider};
use temporal_persistence::manager::history::AppendHistoryNodesRequest;
use temporal_persistence::manager::history_branch::new_history_branch;
use temporal_persistence::manager::{Calls, ExecutionManager, RetryPolicy};
use temporal_persistence::sql::SqlFactory;
use temporal_persistence::store::DataStoreFactory;
use uuid::Uuid;

#[test]
fn disabled_provider_is_unimplemented() {
    let mut target = ArchivalTarget::default();
    for configured in [false, true] {
        if configured {
            target.provider = Some(ArchiverProvider {
                filestore: Some(FilestoreArchiver::default()),
                ..Default::default()
            });
        }
        let provider = HistoryProvider::register(&target).unwrap();
        let error = provider.resolve("file:///archive").unwrap_err();
        assert!(matches!(error.kind(), ErrorKind::Unimplemented));
        let provider = VisibilityProvider::register(&target).unwrap();
        let error = provider.resolve("file:///archive").unwrap_err();
        assert!(matches!(error.kind(), ErrorKind::Unimplemented));
    }
}

#[tokio::test]
#[ignore = "requires pinned Go filestore fixtures"]
async fn archive_sqlite_pages() {
    let directory = PathBuf::from(env::var_os("ARCHIVE_DIR").unwrap());
    let provider = HistoryProvider::register(&ArchivalTarget {
        state: ARCHIVAL_ENABLED.into(),
        provider: Some(ArchiverProvider {
            filestore: Some(FilestoreArchiver {
                file_mode: "0600".into(),
                dir_mode: "0700".into(),
            }),
            ..Default::default()
        }),
        ..Default::default()
    })
    .unwrap();
    assert!(provider.resolve("s3://bucket/path").is_err());
    assert!(provider.resolve("file://remote/path").is_err());
    let cfg = Sql {
        plugin_name: "sqlite".into(),
        database_name: Uuid::new_v4().to_string(),
        connect_attributes: [("mode".into(), "memory".into())].into(),
        ..Default::default()
    };
    let factory = SqlFactory::new(&cfg, "test").await.unwrap();
    let manager = ExecutionManager::new(
        factory.new_execution_store().unwrap(),
        Calls::new(RetryPolicy::NEVER, None),
        Default::default(),
    );
    let branch = new_history_branch(Uuid::new_v4().to_string(), None, Vec::new());
    let request = ArchiveRequest {
        namespace: "fixture",
        namespace_id: "ns",
        workflow_id: "workflow/雪",
        run_id: "run",
        close_failover_version: 10,
        next_event_id: 5,
    };
    let read = HistoryRequest {
        namespace_id: request.namespace_id,
        workflow_id: request.workflow_id,
        run_id: request.run_id,
        close_failover_version: None,
        next_page_token: None,
        page_size: 10,
    };
    let batches = read_history_page(&directory, &read).unwrap().batches;
    assert_eq!(batches.len(), 3);
    let output = directory.join("sqlite");
    let uri = format!("file://{}", output.display());
    for (index, batch) in batches.iter().enumerate() {
        let append = AppendHistoryNodesRequest {
            shard_id: 1,
            is_new_branch: index == 0,
            info: String::new(),
            branch_token: branch.clone(),
            events: batch.events.iter().cloned().map(Stored::new).collect(),
            prev_transaction_id: index as i64,
            transaction_id: index as i64 + 1,
        };
        manager.append_history_nodes(&append).await.unwrap();
        let result = provider
            .archive(&uri, &manager, &request, 1, branch.clone(), 1)
            .await;
        if index < 2 {
            let error = result.unwrap_err();
            assert!(matches!(error.kind(), ErrorKind::InvalidArgument));
            assert!(!output.exists());
        } else {
            result.unwrap();
        }
    }
    assert_eq!(read_history_page(&output, &read).unwrap().batches, batches);
    for name in ["parts", "edges"] {
        check_history_parts(&manager, &directory, name).await;
    }
}

#[tokio::test]
#[ignore = "requires loopback S3 fixture and pinned Go cursors"]
async fn mixed_s3_pages() {
    use std::fs;

    let root = PathBuf::from(env::var_os("ARCHIVE_DIR").unwrap());
    let endpoint = env::var("S3_FIXTURE").unwrap();
    assert!(endpoint.starts_with("http://127.0.0.1:"));
    let provider = VisibilityProvider::register(&ArchivalTarget {
        state: ARCHIVAL_ENABLED.into(),
        provider: Some(ArchiverProvider {
            s3store: Some(temporal_config::S3Archiver {
                endpoint: Some(endpoint),
                region: "us-east-1".into(),
                s3_force_path_style: true,
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    })
    .unwrap();
    let uri = "s3://bucket/archive";
    let data = fs::read(root.join("retry.json")).unwrap();
    let mut record: temporal_proto::temporal::server::api::archiver::v1::VisibilityRecord =
        temporal_common::archival::decode_archive(&data).unwrap();
    if env::var_os("S3_RACE").is_some() {
        for length in [42, 43] {
            record.run_id = format!("race-mixed-{length}");
            record.history_length = length;
            provider
                .archive_with_deduplication(uri, record.clone(), true)
                .await
                .unwrap();
            let signal = root.join(format!("{}.retry", record.run_id));
            tokio::time::timeout(std::time::Duration::from_secs(20), async {
                while !signal.exists() {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            provider
                .archive_with_deduplication(uri, record.clone(), true)
                .await
                .unwrap();
            fs::write(root.join(format!("{}.done", record.run_id)), b"done").unwrap();
        }
        return;
    }
    provider.archive(uri, record.clone()).await.unwrap();
    provider.archive(uri, record.clone()).await.unwrap();
    let puts = |run: &str| fs::read_to_string(root.join(format!("{run}.puts"))).unwrap();
    assert_eq!(puts("go-first"), "11");
    record.run_id = "hash-go".into();
    for (length, expected) in [(42, "5"), (43, "9")] {
        record.history_length = length;
        for _ in 0..2 {
            provider
                .archive_with_deduplication(uri, record.clone(), true)
                .await
                .unwrap();
            assert_eq!(puts("hash-go"), expected);
        }
    }
    record.history_length = 42;
    record.run_id = "hash-rust".into();
    let failed = provider
        .archive_with_deduplication(uri, record.clone(), true)
        .await;
    assert!(failed.is_err());
    assert_eq!(puts("hash-rust"), "3");
    record.run_id = "rust-first".into();
    let error = provider.archive(uri, record).await.unwrap_err();
    assert!(matches!(error.kind(), ErrorKind::Unavailable));

    let page = |query: &str, size, token| {
        provider.query(
            "s3://bucket/archive".into(),
            "ns".into(),
            size,
            token,
            query.into(),
        )
    };
    let saved = fs::read(root.join("all.go")).unwrap();
    let middle = page("", 2, saved).await.unwrap();
    assert_eq!(middle.records.len(), 2);
    assert_eq!(middle.records[0].run_id, "b");
    assert_eq!(middle.records[1].run_id, "c");
    fs::write(root.join("all.rust"), middle.next_page_token).unwrap();

    let query = "WorkflowType='sample' AND CloseTime='2023-11-15T0:00:00.999+02:00' AND SearchPrecision='Second'";
    let first = page(query, 1, Vec::new()).await.unwrap();
    assert_eq!(first.records.len(), 1);
    assert_eq!(first.records[0].run_id, "b");
    let saved = fs::read(root.join("second.go")).unwrap();
    assert_eq!(first.next_page_token, saved);
    fs::write(root.join("second.rust"), first.next_page_token).unwrap();
    let last = page(query, 1, saved).await.unwrap();
    assert_eq!(last.records.len(), 1);
    assert_eq!(last.records[0].run_id, "c");
    assert!(last.next_page_token.is_empty());
}

struct FileProgress(PathBuf);

impl temporal_persistence::archival::HistoryProgress for FileProgress {
    fn load(&self) -> Option<Vec<u8>> {
        std::fs::read(&self.0).ok()
    }

    fn record(&self, checkpoint: &[u8]) {
        std::fs::write(&self.0, checkpoint).unwrap();
    }
}

async fn check_history_parts(manager: &ExecutionManager, root: &std::path::Path, name: &str) {
    use std::fs;
    use temporal_proto::temporal::server::api::archiver::v1::HistoryBlob;

    let endpoint = env::var("S3_FIXTURE").unwrap();
    assert!(endpoint.starts_with("http://127.0.0.1:"));
    let provider = HistoryProvider::register(&ArchivalTarget {
        state: ARCHIVAL_ENABLED.into(),
        provider: Some(ArchiverProvider {
            s3store: Some(temporal_config::S3Archiver {
                endpoint: Some(endpoint),
                region: "us-east-1".into(),
                s3_force_path_style: true,
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    })
    .unwrap();
    let data = fs::read(root.join(format!("{name}.json"))).unwrap();
    let blob: HistoryBlob = temporal_common::archival::decode_archive(&data).unwrap();
    let branch = new_history_branch(Uuid::new_v4().to_string(), None, Vec::new());
    for (index, batch) in blob.body.iter().enumerate() {
        let append = AppendHistoryNodesRequest {
            shard_id: 1,
            is_new_branch: index == 0,
            info: String::new(),
            branch_token: branch.clone(),
            events: batch.events.iter().cloned().map(Stored::new).collect(),
            prev_transaction_id: index as i64,
            transaction_id: index as i64 + 1,
        };
        manager.append_history_nodes(&append).await.unwrap();
    }
    let uri = "s3://bucket/archive";
    let token = fs::read(root.join(format!("{name}.go"))).unwrap();
    if name == "edges" {
        for run_id in ["shifted", "conflict"] {
            // A stale four-part heartbeat over just one shorter part.
            let progress = FileProgress(root.join(format!("{run_id}.progress")));
            fs::copy(root.join("edges.interrupted"), &progress.0).unwrap();
            let request = ArchiveRequest {
                namespace: "fixture",
                namespace_id: "ns",
                workflow_id: "parts/雪",
                run_id,
                close_failover_version: 10,
                next_event_id: blob.body.len() as i64 + 1,
            };
            let result = provider
                .archive_with_progress(
                    uri,
                    manager,
                    &request,
                    1,
                    branch.clone(),
                    2,
                    Some(&progress),
                )
                .await;
            if run_id == "conflict" {
                assert!(result.is_err());
                assert_eq!(fs::read(root.join("conflict.parts")).unwrap(), b"0");
                continue;
            }
            assert_eq!(result.unwrap(), blob.body.len());
            assert_eq!(fs::read(root.join("shifted.gets")).unwrap(), b"01");
            let read = HistoryRequest {
                namespace_id: request.namespace_id,
                workflow_id: request.workflow_id,
                run_id,
                close_failover_version: Some(10),
                next_page_token: None,
                page_size: 10,
            };
            let all = provider.read(uri.into(), read).await.unwrap();
            assert!(all.batches == blob.body);
            assert!(all.next_page_token.is_none());
        }
    }
    for writer in ["go", "rust"] {
        let run = format!("{writer}-{name}");
        let run_id = run.as_str();
        let request = ArchiveRequest {
            namespace: "fixture",
            namespace_id: "ns",
            workflow_id: "parts/雪",
            run_id,
            close_failover_version: 10,
            next_event_id: blob.body.len() as i64 + 1,
        };
        let progress = FileProgress(root.join(format!("{run}.progress")));
        if writer == "rust" {
            fs::write(&progress.0, br#"{"BatchIdx":1,"IteratorState":"!"}"#).unwrap();
        }
        let log = |kind| fs::read(root.join(format!("{run}.{kind}"))).unwrap_or_default();
        let heads = log("heads").len();
        let gets = log("gets").len();
        let result = provider
            .archive_with_progress(
                uri,
                manager,
                &request,
                1,
                branch.clone(),
                1,
                Some(&progress),
            )
            .await;
        let mut read = HistoryRequest {
            namespace_id: "ns",
            workflow_id: "parts/雪",
            run_id,
            close_failover_version: Some(10),
            next_page_token: None,
            page_size: 1,
        };
        if writer == "go" {
            assert_eq!(result.unwrap(), blob.body.len());
            let (prefix, suffix): (&[u8], &[u8]) = match name {
                "parts" => (b"0", b"12"),
                _ => (b"0123", b"4"),
            };
            assert_eq!(&log("heads")[heads..], suffix);
            assert_eq!(&log("gets")[gets..], prefix);
            let completed = fs::read(&progress.0).unwrap();
            let reads = provider
                .archive_with_progress(
                    uri,
                    manager,
                    &request,
                    1,
                    branch.clone(),
                    1,
                    Some(&progress),
                )
                .await
                .unwrap();
            assert_eq!(reads, blob.body.len());
            assert_eq!(fs::read(&progress.0).unwrap(), completed);
            assert_eq!(&log("heads")[heads..], suffix);
            assert_eq!(
                &log("gets")[gets + prefix.len()..],
                [prefix, suffix].concat()
            );
            read.next_page_token = Some(&token);
            read.page_size = blob.body.len() as i64 - 2;
            let tail = provider.read(uri.into(), read).await.unwrap();
            assert!(tail.batches == blob.body[2..]);
            assert!(tail.next_page_token.is_none());
        } else {
            assert!(matches!(result.unwrap_err().kind(), ErrorKind::Unavailable));
            assert_eq!(log("gets").len(), gets);
            let first = provider.read(uri.into(), read).await.unwrap();
            assert!(first.batches == blob.body[..2]);
            let cursor = first.next_page_token.unwrap();
            assert_eq!(cursor, token);
            fs::write(root.join(format!("{name}.rust")), cursor).unwrap();
        }
    }
}
