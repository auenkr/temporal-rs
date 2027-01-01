//! Isolated activity worker for evals/s3heartbeat.
use std::{env, fs, sync::Arc};

use temporal_common::archival::{ArchiveRequest, decode_archive};
use temporal_config::{ARCHIVAL_ENABLED, ArchivalTarget, ArchiverProvider, S3Archiver, Sql};
use temporal_persistence::Stored;
use temporal_persistence::archival::{HistoryProgress, HistoryProvider};
use temporal_persistence::manager::history::AppendHistoryNodesRequest;
use temporal_persistence::manager::history_branch::new_history_branch;
use temporal_persistence::manager::{Calls, ExecutionManager, RetryPolicy};
use temporal_persistence::sql::SqlFactory;
use temporal_persistence::store::DataStoreFactory;
use temporal_proto::temporal::server::api::archiver::v1::HistoryBlob;
use temporal_rpc::client::{Connection, Target};
use temporal_worker::archival::ArchiveHeartbeat;
use temporal_workflow::{
    Registry,
    worker::{self, Frontend, WorkerConfig},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

fn setting(name: &str) -> String {
    env::var(name).unwrap()
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let endpoint = setting("S3_FIXTURE");
    assert!(endpoint.starts_with("http://127.0.0.1:"));
    let provider = HistoryProvider::register(&ArchivalTarget {
        state: ARCHIVAL_ENABLED.into(),
        provider: Some(ArchiverProvider {
            s3store: Some(S3Archiver {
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
    let cfg = Sql {
        plugin_name: "sqlite".into(),
        database_name: Uuid::new_v4().to_string(),
        connect_attributes: [("mode".into(), "memory".into())].into(),
        ..Default::default()
    };
    let factory = SqlFactory::new(&cfg, "test").await.unwrap();
    let manager = Arc::new(ExecutionManager::new(
        factory.new_execution_store().unwrap(),
        Calls::new(RetryPolicy::NEVER, None),
        Default::default(),
    ));
    let branch = new_history_branch(Uuid::new_v4().to_string(), None, Vec::new());
    let data = fs::read(format!("{}/source", setting("ARCHIVE_DIR"))).unwrap();
    let blob: HistoryBlob = decode_archive(&data).unwrap();
    for (index, batch) in blob.body.into_iter().enumerate() {
        let append = AppendHistoryNodesRequest {
            shard_id: 1,
            is_new_branch: index == 0,
            info: String::new(),
            branch_token: branch.clone(),
            events: batch.events.into_iter().map(Stored::new).collect(),
            prev_transaction_id: index as i64,
            transaction_id: index as i64 + 1,
        };
        manager.append_history_nodes(&append).await.unwrap();
    }
    let mut registry = Registry::new();
    registry.activity("ArchiveProbe", move |ctx, _| {
        let manager = manager.clone();
        let provider = provider.clone();
        let branch = branch.clone();
        async move {
            let progress = ArchiveHeartbeat(&ctx);
            assert_eq!(progress.load().is_some(), ctx.info.attempt == 2);
            let request = ArchiveRequest {
                namespace: "fixture",
                namespace_id: "ns",
                workflow_id: "wf",
                run_id: &ctx.info.task_queue,
                close_failover_version: 10,
                next_event_id: 4,
            };
            let uri = "s3://bucket/archive";
            provider
                .archive_with_progress(uri, &manager, &request, 1, branch, 1, Some(&progress))
                .await
                .unwrap();
            assert_eq!(ctx.info.attempt, 2);
            Ok(None)
        }
    });
    let address = setting("FRONTEND");
    assert!(address.starts_with("127.0.0.1:"));
    let connection = Connection::new(Target::Host(address), Default::default()).unwrap();
    let config = WorkerConfig::new(&setting("NS"), &setting("QUEUE"), "archive-rust");
    let stop = CancellationToken::new();
    worker::run(Frontend::new(connection), config, Arc::new(registry), stop)
        .await
        .unwrap();
}
