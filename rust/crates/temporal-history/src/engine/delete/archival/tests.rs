use std::{env, fs, path::PathBuf};

use temporal_common::archival::{HistoryRequest, read_history_page};
use temporal_config::{ARCHIVAL_ENABLED, ArchivalTarget, ArchiverProvider, FilestoreArchiver, Sql};
use temporal_persistence::Stored;
use temporal_persistence::manager::history::AppendHistoryNodesRequest;
use temporal_persistence::manager::history_branch::new_history_branch;
use temporal_persistence::manager::{Calls, RetryPolicy};
use temporal_persistence::sql::SqlFactory;
use temporal_persistence::store::DataStoreFactory;
use uuid::Uuid;

use super::*;

#[tokio::test]
#[ignore = "requires pinned Go history fixtures"]
async fn archive_task_guards() {
    let directory = PathBuf::from(env::var_os("ARCHIVE_DIR").unwrap());
    let key = WorkflowKey::new(
        "test-namespace-id",
        "workflow-id",
        "d2595cb3-3b21-4026-a3e8-17bc32fb2a2b",
    );
    let read = HistoryRequest {
        namespace_id: &key.namespace_id,
        workflow_id: &key.workflow_id,
        run_id: &key.run_id,
        close_failover_version: None,
        next_page_token: None,
        page_size: 10,
    };
    let batches = read_history_page(&directory, &read).unwrap().batches;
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
    }
    let target = ArchivalTarget {
        state: ARCHIVAL_ENABLED.into(),
        provider: Some(ArchiverProvider {
            filestore: Some(FilestoreArchiver {
                file_mode: "0600".into(),
                dir_mode: "0700".into(),
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let history = HistoryProvider::register(&target).unwrap();
    let provider = Some(&history);
    let output = directory.join("task");
    let plan = ArchivePlan {
        namespace: "fixture".into(),
        history_uri: Some(format!("file://{}", output.display())),
        visibility: None,
        deduplicate: false,
        branch,
        version: 10,
        next_event_id: 5,
        record_version: 7,
    };
    assert!(plan.write(None, None, &manager, 1, &key).await.is_err());
    fs::write(&output, b"blocked").unwrap();
    assert!(plan.write(provider, None, &manager, 1, &key).await.is_err());
    fs::remove_file(&output).unwrap();
    let mut partial = plan.clone();
    partial.visibility = Some(Default::default());
    let result = partial.write(provider, None, &manager, 1, &key).await;
    assert!(matches!(
        result,
        Err(Error::NotPorted("visibility archival"))
    ));
    assert_eq!(read_history_page(&output, &read).unwrap().batches, batches);
    for _ in 0..2 {
        plan.write(provider, None, &manager, 1, &key).await.unwrap();
        assert_eq!(fs::read_dir(&output).unwrap().count(), 1);
        assert_eq!(read_history_page(&output, &read).unwrap().batches, batches);
    }
    plan.revalidate(plan.clone()).unwrap();
    for change in 0..5 {
        let mut current = plan.clone();
        match change {
            0 => current.record_version += 1,
            1 => current.version += 1,
            2 => current.next_event_id += 1,
            3 => current.branch.push(1),
            _ => current.visibility = Some(Default::default()),
        }
        assert!(plan.revalidate(current).is_err());
    }
}
