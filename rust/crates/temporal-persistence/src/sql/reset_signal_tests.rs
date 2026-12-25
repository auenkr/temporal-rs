use super::execution::SqlExecutionStore;
use super::{DbKind, connect};
use crate::blob::DataBlob;
use crate::error::PersistenceError;
use crate::store::ExecutionStore;
use crate::tasks::{Category, Key};
use crate::types::*;
use crate::wire::{WorkflowExecutionState, workflow_state};
use prost::Message;
use temporal_config::Sql;
use uuid::Uuid;

#[tokio::test]
async fn reset_signal_fences_both_records_and_rolls_back_tasks_and_nodes() {
    let id = || Uuid::new_v4().to_string();
    let cfg = Sql {
        plugin_name: "sqlite".into(),
        database_name: id(),
        connect_attributes: [("mode".into(), "memory".into())].into(),
        ..Sql::default()
    };
    let db = connect(DbKind::Main, &cfg).await.unwrap();
    db.exec("INSERT INTO shards (shard_id, range_id, data, data_encoding) VALUES (1, 10, X'00', 'Proto3')", vec![]).await.unwrap();
    let store = SqlExecutionStore::new(db.clone());
    let namespace_id = id();
    let snapshot = |state| {
        let run_id = id();
        WorkflowSnapshot {
            namespace_id: namespace_id.clone(),
            workflow_id: "reset".into(),
            execution_state: DataBlob::proto3(
                WorkflowExecutionState {
                    run_id: run_id.clone(),
                    state,
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
            run_id,
            execution_info: DataBlob::proto3([1]),
            db_record_version: 1,
            next_event_id: 6,
            ..Default::default()
        }
    };
    let winner = snapshot(workflow_state::RUNNING);
    let mut base = snapshot(workflow_state::COMPLETED);
    for (mode, run) in [
        (CreateWorkflowMode::BrandNew, &winner),
        (CreateWorkflowMode::BypassCurrent, &base),
    ] {
        store
            .create_workflow_execution(&CreateWorkflowExecutionRequest {
                shard_id: 1,
                range_id: 10,
                mode,
                previous_run_id: String::new(),
                previous_last_write_version: 0,
                archetype_id: workflow_archetype_id(),
                check_run_already_exists: false,
                new_workflow_snapshot: run.clone(),
                new_workflow_new_events: vec![],
            })
            .await
            .unwrap();
    }
    let node = |node_id| {
        let mut req = AppendHistoryNodesRequest {
            shard_id: 1,
            node: HistoryNode {
                node_id,
                transaction_id: 7,
                events: DataBlob::proto3([1]),
                ..Default::default()
            },
            ..Default::default()
        };
        req.branch_info.tree_id = id();
        req.branch_info.branch_id = id();
        req
    };
    base.db_record_version = 2;
    let mutation = WorkflowMutation {
        namespace_id: namespace_id.clone(),
        workflow_id: winner.workflow_id,
        run_id: winner.run_id,
        execution_state: winner.execution_state,
        execution_info: winner.execution_info,
        db_record_version: 2,
        next_event_id: 7,
        tasks: [(
            Category::REPLICATION,
            vec![HistoryTask {
                key: Key::immediate(42),
                blob: DataBlob::proto3([1]),
            }],
        )]
        .into(),
        ..Default::default()
    };
    let request = ConflictResolveWorkflowExecutionRequest {
        shard_id: 1,
        range_id: 10,
        mode: ConflictResolveWorkflowMode::BypassCurrent,
        archetype_id: workflow_archetype_id(),
        reset_workflow_snapshot: base,
        reset_workflow_new_events: vec![node(5)],
        new_workflow_snapshot: None,
        new_workflow_new_events: vec![],
        current_workflow_mutation: Some(mutation),
        current_workflow_new_events: vec![node(6)],
    };
    let mut stale = request.clone();
    stale.range_id -= 1;
    assert!(matches!(
        store.publish_reset_signal(&stale).await,
        Err(PersistenceError::ShardOwnershipLost { .. })
    ));
    for winner in [true, false] {
        let mut stale = request.clone();
        if winner {
            stale
                .current_workflow_mutation
                .as_mut()
                .unwrap()
                .db_record_version += 1;
        } else {
            stale.reset_workflow_snapshot.db_record_version += 1;
        }
        assert!(matches!(
            store.publish_reset_signal(&stale).await,
            Err(PersistenceError::WorkflowConditionFailed { .. })
        ));
    }
    let mut moved = request.clone();
    let other = snapshot(workflow_state::RUNNING);
    let target = moved.current_workflow_mutation.as_mut().unwrap();
    target.run_id = other.run_id;
    target.execution_state = other.execution_state;
    assert!(matches!(
        store.publish_reset_signal(&moved).await,
        Err(PersistenceError::CurrentWorkflowConditionFailed(_))
    ));
    let target = request.current_workflow_mutation.as_ref().unwrap();
    let key = WorkflowKeyRequest {
        shard_id: 1,
        namespace_id: target.namespace_id.clone(),
        workflow_id: target.workflow_id.clone(),
        run_id: String::new(),
        archetype_id: workflow_archetype_id(),
    };
    for committed in [false, true] {
        if committed {
            store.publish_reset_signal(&request).await.unwrap();
        }
        assert_eq!(
            store.get_current_execution(&key).await.unwrap().run_id,
            target.run_id
        );
        for (before, after, sql) in [
            (2, 4, "SELECT sum(db_record_version) FROM executions"),
            (0, 2, "SELECT count(*) FROM history_node"),
            (0, 1, "SELECT count(*) FROM replication_tasks"),
        ] {
            let value = db.query_one(sql, vec![]).await.unwrap().i64(0).unwrap();
            assert_eq!(
                value,
                if committed { after } else { before },
                "{sql} committed={committed}"
            );
        }
    }
}
