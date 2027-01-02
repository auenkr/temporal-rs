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
    let cfg = match std::env::var("RESET_FENCE_STORE").as_deref() {
        Ok(plugin @ ("postgres12" | "mysql8")) => {
            assert_eq!(std::env::var("GITHUB_ACTIONS").as_deref(), Ok("true"));
            let (port, user) = if plugin == "mysql8" {
                (33306, "root")
            } else {
                (5432, "temporal")
            };
            Sql {
                plugin_name: plugin.into(),
                database_name: "reset_fences".into(),
                connect_protocol: "tcp".into(),
                connect_addr: format!("127.0.0.1:{port}"),
                user: user.into(),
                password: "temporal".into(),
                ..Sql::default()
            }
        }
        Err(std::env::VarError::NotPresent) | Ok("sqlite") => Sql {
            plugin_name: "sqlite".into(),
            database_name: id(),
            connect_attributes: [("mode".into(), "memory".into())].into(),
            ..Sql::default()
        },
        _ => panic!("unexpected reset fence store"),
    };
    let db = connect(DbKind::Main, &cfg).await.unwrap();
    let store = SqlExecutionStore::new(db.clone());
    for (shard_id, fence) in [(1, "range"), (2, "winner"), (3, "base"), (4, "pointer")] {
        db.exec("INSERT INTO shards (shard_id, range_id, data, data_encoding) VALUES (?, 10, ?, 'Proto3')", vec![shard_id.into(), vec![0u8].into()]).await.unwrap();
        check_fence(&store, shard_id, fence).await;
        println!(
            "{} {fence}: stale rejected, both executions, pointer, history and tasks unchanged, retry committed once",
            cfg.plugin_name
        );
    }
}

async fn check_fence(store: &SqlExecutionStore, shard_id: i32, fence: &str) {
    let db = &store.db;
    let id = || Uuid::new_v4().to_string();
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
    let mut winner = snapshot(workflow_state::RUNNING);
    winner.tasks.insert(
        Category::REPLICATION,
        vec![HistoryTask {
            key: Key::immediate(41),
            blob: DataBlob::proto3([9]),
        }],
    );
    let mut base = snapshot(workflow_state::COMPLETED);
    for (mode, run) in [
        (CreateWorkflowMode::BrandNew, &winner),
        (CreateWorkflowMode::BypassCurrent, &base),
    ] {
        store
            .create_workflow_execution(&CreateWorkflowExecutionRequest {
                shard_id,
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
            shard_id,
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
    let prefix = node(1);
    store.append_history_nodes(&prefix).await.unwrap();
    base.db_record_version = 2;
    base.execution_info = DataBlob::proto3([3]);
    let mutation = WorkflowMutation {
        namespace_id: namespace_id.clone(),
        workflow_id: winner.workflow_id,
        run_id: winner.run_id,
        execution_state: winner.execution_state,
        execution_info: DataBlob::proto3([2]),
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
        shard_id,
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
    let target = request.current_workflow_mutation.as_ref().unwrap();
    let key = WorkflowKeyRequest {
        shard_id,
        namespace_id: target.namespace_id.clone(),
        workflow_id: target.workflow_id.clone(),
        run_id: target.run_id.clone(),
        archetype_id: workflow_archetype_id(),
    };
    let base_key = WorkflowKeyRequest {
        run_id: request.reset_workflow_snapshot.run_id.clone(),
        ..key.clone()
    };
    let mut retry = request.clone();
    let mut stale = request;
    match fence {
        "range" => {
            db.exec(
                "UPDATE shards SET range_id=11 WHERE shard_id=?",
                vec![shard_id.into()],
            )
            .await
            .unwrap();
            retry.range_id = 11;
        }
        "winner" | "base" => {
            let run = if fence == "winner" {
                retry
                    .current_workflow_mutation
                    .as_mut()
                    .unwrap()
                    .db_record_version = 3;
                &key.run_id
            } else {
                retry.reset_workflow_snapshot.db_record_version = 3;
                &base_key.run_id
            };
            let id = Uuid::parse_str(run).unwrap();
            assert_eq!(
                db.exec(
                    "UPDATE executions SET db_record_version=2 WHERE shard_id=? AND run_id=?",
                    vec![shard_id.into(), id.as_bytes().to_vec().into()]
                )
                .await
                .unwrap(),
                1
            );
        }
        "pointer" => {
            let other = snapshot(workflow_state::RUNNING);
            let target = stale.current_workflow_mutation.as_mut().unwrap();
            target.run_id = other.run_id;
            target.execution_state = other.execution_state;
        }
        _ => unreachable!(),
    }
    let before = store.get_current_execution(&key).await.unwrap();
    assert_eq!(before.run_id, key.run_id);
    let winner_before = store.get_workflow_execution(&key).await.unwrap();
    let base_before = store.get_workflow_execution(&base_key).await.unwrap();
    let rows = || async {
        let nodes = db.query("SELECT node_id, txn_id, prev_txn_id, tree_id, branch_id, data FROM history_node WHERE shard_id=? ORDER BY node_id", vec![shard_id.into()]).await.unwrap().into_iter().map(|r| (r.i64(0).unwrap(),r.i64(1).unwrap(),r.i64(2).unwrap(),r.bytes(3).unwrap(),r.bytes(4).unwrap(),r.bytes(5).unwrap())).collect::<Vec<_>>();
        let tasks = db
            .query(
                "SELECT task_id, data FROM replication_tasks WHERE shard_id=? ORDER BY task_id",
                vec![shard_id.into()],
            )
            .await
            .unwrap()
            .into_iter()
            .map(|r| (r.i64(0).unwrap(), r.bytes(1).unwrap()))
            .collect::<Vec<_>>();
        (nodes, tasks)
    };
    let original = rows().await;
    assert_eq!(original.0.len(), 1);
    assert_eq!(original.1, [(41, vec![9])]);
    let error = store.publish_reset_signal(&stale).await.unwrap_err();
    assert!(
        matches!(
            (fence, &error),
            ("range", PersistenceError::ShardOwnershipLost { .. })
                | (
                    "winner" | "base",
                    PersistenceError::WorkflowConditionFailed {
                        db_record_version: 2,
                        ..
                    }
                )
                | (
                    "pointer",
                    PersistenceError::CurrentWorkflowConditionFailed(_)
                )
        ),
        "{fence}: {error:?}"
    );
    assert_eq!(store.get_current_execution(&key).await.unwrap(), before);
    assert_eq!(
        store.get_workflow_execution(&key).await.unwrap(),
        winner_before
    );
    assert_eq!(
        store.get_workflow_execution(&base_key).await.unwrap(),
        base_before
    );
    assert_eq!(rows().await, original);
    store.publish_reset_signal(&retry).await.unwrap();
    assert_eq!(store.get_current_execution(&key).await.unwrap(), before);
    let winner_after = store.get_workflow_execution(&key).await.unwrap();
    let base_after = store.get_workflow_execution(&base_key).await.unwrap();
    assert_eq!(
        winner_after.db_record_version,
        winner_before.db_record_version + 1
    );
    assert_eq!(
        base_after.db_record_version,
        base_before.db_record_version + 1
    );
    assert_eq!(winner_after.state.next_event_id, 7);
    assert_eq!(base_after.state.next_event_id, 6);
    assert_eq!(winner_after.state.execution_info, DataBlob::proto3([2]));
    assert_eq!(base_after.state.execution_info, DataBlob::proto3([3]));
    let (nodes, tasks) = rows().await;
    assert_eq!(nodes[0], original.0[0]);
    assert_eq!(nodes.iter().map(|n| n.0).collect::<Vec<_>>(), [1, 5, 6]);
    assert_eq!(tasks, [(41, vec![9]), (42, vec![1])]);
}

#[tokio::test]
#[ignore = "requires disposable MySQL with the pinned Go schema"]
async fn mysql_continue_as_new_rollback() {
    assert_eq!(std::env::var("RESET_FENCE_STORE").as_deref(), Ok("mysql8"));
    let cfg = Sql {
        plugin_name: "mysql8".into(),
        database_name: "reset_fences".into(),
        connect_protocol: "tcp".into(),
        connect_addr: "127.0.0.1:33306".into(),
        user: "root".into(),
        password: "temporal".into(),
        ..Sql::default()
    };
    let db = connect(DbKind::Main, &cfg).await.unwrap();
    let store = SqlExecutionStore::new(db.clone());
    // Preserve each outcome on its own shard for the live Go comparison.
    for (shard_id, guarded, takeover, retry) in [
        (11, false, false, false),
        (12, true, false, true),
        (13, false, true, false),
        (14, true, true, false),
        (15, true, true, true),
        (16, false, true, true),
        (17, true, false, false),
        (31, false, false, false),
        (32, true, false, false),
        (33, false, false, false),
        (34, true, false, false),
    ] {
        db.exec("INSERT INTO shards (shard_id, range_id, data, data_encoding) VALUES (?, 10, ?, 'Proto3')", vec![shard_id.into(), vec![0u8].into()]).await.unwrap();
        check_continue(&store, shard_id, guarded, takeover, retry).await;
    }
    for shard in [51, 52] {
        db.exec("INSERT INTO shards (shard_id, range_id, data, data_encoding) VALUES (?, 10, ?, 'Proto3')", vec![shard.into(), vec![0u8].into()]).await.unwrap();
    }
    for round in 0..6 {
        for shard in [51, 52] {
            let seed = async |lane| {
                seed_continue(&store, shard, 10 + i64::from(round), 4 * round + lane + 1).await
            };
            let fixtures = [seed(0).await, seed(1).await, seed(2).await, seed(3).await];
            let [a, b, c, d] = fixtures;
            tokio::join!(
                load_writer(&store, shard, round, 0, a),
                load_writer(&store, shard, round, 1, b),
                load_writer(&store, shard, round, 2, c),
                load_writer(&store, shard, round, 3, d),
            );
        }
    }
    for shard in (62..=65).chain(72..=75) {
        lost_continue_response(&store, shard).await;
    }
    for shard in 80..=88 {
        creation_conflicts(&store, shard).await;
    }
}

async fn seed_continue(
    store: &SqlExecutionStore,
    shard_id: i32,
    range_id: i64,
    index: i32,
) -> (WorkflowKeyRequest, UpdateWorkflowExecutionRequest) {
    let (key, create, request) = continue_fixture(shard_id, range_id, index);
    store.create_workflow_execution(&create).await.unwrap();
    (key, request)
}

fn continue_fixture(
    shard_id: i32,
    range_id: i64,
    index: i32,
) -> (
    WorkflowKeyRequest,
    CreateWorkflowExecutionRequest,
    UpdateWorkflowExecutionRequest,
) {
    let id = |value| Uuid::from_u128(100 * index as u128 + value).to_string();
    let key = WorkflowKeyRequest {
        shard_id,
        namespace_id: Uuid::from_u128(1).to_string(),
        workflow_id: format!("continue-{index}"),
        run_id: id(2),
        archetype_id: workflow_archetype_id(),
    };
    let state = |run_id: &str, state| {
        DataBlob::proto3(
            WorkflowExecutionState {
                run_id: run_id.into(),
                state,
                ..Default::default()
            }
            .encode_to_vec(),
        )
    };
    let snapshot = |run_id: &str| WorkflowSnapshot {
        namespace_id: key.namespace_id.clone(),
        workflow_id: key.workflow_id.clone(),
        run_id: run_id.into(),
        execution_state: state(run_id, workflow_state::RUNNING),
        execution_info: DataBlob::proto3([1]),
        db_record_version: 1,
        next_event_id: 6,
        ..Default::default()
    };
    let create = CreateWorkflowExecutionRequest {
        shard_id,
        range_id,
        mode: CreateWorkflowMode::BrandNew,
        previous_run_id: String::new(),
        previous_last_write_version: 0,
        archetype_id: workflow_archetype_id(),
        check_run_already_exists: false,
        new_workflow_snapshot: snapshot(&key.run_id),
        new_workflow_new_events: vec![],
    };
    let node = |node_id| {
        let mut batch = AppendHistoryNodesRequest {
            shard_id,
            is_new_branch: node_id == 1,
            tree_info: Some(DataBlob::proto3([3])),
            node: HistoryNode {
                node_id,
                transaction_id: 7,
                events: DataBlob::proto3([node_id as u8]),
                ..Default::default()
            },
            ..Default::default()
        };
        batch.branch_info.tree_id = id(10 + node_id as u128);
        batch.branch_info.branch_id = id(20 + node_id as u128);
        batch
    };
    let successor = id(3);
    let request = UpdateWorkflowExecutionRequest {
        shard_id,
        range_id,
        mode: UpdateWorkflowMode::UpdateCurrent,
        archetype_id: workflow_archetype_id(),
        check_run_already_exists: false,
        update_workflow_mutation: WorkflowMutation {
            namespace_id: key.namespace_id.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
            execution_state: state(&key.run_id, workflow_state::COMPLETED),
            execution_info: DataBlob::proto3([2]),
            db_record_version: 2,
            next_event_id: 7,
            ..Default::default()
        },
        update_workflow_new_events: vec![node(6)],
        new_workflow_snapshot: Some(snapshot(&successor)),
        new_workflow_new_events: vec![node(1)],
    };
    (key, create, request)
}

async fn check_continue(
    store: &SqlExecutionStore,
    shard_id: i32,
    guarded: bool,
    takeover: bool,
    retry: bool,
) {
    let (key, mut request) = seed_continue(store, shard_id, 10, 0).await;
    let successor = request
        .new_workflow_snapshot
        .as_ref()
        .unwrap()
        .run_id
        .clone();
    if !takeover {
        request.update_workflow_mutation.db_record_version = 3;
    }
    let counts = || async {
        let mut counts = vec![];
        for table in ["executions", "history_node", "history_tree"] {
            let sql = format!("SELECT shard_id FROM {table} WHERE shard_id=?");
            counts.push(
                store
                    .db
                    .query(&sql, vec![shard_id.into()])
                    .await
                    .unwrap()
                    .len(),
            );
        }
        counts
    };
    let before = store.get_workflow_execution(&key).await.unwrap();
    if takeover {
        store
            .db
            .exec(
                "UPDATE shards SET range_id=11 WHERE shard_id=?",
                vec![shard_id.into()],
            )
            .await
            .unwrap();
    }
    let write = async |request: &UpdateWorkflowExecutionRequest| {
        if guarded {
            store
                .update_workflow_execution_guarded(request, &|| Ok(()))
                .await
        } else {
            store.update_workflow_execution(request).await
        }
    };
    if shard_id >= 31 {
        let dir = std::path::PathBuf::from(std::env::var_os("CONTINUE_GATE").unwrap());
        let gate = dir.join(shard_id.to_string());
        request.update_workflow_mutation.db_record_version = 2;
        COMMIT_GATE
            .scope(gate.clone(), write(&request))
            .await
            .unwrap();
        wait_for_gate(&gate.with_extension("taken")).await;
        assert_eq!(counts().await, [2, 2, 1]);
        assert_eq!(
            store.get_current_execution(&key).await.unwrap().run_id,
            successor
        );
        // Only the new owner may advance the successor.
        let next = request.new_workflow_snapshot.take().unwrap();
        request.update_workflow_new_events.clear();
        request.new_workflow_new_events.clear();
        request.update_workflow_mutation.run_id = next.run_id;
        request.update_workflow_mutation.execution_state = next.execution_state;
        assert!(matches!(
            write(&request).await,
            Err(PersistenceError::ShardOwnershipLost { .. })
        ));
        request.range_id = 11;
        write(&request).await.unwrap();
        std::fs::write(gate.with_extension("done"), []).unwrap();
        return;
    }
    let error = write(&request).await.unwrap_err();
    assert!(
        matches!(
            (takeover, &error),
            (true, PersistenceError::ShardOwnershipLost { .. })
                | (false, PersistenceError::WorkflowConditionFailed { .. })
        ),
        "{error:?}"
    );
    assert_eq!(
        store.get_current_execution(&key).await.unwrap().run_id,
        key.run_id
    );
    assert_eq!(store.get_workflow_execution(&key).await.unwrap(), before);
    assert_eq!(counts().await, if guarded { [1, 0, 0] } else { [1, 2, 1] });
    if retry {
        request.update_workflow_mutation.db_record_version = 2;
        if takeover {
            request.range_id = 11;
        }
        write(&request).await.unwrap();
        assert_eq!(counts().await, [2, 2, 1]);
        assert_eq!(
            store.get_current_execution(&key).await.unwrap().run_id,
            successor
        );
        assert_eq!(
            store
                .get_workflow_execution(&key)
                .await
                .unwrap()
                .db_record_version,
            2
        );
    }
}

tokio::task_local! {
    static COMMIT_GATE: std::path::PathBuf;
}

pub(super) async fn before_continue_commit() {
    if let Ok(gate) = COMMIT_GATE.try_with(Clone::clone) {
        std::fs::write(gate.with_extension("ready"), []).unwrap();
        wait_for_gate(&gate.with_extension("release")).await;
    }
}

async fn wait_for_gate(path: &std::path::Path) {
    use std::time::Duration;
    tokio::time::timeout(Duration::from_secs(90), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {}", path.display()));
}

// Two writers own the range lock, two replay the old range after takeover.
// Keep each outcome stable until the Go observer has read the shared tables.
async fn load_writer(
    store: &SqlExecutionStore,
    shard: i32,
    round: i32,
    lane: i32,
    (key, mut request): (WorkflowKeyRequest, UpdateWorkflowExecutionRequest),
) {
    let gate = std::path::PathBuf::from(std::env::var_os("CONTINUE_GATE").unwrap())
        .join((shard * 100 + round * 10 + lane).to_string());
    let signal = |phase: &str| std::fs::write(gate.with_extension(phase), []).unwrap();
    let write = async |req: &UpdateWorkflowExecutionRequest| {
        if shard == 52 {
            store
                .update_workflow_execution_guarded(req, &|| Ok(()))
                .await
        } else {
            store.update_workflow_execution(req).await
        }
    };
    if lane < 2 {
        COMMIT_GATE
            .scope(gate.clone(), write(&request))
            .await
            .unwrap();
    } else {
        signal("ready");
        wait_for_gate(&gate.with_extension("taken")).await;
        assert!(matches!(
            write(&request).await,
            Err(PersistenceError::ShardOwnershipLost { .. })
        ));
        assert_eq!(
            store.get_current_execution(&key).await.unwrap().run_id,
            key.run_id
        );
        signal("stale");
        wait_for_gate(&gate.with_extension("retry")).await;
        request.range_id += 1;
        write(&request).await.unwrap();
    }
    assert_eq!(
        store.get_current_execution(&key).await.unwrap().run_id,
        request.new_workflow_snapshot.unwrap().run_id
    );
    signal("done");
    wait_for_gate(&gate.with_extension("next")).await;
}

// Restrict fault injection to one update future. History transactions must
// acknowledge their commits normally, even on the ordinary append-first path.
tokio::task_local! {
    pub(super) static LOSE_CONTINUE_ACK: ();
    pub(super) static ABORT_UPDATE_COMMIT: ();
    pub(super) static ABORT_DELETE: ();
    pub(super) static LOSE_DELETE_ACK: ();
}

async fn lost_continue_response(store: &SqlExecutionStore, shard: i32) {
    let gate = std::path::PathBuf::from(std::env::var_os("CONTINUE_GATE").unwrap())
        .join(shard.to_string());
    wait_for_gate(&gate.with_extension("start")).await;
    let retry = shard % 10 <= 3;
    let (_, _, request) = continue_fixture(shard, if retry { 11 } else { 10 }, 0);
    let update = async {
        if shard % 2 == 0 {
            store.update_workflow_execution(&request).await
        } else {
            store
                .update_workflow_execution_guarded(&request, &|| Ok(()))
                .await
        }
    };
    if retry {
        let error = update.await.unwrap_err();
        let PersistenceError::CurrentWorkflowConditionFailed(conflict) = error else {
            panic!("unexpected replay result: {error:?}");
        };
        if shard >= 70 {
            assert_eq!(conflict.run_id, Uuid::from_u128(4).to_string());
            assert_eq!(
                conflict.first_execution_run_id,
                Uuid::from_u128(2).to_string()
            );
            assert_eq!(conflict.last_write_version, 19);
            assert_eq!(conflict.request_ids.len(), 2);
            let start = &conflict.request_ids["latest-start"];
            assert_eq!(
                start.event_type,
                crate::wire::EVENT_TYPE_WORKFLOW_EXECUTION_STARTED
            );
            assert_eq!(start.event_id, 1);
            assert_eq!(conflict.request_ids["attached"].event_id, 5);
        } else {
            assert_eq!(
                conflict.run_id,
                request.new_workflow_snapshot.unwrap().run_id
            );
        }
        assert_eq!(conflict.state, workflow_state::RUNNING);
    } else {
        let error = LOSE_CONTINUE_ACK.scope((), update).await.unwrap_err();
        assert!(matches!(
            error,
            PersistenceError::Unavailable(ref msg) if msg.contains("lost Continue-As-New reply")
        ));
    }
    std::fs::write(gate.with_extension("done"), []).unwrap();
}

async fn creation_conflicts(store: &SqlExecutionStore, shard: i32) {
    let gate = std::path::PathBuf::from(std::env::var_os("CONTINUE_GATE").unwrap())
        .join(shard.to_string());
    wait_for_gate(&gate.with_extension("start")).await;
    let (key, create, update) = continue_fixture(shard, 10, 0);
    let mut results = Vec::new();
    for mode in [
        CreateWorkflowMode::BrandNew,
        CreateWorkflowMode::UpdateCurrent,
        CreateWorkflowMode::BypassCurrent,
    ] {
        let mut request = create.clone();
        request.mode = mode;
        if mode == CreateWorkflowMode::BypassCurrent {
            request.new_workflow_snapshot.execution_state =
                update.update_workflow_mutation.execution_state.clone();
        } else {
            request.new_workflow_snapshot = update.new_workflow_snapshot.clone().unwrap();
        }
        if mode == CreateWorkflowMode::UpdateCurrent {
            request.previous_run_id = key.run_id.clone();
            request.previous_last_write_version = 91;
        }
        let error = store.create_workflow_execution(&request).await.unwrap_err();
        results.push(conflict_details(error));
    }
    std::fs::write(
        gate.with_extension("json"),
        serde_json::to_vec(&results).unwrap(),
    )
    .unwrap();
    std::fs::write(gate.with_extension("done"), []).unwrap();
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL with the pinned Go schema"]
async fn postgres_creation_conflicts() {
    assert_eq!(std::env::var("GITHUB_ACTIONS").as_deref(), Ok("true"));
    assert_eq!(
        std::env::var("RESET_FENCE_STORE").as_deref(),
        Ok("postgres12")
    );
    let cfg = Sql {
        plugin_name: "postgres12".into(),
        database_name: "reset_fences".into(),
        connect_protocol: "tcp".into(),
        connect_addr: "127.0.0.1:5432".into(),
        user: "temporal".into(),
        password: "temporal".into(),
        ..Sql::default()
    };
    let store = SqlExecutionStore::new(connect(DbKind::Main, &cfg).await.unwrap());
    let dir = std::path::PathBuf::from(std::env::var_os("CONTINUE_GATE").unwrap());
    std::fs::write(dir.join("postgres.ready"), []).unwrap();
    for shard in 80..=88 {
        creation_conflicts(&store, shard).await;
    }
}

fn conflict_details(error: PersistenceError) -> serde_json::Value {
    let PersistenceError::CurrentWorkflowConditionFailed(conflict) = error else {
        panic!("expected a current workflow conflict, got {error:?}");
    };
    let ids: serde_json::Map<_, _> = conflict
        .request_ids
        .iter()
        .map(|(key, info)| {
            let value =
                serde_json::json!([info.event_type, info.event_id, info.buffered_event_position]);
            (key.clone(), value)
        })
        .collect();
    serde_json::json!([
        conflict.msg,
        conflict.run_id,
        conflict.first_execution_run_id,
        conflict.state,
        conflict.status,
        conflict.last_write_version,
        conflict.start_time.unwrap().timestamp_micros(),
        ids
    ])
}

#[tokio::test]
#[ignore = "requires the disposable SQL schema and pinned Go writer"]
async fn sql_stale_writes() {
    let (store, dir) = disposable_store().await;
    stale_writes(&store, dir).await;
}

async fn disposable_store() -> (SqlExecutionStore, std::path::PathBuf) {
    assert_eq!(std::env::var("GITHUB_ACTIONS").as_deref(), Ok("true"));
    let plugin = std::env::var("RESET_FENCE_STORE").unwrap();
    let (port, user) = match plugin.as_str() {
        "postgres12" => (5432, "temporal"),
        "mysql8" => (33306, "root"),
        _ => panic!("unexpected SQL store"),
    };
    let cfg = Sql {
        plugin_name: plugin,
        database_name: "reset_fences".into(),
        connect_protocol: "tcp".into(),
        connect_addr: format!("127.0.0.1:{port}"),
        user: user.into(),
        password: "temporal".into(),
        ..Sql::default()
    };
    let store = SqlExecutionStore::new(connect(DbKind::Main, &cfg).await.unwrap());
    let dir = std::path::PathBuf::from(std::env::var_os("CONTINUE_GATE").unwrap());
    (store, dir)
}

async fn stale_writes(store: &SqlExecutionStore, dir: std::path::PathBuf) {
    std::fs::write(dir.join("stale.ready"), []).unwrap();
    for shard in 90..=98 {
        let gate = dir.join(shard.to_string());
        wait_for_gate(&gate.with_extension("start")).await;
        let state = |name: &str| {
            let bytes = std::fs::read(gate.with_extension(name)).unwrap();
            if shard >= 92 {
                DataBlob::new(bytes, crate::blob::EncodingType::Json)
            } else {
                DataBlob::proto3(bytes)
            }
        };
        if shard >= 94 {
            // SQL conflicts take status from the column, so check the blob separately.
            let blob = state("stored");
            let decoded = crate::serialization::workflow_execution_state(&blob);
            if shard == 98 {
                assert!(decoded.is_err());
            } else {
                let decoded = decoded.unwrap();
                assert_eq!(decoded.state, workflow_state::RUNNING);
                assert_eq!(decoded.status, temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus::ContinuedAsNew as i32);
                assert_eq!(decoded.create_request_id, "Running");
                assert_eq!(
                    decoded.request_ids["WorkflowExecutionSignaled"].event_id,
                    17
                );
            }
        }
        let (_, _, mut update) = continue_fixture(shard, 10, 0);
        update.update_workflow_new_events.clear();
        update.new_workflow_new_events.clear();
        let mut other = update.new_workflow_snapshot.take().unwrap();
        other.execution_state = state("other");
        let mut current = update.update_workflow_mutation.clone();
        current.execution_state = state("current");
        let mut stale = current.clone();
        stale.run_id.clone_from(&other.run_id);
        stale.execution_state = other.execution_state.clone();
        let mut reset = other.clone();
        reset.run_id.clone_from(&current.run_id);
        reset.execution_state = current.execution_state.clone();
        update.update_workflow_mutation = stale.clone();
        let mut results = Vec::new();
        let outcome = |error| {
            if shard == 98 {
                assert!(
                    matches!(error, PersistenceError::Unavailable(_)),
                    "{error:?}"
                );
                serde_json::json!("Unavailable")
            } else {
                conflict_details(error)
            }
        };
        for mode in [
            UpdateWorkflowMode::UpdateCurrent,
            UpdateWorkflowMode::BypassCurrent,
        ] {
            update.mode = mode;
            if mode == UpdateWorkflowMode::BypassCurrent {
                update.update_workflow_mutation = current.clone();
            }
            results.push(outcome(
                store.update_workflow_execution(&update).await.unwrap_err(),
            ));
        }
        // Without an explicit mutation the reset run must be current. With
        // one, its run ID takes precedence even when reset matches the pointer.
        use ConflictResolveWorkflowMode::{BypassCurrent, UpdateCurrent};
        for (mode, snapshot, mutation) in [
            (UpdateCurrent, other, None),
            (UpdateCurrent, reset.clone(), Some(stale)),
            (BypassCurrent, reset, None),
        ] {
            let request = ConflictResolveWorkflowExecutionRequest {
                shard_id: shard,
                range_id: 10,
                mode,
                archetype_id: workflow_archetype_id(),
                reset_workflow_snapshot: snapshot,
                reset_workflow_new_events: vec![],
                new_workflow_snapshot: None,
                new_workflow_new_events: vec![],
                current_workflow_mutation: mutation,
                current_workflow_new_events: vec![],
            };
            let error = store
                .conflict_resolve_workflow_execution(&request)
                .await
                .unwrap_err();
            results.push(outcome(error));
        }
        std::fs::write(
            gate.with_extension("json"),
            serde_json::to_vec(&results).unwrap(),
        )
        .unwrap();
        std::fs::write(gate.with_extension("done"), []).unwrap();
    }
}

#[tokio::test]
#[ignore = "requires disposable SQL fixtures and pinned Go"]
async fn sql_conflict_rollback() {
    let (store, dir) = disposable_store().await;
    let (_, _, fixture) = continue_fixture(100, 10, 0);
    let template = fixture.new_workflow_snapshot.unwrap();
    let snapshot = |id: u128, state| {
        let mut run = template.clone();
        run.run_id = Uuid::from_u128(id).to_string();
        run.execution_state = DataBlob::proto3(
            WorkflowExecutionState {
                run_id: run.run_id.clone(),
                state,
                ..Default::default()
            }
            .encode_to_vec(),
        );
        run
    };
    let task = |id: i64| {
        HistoryTasks::from([(
            Category::REPLICATION,
            vec![HistoryTask {
                key: Key::immediate(id),
                blob: DataBlob::proto3([id as u8]),
            }],
        )])
    };
    let mut base = snapshot(3, workflow_state::COMPLETED);
    base.db_record_version = 2;
    base.next_event_id = 8;
    base.signal_requested_ids.insert("after".into());
    base.tasks = task(41);
    std::fs::write(dir.join("rollback.ready"), []).unwrap();
    user_data_boundary(&store, &dir).await;
    metadata_boundaries(&store, &dir).await;
    for (step, version) in [i64::MIN, 0, 3, 2, 2, 2].into_iter().enumerate() {
        let gate = dir.join((100 + step).to_string());
        wait_for_gate(&gate.with_extension("start")).await;
        let mut current = fixture.update_workflow_mutation.clone();
        current.db_record_version = version;
        current.condition = 5;
        current.tasks = task(if step == 3 { 41 } else { 42 });
        let next = snapshot(if step == 4 { 4 } else { 5 }, workflow_state::RUNNING);
        let request = ConflictResolveWorkflowExecutionRequest {
            shard_id: 100,
            range_id: 10,
            mode: ConflictResolveWorkflowMode::UpdateCurrent,
            archetype_id: workflow_archetype_id(),
            reset_workflow_snapshot: base.clone(),
            reset_workflow_new_events: vec![],
            new_workflow_snapshot: Some(next),
            new_workflow_new_events: vec![],
            current_workflow_mutation: Some(current),
            current_workflow_new_events: vec![],
        };
        let result = store.conflict_resolve_workflow_execution(&request).await;
        let outcome = match result {
            Ok(()) if step == 5 => serde_json::json!("committed"),
            Err(PersistenceError::WorkflowConditionFailed {
                msg,
                next_event_id,
                db_record_version,
            }) => serde_json::json!([msg, next_event_id, db_record_version]),
            Err(PersistenceError::Unavailable(msg)) if step == 0 || step == 3 => {
                println!("rollback step {step}: {msg}");
                serde_json::json!("Unavailable")
            }
            other => panic!("unexpected rollback step {step}: {other:?}"),
        };
        std::fs::write(gate.with_extension("json"), outcome.to_string()).unwrap();
        std::fs::write(gate.with_extension("done"), []).unwrap();
    }
    for shard in [110, 120, 130, 140, 150, 160] {
        let (key, _, mut request) = continue_fixture(shard, 10, 0);
        if shard == 110 || shard == 140 {
            request.new_workflow_snapshot = None;
            request.new_workflow_new_events.clear();
        }
        for (step, version) in [i64::MIN, i64::MAX].into_iter().enumerate() {
            let gate = dir.join((shard + step as i32).to_string());
            wait_for_gate(&gate.with_extension("start")).await;
            request.update_workflow_mutation.db_record_version = if shard >= 140 {
                let stored = store
                    .get_workflow_execution(&key)
                    .await
                    .unwrap()
                    .db_record_version;
                assert_eq!(stored, i64::MAX);
                stored.wrapping_add(1)
            } else {
                version
            };
            let result = if shard == 130 || shard == 160 {
                store
                    .update_workflow_execution_guarded(&request, &|| Ok(()))
                    .await
            } else {
                store.update_workflow_execution(&request).await
            };
            if shard >= 140 || step == 0 {
                assert!(
                    matches!(result, Err(PersistenceError::Unavailable(_))),
                    "{result:?}"
                );
            } else {
                result.unwrap();
            }
            std::fs::write(gate.with_extension("done"), []).unwrap();
        }
    }
    for shard in [171, 172, 181, 182] {
        let gate = dir.join(shard.to_string());
        wait_for_gate(&gate.with_extension("start")).await;
        let retry = shard % 10 == 1;
        let (_, _, mut request) = continue_fixture(shard, if retry { 11 } else { 10 }, 0);
        if shard < 180 {
            request.new_workflow_snapshot = None;
            request.new_workflow_new_events.clear();
        }
        let mutation = &mut request.update_workflow_mutation;
        mutation
            .upsert_signal_requested_ids
            .insert("recovered".into());
        mutation.tasks = task(42);
        let update = store.update_workflow_execution(&request);
        if retry {
            update.await.unwrap();
        } else {
            let error = ABORT_UPDATE_COMMIT.scope((), update).await.unwrap_err();
            assert!(matches!(
                error,
                PersistenceError::Unavailable(ref msg) if msg.contains("injected mutable state commit failure")
            ));
        }
        std::fs::write(gate.with_extension("done"), []).unwrap();
    }
    for shard in [192, 193] {
        let gate = dir.join(shard.to_string());
        wait_for_gate(&gate.with_extension("start")).await;
        let retry = shard == 192;
        let (_, create, mut request) = continue_fixture(shard, if retry { 11 } else { 10 }, 0);
        request.new_workflow_snapshot = None;
        request.new_workflow_new_events.clear();
        let mutation = &mut request.update_workflow_mutation;
        mutation.execution_state = create.new_workflow_snapshot.execution_state;
        mutation
            .upsert_signal_requested_ids
            .insert("recovered".into());
        mutation.tasks = task(42);
        let update = store.update_workflow_execution(&request);
        if retry {
            let error = update.await.unwrap_err();
            let PersistenceError::WorkflowConditionFailed {
                msg,
                next_event_id,
                db_record_version,
            } = error
            else {
                panic!("unexpected lost reply replay: {error:?}");
            };
            let actual = serde_json::json!([msg, next_event_id, db_record_version]);
            std::fs::write(gate.with_extension("json"), actual.to_string()).unwrap();
        } else {
            let error = LOSE_CONTINUE_ACK.scope((), update).await.unwrap_err();
            assert!(matches!(
                error,
                PersistenceError::Unavailable(ref msg) if msg.contains("lost Continue-As-New reply")
            ));
        }
        std::fs::write(gate.with_extension("done"), []).unwrap();
    }
    let (mut key, _, fixture) = continue_fixture(201, 10, 0);
    let predecessor = key.run_id.clone();
    let successor = fixture.new_workflow_snapshot.unwrap().run_id;
    for step in 0..8 {
        let gate = dir.join((200 + step).to_string());
        wait_for_gate(&gate.with_extension("start")).await;
        key.run_id = if (1..=3).contains(&step) {
            predecessor.clone()
        } else {
            successor.clone()
        };
        key.archetype_id = workflow_archetype_id();
        match step {
            0 => {
                key.archetype_id = UNSPECIFIED_ARCHETYPE_ID;
                let error = store
                    .delete_current_workflow_execution(&key)
                    .await
                    .unwrap_err();
                assert_eq!(error.go_type_name(), "serviceerror.Internal");
                assert_eq!(error.to_string(), "ArchetypeID not specified");
            }
            1 | 4 | 5 => store.delete_current_workflow_execution(&key).await.unwrap(),
            _ => store.delete_workflow_execution(&key).await.unwrap(),
        }
        std::fs::write(gate.with_extension("done"), []).unwrap();
    }
    for shard in [211, 212, 221, 222] {
        let gate = dir.join(shard.to_string());
        wait_for_gate(&gate.with_extension("start")).await;
        let (key, _, _) = continue_fixture(shard, 10, 0);
        let delete = store.delete_workflow_execution(&key);
        if shard == 211 || shard == 221 {
            delete.await.unwrap();
        } else if shard == 222 {
            let error = LOSE_DELETE_ACK.scope((), delete).await.unwrap_err();
            assert_eq!(error.go_type_name(), "serviceerror.Unavailable");
            assert_eq!(
                error.to_string(),
                "DeleteWorkflowExecution: failed to commit transaction: lost execution delete reply"
            );
        } else {
            let error = ABORT_DELETE.scope((), delete).await.unwrap_err();
            assert_eq!(error.go_type_name(), "serviceerror.Unavailable");
            assert_eq!(
                error.to_string(),
                "DeleteWorkflowExecution: failed to execute DeleteFromExecutions: interrupted after execution delete"
            );
        }
        std::fs::write(gate.with_extension("done"), []).unwrap();
    }
    check_concrete_listing(store, &dir).await;
}

async fn check_concrete_listing(store: SqlExecutionStore, dir: &std::path::Path) {
    use crate::manager::{Calls, ExecutionManager, ExecutionOptions, RetryPolicy};
    use base64::{Engine, engine::general_purpose::STANDARD};
    use std::sync::Arc;

    let store = Arc::new(store);
    let manager = ExecutionManager::new(
        store.clone(),
        Calls::new(RetryPolicy::NEVER, None),
        ExecutionOptions::default(),
    );
    for index in 230..240 {
        let gate = dir.join(index.to_string());
        wait_for_gate(&gate.with_extension("start")).await;
        let input = std::fs::read(gate.with_extension("input")).unwrap();
        let (shard, page_size, token): (i32, i32, Option<String>) =
            serde_json::from_slice(&input).unwrap();
        let page = PageRequest {
            page_size,
            next_page_token: STANDARD.decode(token.unwrap_or_default()).unwrap(),
        };
        let direct = store
            .list_concrete_executions(shard, &page)
            .await
            .unwrap_err();
        let managed = manager
            .list_concrete_executions(shard, &page)
            .await
            .unwrap_err();
        assert_eq!(direct.go_type_name(), managed.go_type_name());
        assert_eq!(direct.to_string(), managed.to_string());
        let actual = serde_json::json!([direct.go_type_name(), direct.to_string()]);
        std::fs::write(gate.with_extension("json"), actual.to_string()).unwrap();
        std::fs::write(gate.with_extension("done"), []).unwrap();
    }
}

async fn user_data_boundary(store: &SqlExecutionStore, dir: &std::path::Path) {
    use super::user_data;
    let ns = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    wait_for_gate(&dir.join("241.start")).await;
    for (step, version) in [i64::MAX, i64::MAX, i64::MAX, i64::MIN]
        .into_iter()
        .enumerate()
    {
        let mut request = UpdateTaskQueueUserDataRequest {
            namespace_id: ns.into(),
            ..Default::default()
        };
        for (name, expected) in [("a-rust", 1), ("z-rust", version)] {
            request.updates.insert(
                name.into(),
                TaskQueueUserDataUpdate {
                    version: expected,
                    user_data: DataBlob::proto3([2]),
                    build_ids_added: vec!["new".into()],
                    build_ids_removed: vec!["old".into()],
                    ..Default::default()
                },
            );
        }
        if step >= 2 {
            request.updates.remove("a-rust");
        }
        if step == 3 {
            let update = request.updates.get_mut("z-rust").unwrap();
            update.build_ids_added = vec!["final".into()];
            update.build_ids_removed = vec!["new".into()];
            update.user_data = DataBlob::proto3([3]);
        }
        let result = user_data::update(&store.db, &mut request).await;
        let conflict = step == 0 || step == 2;
        if conflict {
            assert!(matches!(result, Err(PersistenceError::ConditionFailed(_))));
        } else {
            result.unwrap();
        }
        for (name, update) in request.updates {
            assert_eq!(update.applied, !conflict);
            assert_eq!(update.conflicting, conflict && name == "z-rust");
        }
        std::fs::write(dir.join(format!("{}.done", 241 + step)), []).unwrap();
        if step != 3 {
            wait_for_gate(&dir.join(format!("{}.start", 242 + step))).await;
        }
    }
}

async fn metadata_boundaries(store: &SqlExecutionStore, dir: &std::path::Path) {
    use super::cluster_metadata::SqlClusterMetadataStore;
    use super::namespace::SqlMetadataStore;
    use super::nexus::SqlNexusEndpointStore;
    use crate::store::{ClusterMetadataStore, MetadataStore, NexusEndpointStore};

    let namespaces = SqlMetadataStore::new(store.db.clone());
    let clusters = SqlClusterMetadataStore::new(store.db.clone());
    let endpoints = SqlNexusEndpointStore::new(store.db.clone());
    let id = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";
    for kind in 0..3 {
        for step in 0..5 {
            let gate = dir.join((250 + kind * 10 + step).to_string());
            wait_for_gate(&gate.with_extension("start")).await;
            let version = match step {
                0 if kind != 2 => i64::MAX - 1,
                0 | 1 => i64::MAX,
                2 | 3 => i64::MIN,
                _ => i64::MIN + 1,
            };
            let blob = DataBlob::proto3([20 + step as u8]);
            std::fs::write(gate.with_extension("ready"), []).unwrap();
            let result = match kind {
                0 => {
                    namespaces
                        .update_namespace(&UpdateNamespaceRequest {
                            id: id.into(),
                            name: "boundary".into(),
                            namespace: blob,
                            notification_version: version,
                            is_global: false,
                        })
                        .await
                }
                1 => clusters
                    .save_cluster_metadata(&SaveClusterMetadataRequest {
                        cluster_name: "boundary".into(),
                        cluster_metadata: blob,
                        version,
                    })
                    .await
                    .map(|saved| assert!(saved)),
                _ => {
                    endpoints
                        .create_or_update_nexus_endpoint(
                            version,
                            &NexusEndpoint {
                                id: id.into(),
                                version: if step == 0 { version - 1 } else { version },
                                data: blob,
                            },
                        )
                        .await
                }
            };
            let outcome = match result {
                Ok(()) => "ok",
                Err(PersistenceError::Unavailable(_)) => "stale",
                Err(e) => panic!("unexpected metadata error: {e}"),
            };
            std::fs::write(gate.with_extension(outcome), []).unwrap();
            std::fs::write(gate.with_extension("done"), []).unwrap();
        }
    }
}
