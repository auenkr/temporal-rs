use temporal_config::Cassandra;
use temporal_matching_cassandra::{CassandraFactory, connect};
use temporal_persistence::{
    DataBlob, PersistenceError as E,
    serialization::encode,
    store::DataStoreFactory,
    tasks::{Category, Key},
    types::*,
    wire::{HistoryBranch, WorkflowExecutionState},
};
use temporal_proto::temporal::server::api::persistence::v1::WorkflowExecutionInfo;

const NS: &str = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
const A: &str = "11111111-1111-4111-8111-111111111111";
const B: &str = "22222222-2222-4222-8222-222222222222";
const C: &str = "33333333-3333-4333-8333-333333333333";
const D: &str = "44444444-4444-4444-8444-444444444444";
const E_RUN: &str = "55555555-5555-4555-8555-555555555555";
fn split_node(n: u8) -> ChasmNode {
    ChasmNode {
        metadata: DataBlob::proto3(Vec::new()),
        data: Some(payload(n)),
        cassandra_blob: None,
    }
}
fn key(run: &str) -> WorkflowKeyRequest {
    WorkflowKeyRequest {
        shard_id: 51,
        namespace_id: NS.into(),
        workflow_id: "handoff".into(),
        run_id: run.into(),
        archetype_id: workflow_archetype_id(),
    }
}
fn state(run: &str, closed: bool) -> DataBlob {
    encode(&WorkflowExecutionState {
        run_id: run.into(),
        state: if closed { 3 } else { 2 },
        status: if closed { 2 } else { 1 },
        ..Default::default()
    })
}
fn info() -> DataBlob {
    encode(&WorkflowExecutionInfo {
        namespace_id: NS.into(),
        workflow_id: "handoff".into(),
        ..Default::default()
    })
}
fn payload(n: u8) -> DataBlob {
    DataBlob::proto3([8, n])
}
fn tasks(n: u8) -> HistoryTasks {
    HistoryTasks::from([(
        Category::TRANSFER,
        vec![HistoryTask {
            key: Key::immediate(n.into()),
            blob: payload(n),
        }],
    )])
}
fn branch(run: &str) -> HistoryBranch {
    HistoryBranch {
        tree_id: run.into(),
        branch_id: run.into(),
        ..Default::default()
    }
}
fn event(run: &str, n: u8) -> AppendHistoryNodesRequest {
    AppendHistoryNodesRequest {
        shard_id: 51,
        is_new_branch: n == 1,
        branch_info: branch(run),
        tree_info: Some(payload(1)),
        node: HistoryNode {
            node_id: n.into(),
            transaction_id: n.into(),
            prev_transaction_id: i64::from(n) - 1,
            events: payload(n),
        },
        ..Default::default()
    }
}
fn read(run: &str) -> ReadHistoryBranchRequest {
    ReadHistoryBranchRequest {
        shard_id: 51,
        branch_token: encode(&branch(run)).data,
        branch_id: run.into(),
        min_node_id: 1,
        max_node_id: 20,
        page_size: 10,
        ..Default::default()
    }
}
fn create(run: &str) -> CreateWorkflowExecutionRequest {
    CreateWorkflowExecutionRequest {
        shard_id: 51,
        range_id: 7,
        mode: CreateWorkflowMode::UpdateCurrent,
        previous_run_id: A.into(),
        previous_last_write_version: 5,
        archetype_id: workflow_archetype_id(),
        check_run_already_exists: true,
        new_workflow_snapshot: WorkflowSnapshot {
            namespace_id: NS.into(),
            workflow_id: "handoff".into(),
            run_id: run.into(),
            execution_info: info(),
            execution_state: state(run, false),
            db_record_version: 1,
            next_event_id: 2,
            last_write_version: 6,
            checksum: Some(payload(6)),
            tasks: tasks(4),
            ..Default::default()
        },
        new_workflow_new_events: vec![event(run, 1)],
    }
}
fn update(n: u8) -> UpdateWorkflowExecutionRequest {
    let mut m = WorkflowMutation {
        namespace_id: NS.into(),
        workflow_id: "handoff".into(),
        run_id: A.into(),
        execution_info: info(),
        execution_state: state(A, n == 3),
        db_record_version: n.into(),
        next_event_id: i64::from(n) + 1,
        last_write_version: 5,
        checksum: Some(payload(n)),
        tasks: tasks(n),
        ..Default::default()
    };
    if n == 2 {
        m.upsert_activity_infos.insert(10, payload(2));
        m.new_buffered_events = Some(payload(9));
    } else {
        m.delete_activity_infos.insert(10);
        m.clear_buffered_events = true;
    }
    UpdateWorkflowExecutionRequest {
        shard_id: 51,
        range_id: 7,
        mode: UpdateWorkflowMode::UpdateCurrent,
        archetype_id: workflow_archetype_id(),
        check_run_already_exists: false,
        update_workflow_mutation: m,
        update_workflow_new_events: vec![event(A, n)],
        new_workflow_snapshot: None,
        new_workflow_new_events: vec![],
    }
}
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let session = connect(&Cassandra {
        hosts: "127.0.0.1".into(),
        port: 9042,
        keyspace: "matching_test".into(),
        max_conns: 2,
        ..Default::default()
    })
    .await?;
    let store = CassandraFactory::with_cluster(session, "alpha").new_execution_store()?;
    let queue = GetHistoryTasksRequest {
        shard_id: 51,
        task_category: Category::TRANSFER,
        inclusive_min_task_key: Key::immediate(1),
        exclusive_max_task_key: Key::immediate(20),
        batch_size: 20,
        next_page_token: vec![],
    };
    let fire = temporal_persistence::time::Time::from_timestamp_millis(1700000000123).unwrap();
    let timer = Key::new(fire, 17);
    let timers = GetHistoryTasksRequest {
        task_category: Category::TIMER,
        inclusive_min_task_key: Key::MIN,
        exclusive_max_task_key: Key::MAX,
        ..queue.clone()
    };
    match std::env::args().nth(1).unwrap().as_str() {
        "replace" => {
            use temporal_persistence::manager::{Calls, ExecutionManager, ExecutionOptions};
            let manager =
                ExecutionManager::new(store.clone(), Calls::default(), ExecutionOptions::default());
            let go = manager.get_workflow_execution(&key(D)).await?;
            assert_eq!(go.state.chasm_nodes["go"].data, Some(payload(21)));
            let old = store.get_workflow_execution(&key(D)).await?;
            assert_eq!(old.state.timer_infos.len(), 1);
            assert_eq!(old.state.signal_requested_ids, vec![A.to_string()]);
            let mut snapshot = create(D).new_workflow_snapshot;
            snapshot.db_record_version = 3;
            snapshot.tasks = tasks(2);
            snapshot.chasm_nodes.insert("rust".into(), split_node(22));
            let mut req = SetWorkflowExecutionRequest {
                shard_id: 51,
                range_id: 6,
                archetype_id: workflow_archetype_id(),
                set_workflow_snapshot: snapshot,
            };
            assert!(matches!(
                store.set_workflow_execution(&req).await,
                Err(E::ShardOwnershipLost { .. })
            ));
            assert_eq!(store.get_workflow_execution(&key(D)).await?, old);
            req.range_id = 7;
            store.set_workflow_execution(&req).await?;
            assert!(matches!(
                store.set_workflow_execution(&req).await,
                Err(E::WorkflowConditionFailed { .. })
            ));
            let s = store.get_workflow_execution(&key(D)).await?.state;
            assert!(
                s.activity_infos.is_empty()
                    && s.child_execution_infos.is_empty()
                    && s.timer_infos.is_empty()
                    && s.request_cancel_infos.is_empty()
                    && s.signal_infos.is_empty()
                    && s.signal_requested_ids.is_empty()
            );
            assert_eq!(s.chasm_nodes.len(), 1);
            assert_eq!(
                manager
                    .get_workflow_execution(&key(D))
                    .await?
                    .state
                    .chasm_nodes["rust"]
                    .data,
                Some(payload(22))
            );
        }
        "resolve" => {
            let old = store.get_workflow_execution(&key(C)).await?;
            assert_eq!(old.db_record_version, 3);
            assert_eq!(old.state.chasm_nodes.len(), 1);
            let current = store.get_workflow_execution(&key(D)).await?;
            let mut reset = create(C).new_workflow_snapshot;
            reset.db_record_version = 4;
            reset.next_event_id = 4;
            reset.execution_state = state(C, true);
            reset.tasks = tasks(4);
            let mut req = ConflictResolveWorkflowExecutionRequest {
                shard_id: 51,
                range_id: 7,
                archetype_id: workflow_archetype_id(),
                mode: ConflictResolveWorkflowMode::BypassCurrent,
                reset_workflow_snapshot: reset,
                reset_workflow_new_events: vec![event(C, 3)],
                current_workflow_mutation: None,
                current_workflow_new_events: vec![],
                new_workflow_snapshot: None,
                new_workflow_new_events: vec![],
            };
            let mut bad = req.clone();
            bad.reset_workflow_snapshot.run_id = D.into();
            bad.reset_workflow_snapshot.execution_state = state(D, true);
            bad.reset_workflow_new_events.clear();
            assert!(matches!(
                store.conflict_resolve_workflow_execution(&bad).await,
                Err(E::CurrentWorkflowConditionFailed(_))
            ));
            store.conflict_resolve_workflow_execution(&req).await?;
            assert_eq!(store.get_current_execution(&key(C)).await?.run_id, D);
            let base = store.get_workflow_execution(&key(C)).await?;
            assert!(base.state.chasm_nodes.is_empty());
            req.mode = ConflictResolveWorkflowMode::UpdateCurrent;
            req.reset_workflow_snapshot.db_record_version = 5;
            req.reset_workflow_snapshot.tasks = tasks(5);
            req.reset_workflow_snapshot.next_event_id = 5;
            req.reset_workflow_new_events = vec![event(C, 4)];
            let mut m = WorkflowMutation {
                namespace_id: NS.into(),
                workflow_id: "handoff".into(),
                run_id: D.into(),
                execution_state: state(D, true),
                execution_info: info(),
                db_record_version: 5,
                next_event_id: 3,
                checksum: Some(payload(6)),
                tasks: tasks(6),
                ..Default::default()
            };
            m.delete_chasm_nodes.insert("rust".into());
            m.upsert_chasm_nodes
                .insert("changed".into(), split_node(23));
            req.current_workflow_mutation = Some(m);
            req.current_workflow_new_events = vec![event(D, 2)];
            let mut new = create(E_RUN).new_workflow_snapshot;
            new.tasks = tasks(7);
            req.new_workflow_snapshot = Some(new);
            req.new_workflow_new_events = vec![event(E_RUN, 1)];
            let result = store.conflict_resolve_workflow_execution(&req).await;
            assert!(
                matches!(
                    result,
                    Err(E::WorkflowConditionFailed {
                        db_record_version: 3,
                        ..
                    })
                ),
                "{result:?}"
            );
            assert_eq!(store.get_workflow_execution(&key(C)).await?, base);
            assert_eq!(store.get_workflow_execution(&key(D)).await?, current);
            assert!(matches!(
                store.get_workflow_execution(&key(E_RUN)).await,
                Err(E::NotFound(_))
            ));
            assert_eq!(store.get_current_execution(&key(C)).await?.run_id, D);
            assert_eq!(store.get_history_tasks(&queue).await?.tasks.len(), 4);
            for (id, n) in [(C, 4), (D, 2), (E_RUN, 1)] {
                assert_eq!(store.read_history_branch(&read(id)).await?.nodes.len(), n);
            }
            req.current_workflow_mutation
                .as_mut()
                .unwrap()
                .db_record_version = 4;
            store.conflict_resolve_workflow_execution(&req).await?;
            assert!(matches!(
                store.conflict_resolve_workflow_execution(&req).await,
                Err(E::CurrentWorkflowConditionFailed(_))
            ));
            assert_eq!(store.get_current_execution(&key(C)).await?.run_id, E_RUN);
        }
        "update" => {
            assert_eq!(store.get_current_execution(&key(A)).await?.run_id, A);
            let old = store.get_workflow_execution(&key(A)).await?;
            assert_eq!(old.db_record_version, 1);
            assert_eq!(old.state.execution_info, info());
            assert_eq!(old.state.timer_infos["go"], payload(1));
            assert_eq!(
                store.read_history_branch(&read(A)).await?.nodes[0].events,
                payload(1)
            );
            assert_eq!(
                store.get_history_tasks(&queue).await?.tasks[0].blob,
                payload(1)
            );
            let mut stale = update(2);
            stale.range_id = 6;
            let result = store.update_workflow_execution(&stale).await;
            assert!(
                matches!(result, Err(E::ShardOwnershipLost { .. })),
                "{result:?}"
            );
            assert_eq!(store.get_workflow_execution(&key(A)).await?, old);
            assert_eq!(store.read_history_branch(&read(A)).await?.nodes.len(), 2);
            assert_eq!(store.get_history_tasks(&queue).await?.tasks.len(), 1);
            store.update_workflow_execution(&update(2)).await?;
            let mut replay = update(2);
            replay.update_workflow_mutation.tasks = tasks(19);
            let result = store.update_workflow_execution(&replay).await;
            assert!(
                matches!(
                    result,
                    Err(E::WorkflowConditionFailed {
                        db_record_version: 2,
                        ..
                    })
                ),
                "{result:?}"
            );
            let s = store.get_workflow_execution(&key(A)).await?.state;
            assert_eq!(s.activity_infos[&10], payload(2));
            assert_eq!(s.buffered_events, vec![payload(9)]);
            assert_eq!(store.get_history_tasks(&queue).await?.tasks.len(), 2);
        }
        "reuse" => {
            store.update_workflow_execution(&update(3)).await?;
            let closed = store.get_workflow_execution(&key(A)).await?.state;
            assert!(closed.activity_infos.is_empty() && closed.buffered_events.is_empty());
            assert_eq!(
                store
                    .get_current_execution(&key(A))
                    .await?
                    .execution_state
                    .state,
                3
            );
            let mut req = create(B);
            req.previous_last_write_version = 4;
            assert!(matches!(
                store.create_workflow_execution(&req).await,
                Err(E::ConditionFailed(_))
            ));
            assert_eq!(store.get_current_execution(&key(A)).await?.run_id, A);
            assert!(matches!(
                store.get_workflow_execution(&key(B)).await,
                Err(E::NotFound(_))
            ));
            store.create_workflow_execution(&create(B)).await?;
            let duplicate = store.create_workflow_execution(&create(B)).await;
            assert!(
                matches!(duplicate, Err(E::WorkflowRunAlreadyExists { .. })),
                "{duplicate:?}"
            );
            store.delete_current_workflow_execution(&key(A)).await?;
            assert_eq!(store.get_current_execution(&key(B)).await?.run_id, B);
        }
        "cleanup" => {
            use temporal_persistence::manager::{Calls, ExecutionManager, ExecutionOptions};
            let manager =
                ExecutionManager::new(store.clone(), Calls::default(), ExecutionOptions::default());
            let response = manager.get_workflow_execution(&key(B)).await?;
            assert_eq!(response.state.execution_state.run_id, B);
            let b = store.get_workflow_execution(&key(B)).await?;
            assert_eq!(b.db_record_version, 2);
            assert_eq!(b.state.next_event_id, 3);
            assert_eq!(
                store
                    .get_current_execution(&key(B))
                    .await?
                    .execution_state
                    .state,
                3
            );
            assert_eq!(store.read_history_branch(&read(B)).await?.nodes.len(), 2);
            for run in [A, B] {
                store.delete_current_workflow_execution(&key(run)).await?;
                store.delete_workflow_execution(&key(run)).await?;
                store
                    .delete_history_branch(&DeleteHistoryBranchRequest {
                        shard_id: 51,
                        branch_token: vec![],
                        branch_info: branch(run),
                        branch_ranges: vec![DeleteHistoryBranchRange {
                            branch_id: run.into(),
                            begin_node_id: 1,
                        }],
                    })
                    .await?;
                assert!(
                    store
                        .read_history_branch(&read(run))
                        .await?
                        .nodes
                        .is_empty()
                );
                assert!(
                    store
                        .get_history_tree_containing_branch(51, &read(run).branch_token)
                        .await?
                        .is_empty()
                );
            }
            store
                .range_complete_history_tasks(&RangeCompleteHistoryTasksRequest {
                    shard_id: 51,
                    task_category: Category::TRANSFER,
                    inclusive_min_task_key: queue.inclusive_min_task_key,
                    exclusive_max_task_key: queue.exclusive_max_task_key,
                    batch_size: 0,
                })
                .await?;
            let mut fresh = create(C);
            fresh.mode = CreateWorkflowMode::BrandNew;
            fresh.new_workflow_snapshot.tasks.clear();
            store.create_workflow_execution(&fresh).await?;
            let mut continuation = update(2);
            let m = &mut continuation.update_workflow_mutation;
            m.run_id = C.into();
            m.execution_state = encode(&WorkflowExecutionState {
                run_id: C.into(),
                state: 3,
                status: 6,
                ..Default::default()
            });
            m.new_buffered_events = None;
            m.upsert_activity_infos.clear();
            m.tasks.clear();
            m.db_record_version = 3;
            continuation.update_workflow_new_events = vec![event(C, 2)];
            let mut successor = create(D);
            successor.new_workflow_snapshot.tasks = HistoryTasks::from([(
                Category::TIMER,
                vec![HistoryTask {
                    key: timer,
                    blob: payload(17),
                }],
            )]);
            continuation.new_workflow_snapshot = Some(successor.new_workflow_snapshot);
            continuation.new_workflow_new_events = successor.new_workflow_new_events;
            continuation.check_run_already_exists = true;
            let result = store.update_workflow_execution(&continuation).await;
            assert!(matches!(result, Err(E::WorkflowConditionFailed { .. })));
            assert_eq!(store.get_current_execution(&key(C)).await?.run_id, C);
            assert!(matches!(
                store.get_workflow_execution(&key(D)).await,
                Err(E::NotFound(_))
            ));
            assert!(store.get_history_tasks(&timers).await?.tasks.is_empty());
            continuation.update_workflow_mutation.db_record_version = 2;
            store.update_workflow_execution(&continuation).await?;
            store.delete_current_workflow_execution(&key(C)).await?;
            assert_eq!(store.get_current_execution(&key(C)).await?.run_id, D);
            let tasks = store.get_history_tasks(&timers).await?.tasks;
            assert_eq!(tasks.len(), 1);
            assert_eq!(tasks[0].key, timer);
            let mut page = read(C);
            page.page_size = 1;
            let first = store.read_history_branch(&page).await?;
            assert_eq!(first.nodes[0].node_id, 1);
            assert!(!first.next_page_token.is_empty());
            page.next_page_token = first.next_page_token;
            assert_eq!(store.read_history_branch(&page).await?.nodes[0].node_id, 2);
        }
        "finish" => {
            store
                .complete_history_task(&CompleteHistoryTaskRequest {
                    shard_id: 51,
                    task_category: Category::TIMER,
                    task_key: timer,
                    best_effort: false,
                })
                .await?;
            assert!(store.get_history_tasks(&timers).await?.tasks.is_empty());
            store
                .range_complete_history_tasks(&RangeCompleteHistoryTasksRequest {
                    shard_id: 51,
                    task_category: Category::TRANSFER,
                    inclusive_min_task_key: Key::immediate(1),
                    exclusive_max_task_key: Key::immediate(20),
                    batch_size: 0,
                })
                .await?;
            for run in [C, D, E_RUN] {
                store.delete_current_workflow_execution(&key(run)).await?;
                store.delete_workflow_execution(&key(run)).await?;
                store
                    .delete_history_branch(&DeleteHistoryBranchRequest {
                        shard_id: 51,
                        branch_token: vec![],
                        branch_info: branch(run),
                        branch_ranges: vec![DeleteHistoryBranchRange {
                            branch_id: run.into(),
                            begin_node_id: 1,
                        }],
                    })
                    .await?;
            }
        }
        _ => panic!("unexpected phase"),
    }
    Ok(())
}
