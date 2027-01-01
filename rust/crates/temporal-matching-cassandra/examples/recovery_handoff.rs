//! Loses the reply to a committed write, and shares archetypes other than workflows with Go.
//! Driven by `evals/cmd/evals/cassandra_recovery_test.go`.
use std::time::Duration;
use temporal_config::Cassandra;
use temporal_matching_cassandra::{CassandraFactory, connect};
use temporal_persistence::{
    DataBlob, PersistenceError as E,
    manager::{Calls, ShardManager},
    serialization::encode,
    store::DataStoreFactory,
    types::*,
    wire::{HistoryBranch, WorkflowExecutionState},
};
use temporal_proto::temporal::server::api::persistence::v1::WorkflowExecutionInfo;

const NS: &str = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
const RUN: &str = "66666666-6666-4666-8666-666666666666";
const ARCHETYPE: ArchetypeId = 0x0102_0304;

fn key(workflow: &str, archetype_id: ArchetypeId) -> WorkflowKeyRequest {
    WorkflowKeyRequest {
        shard_id: 62,
        namespace_id: NS.into(),
        workflow_id: workflow.into(),
        run_id: RUN.into(),
        archetype_id,
    }
}

fn state(state: i32, status: i32) -> DataBlob {
    encode(&WorkflowExecutionState {
        run_id: RUN.into(),
        state,
        status,
        ..Default::default()
    })
}

fn info(workflow: &str) -> DataBlob {
    encode(&WorkflowExecutionInfo {
        namespace_id: NS.into(),
        workflow_id: workflow.into(),
        ..Default::default()
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let phase = args.next().unwrap();
    let port = args.next().unwrap().parse()?;
    let session = connect(&Cassandra {
        hosts: "127.0.0.1".into(),
        port,
        keyspace: "matching_test".into(),
        max_conns: 1,
        timeout: Duration::from_secs(3).into(),
        ..Default::default()
    })
    .await?;
    let factory = CassandraFactory::with_cluster(session, "alpha");
    let store = factory.new_execution_store()?;
    match phase.as_str() {
        "shard" => {
            // The manager tries an unavailable store again. That would turn
            // the first committed write into a lost shard.
            let manager = ShardManager::new(factory.new_shard_store()?, Calls::default());
            let mut info = manager.get_or_create_shard(61, None).await?;
            assert_eq!(info.range_id, 7);
            info.range_id = 8;
            let lost = manager.update_shard(&mut info, 7).await;
            println!("lost shard reply: {lost:?}");
            assert!(matches!(lost, Err(E::Timeout(_))));
            assert!(matches!(
                manager.update_shard(&mut info, 7).await,
                Err(E::ShardOwnershipLost { .. })
            ));
            manager.assert_shard_ownership(61, 8).await?;
        }
        "create" => {
            let request = CreateWorkflowExecutionRequest {
                shard_id: 62,
                range_id: 7,
                mode: CreateWorkflowMode::BrandNew,
                previous_run_id: String::new(),
                previous_last_write_version: 0,
                archetype_id: ARCHETYPE,
                check_run_already_exists: true,
                new_workflow_snapshot: WorkflowSnapshot {
                    namespace_id: NS.into(),
                    workflow_id: "rust".into(),
                    run_id: RUN.into(),
                    execution_info: info("rust"),
                    execution_state: state(2, 1),
                    db_record_version: 1,
                    next_event_id: 1,
                    last_write_version: 5,
                    ..Default::default()
                },
                new_workflow_new_events: vec![],
            };
            let lost = store.create_workflow_execution(&request).await;
            println!("lost create reply: {lost:?}");
            assert!(matches!(lost, Err(E::Timeout(_))));
            let again = store.create_workflow_execution(&request).await;
            println!("repeated create: {again:?}");
            assert!(matches!(again, Err(E::WorkflowRunAlreadyExists { .. })));
        }
        "append" => {
            let request = AppendHistoryNodesRequest {
                shard_id: 62,
                is_new_branch: false,
                branch_info: HistoryBranch {
                    tree_id: RUN.into(),
                    branch_id: RUN.into(),
                    ..Default::default()
                },
                node: HistoryNode {
                    node_id: 1,
                    transaction_id: 1,
                    prev_transaction_id: 0,
                    events: DataBlob::proto3([8, 1]),
                },
                ..Default::default()
            };
            let lost = store.append_history_nodes(&request).await;
            println!("lost history reply: {lost:?}");
            assert!(matches!(lost, Err(E::AppendHistoryTimeout(_))));
            store.append_history_nodes(&request).await?;
        }
        "take-over" => {
            // Go wrote this one. Workflows of the same ID are apart from it.
            let current = store.get_current_execution(&key("go", ARCHETYPE)).await?;
            assert_eq!(current.run_id, RUN);
            for other in [workflow_archetype_id(), ARCHETYPE + 1] {
                assert!(matches!(
                    store.get_current_execution(&key("go", other)).await,
                    Err(E::NotFound(_))
                ));
            }
            let mut request = UpdateWorkflowExecutionRequest {
                shard_id: 62,
                range_id: 7,
                mode: UpdateWorkflowMode::BypassCurrent,
                archetype_id: ARCHETYPE,
                check_run_already_exists: false,
                update_workflow_mutation: WorkflowMutation {
                    namespace_id: NS.into(),
                    workflow_id: "go".into(),
                    run_id: RUN.into(),
                    execution_info: info("go"),
                    execution_state: state(3, 2),
                    db_record_version: 2,
                    next_event_id: 1,
                    last_write_version: 5,
                    ..Default::default()
                },
                update_workflow_new_events: vec![],
                new_workflow_snapshot: None,
                new_workflow_new_events: vec![],
            };
            assert!(matches!(
                store.update_workflow_execution(&request).await,
                Err(E::CurrentWorkflowConditionFailed(_))
            ));
            request.mode = UpdateWorkflowMode::UpdateCurrent;
            store.update_workflow_execution(&request).await?;
            assert!(matches!(
                store.update_workflow_execution(&request).await,
                Err(E::WorkflowConditionFailed { .. })
            ));
        }
        "delete" => {
            let target = key("go", ARCHETYPE);
            store.delete_current_workflow_execution(&target).await?;
            store.delete_workflow_execution(&target).await?;
            assert!(matches!(
                store.get_current_execution(&target).await,
                Err(E::NotFound(_))
            ));
        }
        _ => panic!("unknown phase"),
    }
    Ok(())
}
