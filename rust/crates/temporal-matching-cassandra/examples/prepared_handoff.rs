//! Runs store calls on one session while the schema and the connections change.
//! Driven by `evals/cmd/evals/cassandra_prepared_test.go`: one command per line on stdin, one answer on stdout.
use std::{io::BufRead, time::Duration};
use temporal_config::Cassandra;
use temporal_matching_cassandra::{CassandraFactory, Prepared, connect};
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
const SHARD: i32 = 71;

/// One of each kind of request: reads, a conditional batch, a plain insert, and a page.
async fn pass(factory: &CassandraFactory, number: u32) -> Result<(), E> {
    let store = factory.new_execution_store()?;
    let run = uuid::Uuid::from_u128(u128::from(number) + (7 << 64)).to_string();
    let workflow = format!("pass-{number}");
    let state = WorkflowExecutionState {
        run_id: run.clone(),
        state: 2,
        status: 1,
        ..Default::default()
    };
    let info = WorkflowExecutionInfo {
        namespace_id: NS.into(),
        workflow_id: workflow.clone(),
        ..Default::default()
    };
    store
        .create_workflow_execution(&CreateWorkflowExecutionRequest {
            shard_id: SHARD,
            range_id: 7,
            mode: CreateWorkflowMode::BrandNew,
            previous_run_id: String::new(),
            previous_last_write_version: 0,
            archetype_id: workflow_archetype_id(),
            check_run_already_exists: true,
            new_workflow_snapshot: WorkflowSnapshot {
                namespace_id: NS.into(),
                workflow_id: workflow.clone(),
                run_id: run.clone(),
                execution_info: encode(&info),
                execution_state: encode(&state),
                db_record_version: 1,
                next_event_id: i64::from(number),
                ..Default::default()
            },
            new_workflow_new_events: vec![],
        })
        .await?;
    let key = WorkflowKeyRequest {
        shard_id: SHARD,
        namespace_id: NS.into(),
        workflow_id: workflow,
        run_id: run.clone(),
        archetype_id: workflow_archetype_id(),
    };
    assert_eq!(store.get_current_execution(&key).await?.run_id, run);
    let row = store.get_workflow_execution(&key).await?;
    assert_eq!(row.state.next_event_id, i64::from(number));
    assert_eq!(row.db_record_version, 1);
    store
        .append_history_nodes(&AppendHistoryNodesRequest {
            shard_id: SHARD,
            is_new_branch: false,
            branch_info: HistoryBranch {
                tree_id: run.clone(),
                branch_id: run,
                ..Default::default()
            },
            node: HistoryNode {
                node_id: 1,
                transaction_id: 1,
                prev_transaction_id: 0,
                events: DataBlob::proto3([8, 1]),
            },
            ..Default::default()
        })
        .await?;
    let metadata = factory.new_cluster_metadata_store()?;
    let page = PageRequest {
        page_size: 1,
        ..Default::default()
    };
    metadata.list_cluster_metadata(&page).await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let port = args.next().unwrap().parse()?;
    let capacity = args.next().unwrap().parse()?;
    let session = connect(&Cassandra {
        hosts: "127.0.0.1".into(),
        port,
        keyspace: "matching_test".into(),
        max_conns: 1,
        timeout: Duration::from_secs(3).into(),
        ..Default::default()
    })
    .await?;
    let factory = CassandraFactory::with_cluster(Prepared::new(session, capacity), "alpha");
    let manager = ShardManager::new(factory.new_shard_store()?, Calls::default());
    println!("connected");
    for line in std::io::stdin().lock().lines() {
        let line = line?;
        let (command, number) = line.split_once(' ').unwrap();
        let number: u32 = number.parse()?;
        let result = match command {
            "pass" => pass(&factory, number).await,
            "cluster" => {
                let store = factory.new_cluster_metadata_store()?;
                store.get_cluster_metadata("absent").await.map(|_| ())
            }
            // Raises the range by one.
            "update" => {
                let previous = i64::from(number);
                let mut info = manager.get_or_create_shard(72, None).await?;
                info.range_id = previous + 1;
                manager.update_shard(&mut info, previous).await
            }
            _ => panic!("unknown command {command}"),
        };
        match result {
            Ok(()) => println!("ok"),
            Err(E::Timeout(error)) => println!("timeout {error}"),
            Err(E::ShardOwnershipLost { .. }) => println!("ownership lost"),
            Err(E::NotFound(_)) => println!("not found"),
            Err(error) => println!("error {}", error.to_string().replace('\n', " ")),
        }
    }
    Ok(())
}
