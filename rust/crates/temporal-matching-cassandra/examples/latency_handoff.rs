//! Times store calls. `evals/cmd/evals/cassandra_latency_test.go` also builds this file against an older
//! version of the crate, so it uses only what that version has.
use std::time::{Duration, Instant};
use temporal_config::Cassandra;
use temporal_matching_cassandra::{CassandraFactory, connect};
use temporal_persistence::{
    DataBlob,
    serialization::encode,
    store::DataStoreFactory,
    types::*,
    wire::{HistoryBranch, WorkflowExecutionState},
};
use temporal_proto::temporal::server::api::persistence::v1::WorkflowExecutionInfo;

const NS: &str = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
const SHARD: i32 = 81;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let port = args.next().unwrap().parse()?;
    let round: u128 = args.next().unwrap().parse()?;
    let count: usize = args.next().unwrap().parse()?;
    let session = connect(&Cassandra {
        hosts: "127.0.0.1".into(),
        port,
        keyspace: "matching_test".into(),
        max_conns: 2,
        timeout: Duration::from_secs(10).into(),
        ..Default::default()
    })
    .await?;
    let factory = CassandraFactory::with_cluster(session, "alpha");
    let store = factory.new_execution_store()?;
    let shards = factory.new_shard_store()?;
    let mut times: [Vec<Duration>; 4] = Default::default();
    // The first calls are for the connections, and for the statements if they are kept.
    for index in 0..count + 20 {
        let run = uuid::Uuid::from_u128((round << 64) + index as u128).to_string();
        let workflow = format!("latency-{run}");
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
        let create = CreateWorkflowExecutionRequest {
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
                next_event_id: 1,
                ..Default::default()
            },
            new_workflow_new_events: vec![],
        };
        let key = WorkflowKeyRequest {
            shard_id: SHARD,
            namespace_id: NS.into(),
            workflow_id: workflow,
            run_id: run.clone(),
            archetype_id: workflow_archetype_id(),
        };
        let append = AppendHistoryNodesRequest {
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
                events: DataBlob::proto3(vec![1; 512]),
            },
            ..Default::default()
        };
        let owned = AssertShardOwnershipRequest {
            shard_id: SHARD,
            range_id: 7,
        };
        let mut measured = [Duration::ZERO; 4];
        let start = Instant::now();
        store.create_workflow_execution(&create).await?;
        measured[0] = start.elapsed();
        let start = Instant::now();
        store.get_workflow_execution(&key).await?;
        measured[1] = start.elapsed();
        let start = Instant::now();
        store.append_history_nodes(&append).await?;
        measured[2] = start.elapsed();
        let start = Instant::now();
        shards.assert_shard_ownership(&owned).await?;
        measured[3] = start.elapsed();
        if index >= 20 {
            for (all, one) in times.iter_mut().zip(measured) {
                all.push(one);
            }
        }
    }
    for (name, times) in ["create", "read", "append", "assert"].iter().zip(times) {
        let micros: Vec<_> = times.iter().map(|t| t.as_micros().to_string()).collect();
        println!("{name} {}", micros.join(","));
    }
    Ok(())
}
