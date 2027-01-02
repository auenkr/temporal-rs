//! Validate compatibility copies before polling. Other scoped providers may
//! share the default queue, but may not claim these reserved handler names.
use super::{
    Registry, RuntimeError, dlq,
    migration::{Bindings, COMMON, Reads},
};
use crate::migration::{CATCHUP, classic, handover, sharded, user_data};
use crate::restore_namespace as restore;
use std::collections::{BTreeMap, BTreeSet};
use temporal_common::primitives::{
    DEFAULT_WORKER_TASK_QUEUE as DEFAULT, DLQ_ACTIVITY_TASK_QUEUE as DLQ,
    MIGRATION_ACTIVITY_TASK_QUEUE as CLASSIC, MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE as SHARDED,
};

#[derive(Default)]
struct Handlers<'a> {
    workflows: BTreeSet<&'a str>,
    activities: BTreeSet<&'a str>,
}

pub(super) fn validate(
    queues: &[(&str, Registry)],
    migration: Option<&Bindings>,
    restore_enabled: bool,
) -> Result<(), RuntimeError> {
    let sharded_names: Vec<_> = COMMON
        .into_iter()
        .chain(["DescribeTargetCluster", "ReplicateBatch"])
        .map(|name| format!("Sharded{name}"))
        .collect();
    let classic_workflows = [
        CATCHUP,
        classic::WORKFLOW,
        classic::WORKFLOW_V2,
        handover::V1,
        handover::V2,
        user_data::CLASSIC,
    ];
    let sharded_workflows = [sharded::parent::PARENT, sharded::WORKER, user_data::SHARDED];
    let reserved: BTreeSet<_> = dlq::ACTIVITY_NAMES
        .into_iter()
        .chain([dlq::WORKFLOW_TYPE])
        .chain([restore::WORKFLOW, restore::REFRESH, restore::COMPLETE])
        .chain(COMMON)
        .chain(sharded_names.iter().map(String::as_str))
        .chain(classic_workflows)
        .chain(sharded_workflows)
        .collect();
    let mut default = Handlers::default();
    default.workflows.insert(dlq::WORKFLOW_TYPE);
    default.activities.extend(dlq::ACTIVITY_NAMES);
    let mut expected = BTreeMap::new();
    expected.insert(
        DLQ,
        Handlers {
            activities: default.activities.clone(),
            ..Default::default()
        },
    );
    // Unlike DLQ activities, restore has no dedicated queue or compatibility copy.
    if restore_enabled {
        default.workflows.insert(restore::WORKFLOW);
        default
            .activities
            .extend([restore::REFRESH, restore::COMPLETE]);
    }
    if let Some(binding) = migration {
        let mut classic = Handlers::default();
        let mut sharded = Handlers::default();
        match binding.reads {
            None if binding.metadata.is_none() => {
                default.workflows.extend(classic_workflows);
                sharded.workflows.extend(sharded_workflows);
                classic.activities.extend(COMMON);
                sharded
                    .activities
                    .extend(sharded_names.iter().map(String::as_str));
            }
            None => {}
            Some(reads) => {
                if matches!(reads, Reads::Counts | Reads::CountsAndLists) {
                    classic.activities.insert("CountWorkflow");
                    sharded.activities.insert("ShardedCountWorkflow");
                }
                if matches!(reads, Reads::Lists | Reads::CountsAndLists) {
                    classic.activities.insert("ListWorkflows");
                    sharded.activities.insert("ShardedListWorkflows");
                }
            }
        }
        if binding.local_v2.is_some() {
            default.activities.insert("VerifyReplicationTasks");
        }
        if binding.generation.is_some() {
            classic.activities.insert("GenerateReplicationTasks");
            sharded.activities.insert("ShardedGenerateReplicationTasks");
        }
        if binding.watermarks.is_some() {
            classic.activities.insert("GetMaxReplicationTaskIDs");
            sharded.activities.insert("ShardedGetMaxReplicationTaskIDs");
        }
        if binding.waits.is_some() {
            classic.activities.insert("WaitReplication");
            sharded.activities.insert("ShardedWaitReplication");
            classic.activities.insert("WaitHandover");
            sharded.activities.insert("ShardedWaitHandover");
        }
        if binding.catchup.is_some() {
            classic.activities.insert("WaitCatchup");
            sharded.activities.insert("ShardedWaitCatchup");
        }
        if binding.state.is_some() {
            classic.activities.insert("UpdateNamespaceState");
            sharded.activities.insert("ShardedUpdateNamespaceState");
        }
        if binding.seed.is_some() {
            sharded.activities.insert(super::migration::SEED);
        }
        if binding.target.is_some() {
            sharded.activities.insert("ShardedDescribeTargetCluster");
        }
        if binding.metadata.is_some() {
            classic.activities.insert("GetMetadata");
            sharded.activities.insert("ShardedGetMetadata");
        }
        default
            .activities
            .extend(classic.activities.iter().copied());
        default
            .activities
            .extend(sharded.activities.iter().copied());
        expected.insert(CLASSIC, classic);
        expected.insert(SHARDED, sharded);
    }
    expected.insert(DEFAULT, default);
    for &(queue, ref registry) in queues {
        let mismatch =
            || RuntimeError::Fatal(format!("unexpected global registrations on {queue}"));
        let Some(handlers) = expected.remove(queue) else {
            if matches!(queue, DEFAULT | DLQ | CLASSIC | SHARDED)
                || registry
                    .workflow_names()
                    .chain(registry.activity_names())
                    .any(|name| reserved.contains(name))
            {
                return Err(mismatch());
            }
            continue;
        };
        let include = |name: &&str| queue != DEFAULT || reserved.contains(*name);
        if !registry
            .workflow_names()
            .filter(include)
            .eq(handlers.workflows)
            || !registry
                .activity_names()
                .filter(include)
                .eq(handlers.activities)
        {
            return Err(mismatch());
        }
    }
    if let Some(queue) = expected.keys().next() {
        return Err(RuntimeError::Fatal(format!("missing global queue {queue}")));
    }
    Ok(())
}
