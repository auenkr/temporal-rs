//! Opt-in migration queues for a dedicated test namespace.
mod catchup;
mod count;
mod generation;
pub use generation::GenerationServices;
mod list;
pub use catchup::Catchup;
pub(super) use catchup::ScopedCatchup;
mod metadata;
mod seed;
mod state;
pub(super) use seed::SEED;
pub use seed::Seed;
pub use state::State;
pub mod wait_handover;
pub mod wait_replication;
pub mod watermarks;
use crate::migration::{classic, handover, register_catchup, sharded, user_data};
use async_trait::async_trait;
pub use metadata::{Metadata, TargetCluster};
use std::sync::Arc;
use temporal_common::{
    headers::{CallerInfo, caller_type},
    primitives::{MIGRATION_ACTIVITY_TASK_QUEUE, MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE},
};
use temporal_proto::temporal::api::common::v1::Payloads;
use temporal_workflow::{ActivityContext, Error, Registry};

#[async_trait]
pub trait Activities: Send + Sync {
    async fn execute(
        &self,
        name: &str,
        ctx: ActivityContext,
        input: Option<Payloads>,
    ) -> Result<Option<Payloads>, Error>;
}

#[derive(Clone, Copy)]
pub enum Reads {
    Counts,
    Lists,
    CountsAndLists,
}

pub struct Bindings {
    pub(super) local_v2: Option<Arc<dyn Activities>>,
    pub(super) generation: Option<Arc<dyn Activities>>,
    pub(super) reads: Option<Reads>,
    pub(super) watermarks: Option<Arc<dyn Activities>>,
    pub(super) handover: Option<Arc<dyn Activities>>,
    pub(super) catchup: Option<Arc<dyn Activities>>,
    pub(super) wait_cluster: Option<String>,
    pub(super) waits: Option<Arc<dyn Activities>>,
    pub(super) state: Option<Arc<dyn Activities>>,
    pub(super) control_id: Option<String>,
    pub(super) metadata: Option<Arc<dyn Activities>>,
    pub(super) seed: Option<Arc<dyn Activities>>,
    pub(super) target: Option<Arc<dyn Activities>>,
    namespace: String,
    classic: Arc<dyn Activities>,
    sharded: Arc<dyn Activities>,
}

pub(super) const COMMON: [&str; 13] = [
    "GetMetadata",
    "GetMaxReplicationTaskIDs",
    "WaitReplication",
    "WaitHandover",
    "UpdateNamespaceState",
    "UpdateActiveCluster",
    "ListWorkflows",
    "CountWorkflow",
    "GenerateReplicationTasks",
    "SeedReplicationQueueWithUserDataEntries",
    "VerifyReplicationTasks",
    "WaitCatchup",
    "EmitNamespaceMigrationWorkflowLifecycle",
];

impl Bindings {
    pub fn new(
        namespace: &str,
        classic: Arc<dyn Activities>,
        sharded: Arc<dyn Activities>,
    ) -> Result<Self, String> {
        let suffix = namespace
            .strip_prefix("evals-migration-")
            .unwrap_or_default();
        if suffix.is_empty()
            || !suffix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err("migration requires a dedicated evals-migration- namespace".into());
        }
        Ok(Self {
            local_v2: None,
            generation: None,
            reads: None,
            watermarks: None,
            waits: None,
            state: None,
            control_id: None,
            handover: None,
            catchup: None,
            wait_cluster: None,
            metadata: None,
            seed: None,
            target: None,
            namespace: namespace.into(),
            classic,
            sharded,
        })
    }

    /// Add the compatibility registrations to the default worker and return
    /// both dedicated queues. Rust polls each task kind separately.
    pub fn bind(&self, default: &mut Registry) -> [(&'static str, Registry); 2] {
        if self.reads.is_some() || self.metadata.is_some() {
            return self.read_queues(default);
        }
        register_catchup(default);
        classic::register(default);
        classic::register_v2(default);
        handover::register(default);
        user_data::register_classic(default);
        let mut classic = Registry::new();
        let mut sharded = Registry::new();
        sharded::parent::register(&mut sharded);
        sharded::register(&mut sharded);
        user_data::register_sharded(&mut sharded);
        for registry in [&mut *default, &mut classic] {
            for name in COMMON {
                self.activity(registry, name, &self.classic);
            }
        }
        for registry in [default, &mut sharded] {
            for name in COMMON
                .into_iter()
                .chain(["DescribeTargetCluster", "ReplicateBatch"])
            {
                self.activity(registry, &format!("Sharded{name}"), &self.sharded);
            }
        }
        for registry in [&mut classic, &mut sharded] {
            registry.run_activities_as(CallerInfo::new("", caller_type::PREEMPTABLE, ""));
        }
        [
            (MIGRATION_ACTIVITY_TASK_QUEUE, classic),
            (MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE, sharded),
        ]
    }

    fn activity(&self, registry: &mut Registry, name: &str, provider: &Arc<dyn Activities>) {
        let handler = (self.namespace.clone(), name.to_owned(), provider.clone());
        registry.activity(name, move |ctx, input| {
            let (namespace, name, provider) = handler.clone();
            async move {
                if ctx.info.namespace != namespace {
                    return Err(Error::application(
                        "migration namespace mismatch",
                        "InvalidArgument",
                        true,
                    ));
                }
                provider.execute(&name, ctx, input).await
            }
        });
    }
}
