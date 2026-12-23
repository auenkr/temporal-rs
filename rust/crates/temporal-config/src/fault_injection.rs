use std::collections::BTreeMap;

temporal_common::yaml_struct! {
    pub struct FaultInjection {
        pub targets: FaultInjectionTargets = "targets",
    }

    pub struct FaultInjectionTargets {
        /// Keyed by store name, such as [`SHARD_STORE`].
        pub data_stores: BTreeMap<String, FaultInjectionDataStore> = "dataStores",
    }

    pub struct FaultInjectionDataStore {
        pub methods: BTreeMap<String, FaultInjectionMethod> = "methods",
    }

    pub struct FaultInjectionMethod {
        /// Independent probability of each error.
        pub errors: BTreeMap<String, f64> = "errors",
        /// Zero means a time-based seed.
        pub seed: i64 = "seed",
    }
}

pub const SHARD_STORE: &str = "ShardStore";
pub const TASK_STORE: &str = "TaskStore";
pub const METADATA_STORE: &str = "MetadataStore";
pub const EXECUTION_STORE: &str = "ExecutionStore";
pub const QUEUE: &str = "Queue";
pub const QUEUE_V2: &str = "QueueV2";
pub const CLUSTER_MD_STORE: &str = "ClusterMDStore";
pub const NEXUS_ENDPOINT_STORE: &str = "NexusEndpointStore";

impl FaultInjection {
    /// The faults that Go's functional tests inject by default.
    pub fn default_faults() -> Self {
        let mut faults = Self::default();
        for (method, errors) in [
            (
                "CreateWorkflowExecution",
                &["ResourceExhausted", "Timeout", "ExecuteAndTimeout"][..],
            ),
            (
                "UpdateWorkflowExecution",
                &["ResourceExhausted", "Timeout", "ExecuteAndTimeout"],
            ),
            ("GetWorkflowExecution", &["ResourceExhausted", "Timeout"]),
            ("GetCurrentExecution", &["ResourceExhausted", "Timeout"]),
            (
                "AppendHistoryNodes",
                &["ResourceExhausted", "Timeout", "ExecuteAndTimeout"],
            ),
            ("ReadHistoryBranch", &["ResourceExhausted", "Timeout"]),
        ] {
            for error in errors {
                faults
                    .method(EXECUTION_STORE, method)
                    .errors
                    .insert((*error).to_owned(), 0.01);
            }
        }
        faults
    }

    /// The settings of a store method, created if missing.
    pub fn method(&mut self, store: &str, method: &str) -> &mut FaultInjectionMethod {
        let store = self
            .targets
            .data_stores
            .entry(store.to_owned())
            .or_default();
        store.methods.entry(method.to_owned()).or_default()
    }
}
