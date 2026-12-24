//! Namespaces, configuration and a chain for tests.

use std::sync::{Mutex, PoisonError};

use async_trait::async_trait;
use temporal_common::{
    authorization::{Authorizer, NoopAuthorizer, NoopClaimMapper},
    metrics::Capture,
};
use temporal_dynamicconfig::{ConstrainedValue, Constraints, StaticClient, Value, Values};
use temporal_namespace::{Lookup, NamespacePage, NamespacePersistence, NamespaceRecord};
use temporal_proto::temporal::{
    api::enums::v1::{NamespaceState, ReplicationState},
    server::api::persistence::v1::{
        NamespaceConfig, NamespaceDetail, NamespaceInfo, NamespaceReplicationConfig,
    },
};

use super::*;

pub const CURRENT: &str = "active";
pub const OTHER: &str = "standby";
pub const NAMESPACE: &str = "test-namespace";
pub const START: &str = "/temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution";

/// A database with namespaces. It fails if there is an error.
#[derive(Default)]
pub struct Store {
    pub records: Mutex<Vec<NamespaceRecord>>,
    pub error: Mutex<Option<ServiceError>>,
}

impl Store {
    pub fn new(records: impl Into<Vec<NamespaceRecord>>) -> Arc<Self> {
        Arc::new(Self {
            records: Mutex::new(records.into()),
            error: Mutex::default(),
        })
    }

    pub fn registry(self: &Arc<Self>) -> Arc<Registry> {
        Registry::new(
            self.clone(),
            CURRENT,
            Property::fixed(Duration::SECOND),
            Property::fixed(false),
            &Handler::noop(),
        )
    }
}

#[async_trait]
impl NamespacePersistence for Store {
    async fn get_namespace(&self, lookup: Lookup<'_>) -> Result<NamespaceRecord, ServiceError> {
        if let Some(error) = lock(&self.error).clone() {
            return Err(error);
        }
        lock(&self.records)
            .iter()
            .find(|record| {
                let info = record.namespace.info.as_ref().unwrap();
                match lookup {
                    Lookup::Id(id) => info.id == id,
                    Lookup::Name(name) => info.name == name,
                }
            })
            .cloned()
            .ok_or_else(|| {
                let (Lookup::Id(key) | Lookup::Name(key)) = lookup;
                ServiceError::namespace_not_found(key)
            })
    }

    async fn list_namespaces(&self, _: i32, _: Vec<u8>) -> Result<NamespacePage, ServiceError> {
        Ok(NamespacePage {
            namespaces: lock(&self.records).clone(),
            next_page_token: Vec::new(),
        })
    }
}

pub fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A registered global namespace with the ID `<name>-id` that is active in `cluster`.
pub fn namespace(name: &str, cluster: &str) -> NamespaceRecord {
    NamespaceRecord {
        namespace: NamespaceDetail {
            info: Some(NamespaceInfo {
                id: format!("{name}-id"),
                name: name.into(),
                state: NamespaceState::Registered.into(),
                ..Default::default()
            }),
            config: Some(NamespaceConfig::default()),
            replication_config: Some(NamespaceReplicationConfig {
                active_cluster_name: cluster.into(),
                clusters: vec![CURRENT.into(), OTHER.into()],
                ..Default::default()
            }),
            ..Default::default()
        },
        is_global: true,
        notification_version: 1,
    }
}

pub fn with_state(
    mut record: NamespaceRecord,
    state: NamespaceState,
    replication: ReplicationState,
) -> NamespaceRecord {
    let detail = &mut record.namespace;
    detail.info.as_mut().unwrap().set_state(state);
    detail
        .replication_config
        .as_mut()
        .unwrap()
        .set_state(replication);
    record
}

pub fn config(settings: &[(&str, Value)]) -> Arc<Collection> {
    let values = settings
        .iter()
        .map(|(key, value)| {
            let value = ConstrainedValue::new(Constraints::default(), value.clone());
            ((*key).to_owned(), Arc::new(Values::from(vec![value])))
        })
        .collect();
    Collection::new(Arc::new(StaticClient::new(values)))
}

pub fn members(count: usize) -> Members {
    Arc::new(move || count)
}

/// There are no other clusters.
pub struct NoRemote;

impl RemoteFrontends for NoRemote {
    fn channel(&self, cluster: &str) -> Result<Connection, ServiceError> {
        Err(ServiceError::unavailable(format!(
            "no client for {cluster}"
        )))
    }
}

pub struct Setup {
    pub records: Vec<NamespaceRecord>,
    pub config: Arc<Collection>,
    pub policy: &'static str,
    pub remote: Arc<dyn RemoteFrontends>,
    pub authorizer: Arc<dyn Authorizer>,
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            records: vec![namespace(NAMESPACE, CURRENT)],
            config: Collection::noop(),
            policy: "",
            remote: Arc::new(NoRemote),
            authorizer: Arc::new(NoopAuthorizer),
        }
    }
}

impl Setup {
    pub fn try_chain(self) -> Result<(Arc<Chain>, Arc<Capture>), String> {
        let capture = Arc::new(Capture::default());
        let chain = Chain::new(Options {
            config: self.config,
            registry: Store::new(self.records).registry(),
            current_cluster: CURRENT.into(),
            redirection_policy: self.policy.into(),
            remote: self.remote,
            gate: Gate {
                claim_mapper: Arc::new(NoopClaimMapper),
                authorizer: self.authorizer,
                metrics: Handler::noop(),
                namespace_exists: Arc::new(|_| true),
                audience: String::new(),
                auth_header: String::new(),
                auth_extra_header: String::new(),
                expose_authorizer_errors: Arc::new(|| false),
                enable_cross_namespace_commands: Arc::new(|| true),
                enable_principal_header: Arc::new(|_| false),
            },
            members: members(1),
            internal: false,
            metrics: capture.handler(),
        })?;
        chain.set_healthy(true);
        Ok((Arc::new(chain), capture))
    }

    pub fn chain(self) -> (Arc<Chain>, Arc<Capture>) {
        self.try_chain().unwrap()
    }
}
