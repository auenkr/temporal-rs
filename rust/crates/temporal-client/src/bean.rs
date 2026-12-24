use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use temporal_common::error::ServiceError;
use temporal_namespace::cluster::{ClusterCallbackId, Metadata};
use temporal_proto::temporal::api::operatorservice::v1::operator_service_server::OperatorService;
use temporal_proto::temporal::api::workflowservice::v1::workflow_service_server::WorkflowService;

use crate::{
    AdminClient, Factory, FrontendClient, HistoryClient, MatchingClient, NamespaceNames, Timeouts,
};

/// The clients that a server process shares.
pub trait Bean: Send + Sync {
    fn history(&self) -> Arc<dyn HistoryClient>;

    /// Creates the client if this is the first call. Later ones ignore `namespace_names`.
    fn matching(
        &self,
        namespace_names: NamespaceNames,
    ) -> Result<Arc<dyn MatchingClient>, ServiceError>;

    /// The frontend of this cluster.
    fn frontend(&self) -> Arc<dyn WorkflowService>;

    /// The operator service of this cluster.
    fn operator(&self) -> Arc<dyn OperatorService>;

    /// The admin service of a cluster. That can be this one.
    fn admin(&self, cluster: &str) -> Result<Arc<dyn AdminClient>, ServiceError>;

    /// The frontend of a cluster. That can be this one.
    fn remote_frontend(&self, cluster: &str) -> Result<FrontendClient, ServiceError>;

    /// Ends the background work and closes the connections to history and matching hosts. The other
    /// connections belong to the RPC factory.
    fn close(&self);
}

pub struct ClientBean {
    factory: Arc<dyn Factory>,
    clusters: Arc<Metadata>,
    callback: ClusterCallbackId,
    history: Arc<dyn HistoryClient>,
    matching: Mutex<Option<Arc<dyn MatchingClient>>>,
    frontend: FrontendClient,
    admin: Arc<dyn AdminClient>,
    operator: Arc<dyn OperatorService>,
    remote: Arc<Remote>,
}

/// The clients for other clusters.
#[derive(Default)]
struct Remote {
    admins: Mutex<HashMap<String, Arc<dyn AdminClient>>>,
    frontends: Mutex<HashMap<String, FrontendClient>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl ClientBean {
    pub fn new(factory: Arc<dyn Factory>, clusters: Arc<Metadata>) -> Result<Self, ServiceError> {
        let remote = Arc::<Remote>::default();
        let history = factory.history(Timeouts::HISTORY)?;
        let callback = clusters.register_callback({
            let remote = remote.clone();
            move |changes| {
                // The address may be different.
                for cluster in changes.keys() {
                    lock(&remote.admins).remove(cluster);
                    lock(&remote.frontends).remove(cluster);
                }
            }
        });
        Ok(Self {
            history,
            matching: Mutex::default(),
            frontend: factory.local_frontend(Timeouts::FRONTEND),
            admin: factory.local_admin(Timeouts::ADMIN),
            operator: factory.local_operator(Timeouts::OPERATOR),
            factory,
            clusters,
            callback,
            remote,
        })
    }

    /// Finds or creates the client for another cluster.
    fn remote<T: Clone>(
        &self,
        cache: &Mutex<HashMap<String, T>>,
        cluster: &str,
        unknown: impl FnOnce() -> String,
        create: impl FnOnce(&str) -> Result<T, ServiceError>,
    ) -> Result<T, ServiceError> {
        if let Some(client) = lock(cache).get(cluster) {
            return Ok(client.clone());
        }
        // Not while the cache is locked, because the callback locks it, too.
        let clusters = self.clusters.all_cluster_info();
        let information = clusters
            .get(cluster)
            .ok_or_else(|| ServiceError::internal(unknown()))?;
        let mut cache = lock(cache);
        if let Some(client) = cache.get(cluster) {
            return Ok(client.clone());
        }
        let client = create(&information.rpc_address)?;
        cache.insert(cluster.to_owned(), client.clone());
        Ok(client)
    }
}

/// How Go prints the information about a cluster that does not exist.
const NO_INFORMATION: &str = "{false 0    0 map[] false 0}";

impl Bean for ClientBean {
    fn history(&self) -> Arc<dyn HistoryClient> {
        self.history.clone()
    }

    fn matching(
        &self,
        namespace_names: NamespaceNames,
    ) -> Result<Arc<dyn MatchingClient>, ServiceError> {
        let mut matching = lock(&self.matching);
        if let Some(client) = &*matching {
            return Ok(client.clone());
        }
        let client = self.factory.matching(namespace_names, Timeouts::MATCHING)?;
        Ok(matching.insert(client).clone())
    }

    fn frontend(&self) -> Arc<dyn WorkflowService> {
        self.frontend.client.clone()
    }

    fn operator(&self) -> Arc<dyn OperatorService> {
        self.operator.clone()
    }

    fn admin(&self, cluster: &str) -> Result<Arc<dyn AdminClient>, ServiceError> {
        if cluster == self.clusters.current_cluster_name() {
            return Ok(self.admin.clone());
        }
        self.remote(
            &self.remote.admins,
            cluster,
            || {
                format!(
                    "Unknown cluster name: {cluster} with given cluster information map: {NO_INFORMATION}."
                )
            },
            |address| self.factory.remote_admin(address, Timeouts::ADMIN),
        )
    }

    fn remote_frontend(&self, cluster: &str) -> Result<FrontendClient, ServiceError> {
        if cluster == self.clusters.current_cluster_name() {
            return Ok(self.frontend.clone());
        }
        self.remote(
            &self.remote.frontends,
            cluster,
            || {
                format!(
                    "Unknown clusterName name: {cluster} with given clusterName information map: {NO_INFORMATION}."
                )
            },
            |address| self.factory.remote_frontend(address, Timeouts::FRONTEND),
        )
    }

    fn close(&self) {
        self.clusters.unregister_callback(self.callback);
        self.history.close();
        if let Some(matching) = &*lock(&self.matching) {
            matching.close();
        }
    }
}

#[cfg(test)]
mod tests;
