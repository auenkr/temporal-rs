use std::sync::Arc;

use temporal_common::error::ServiceError;
use temporal_common::metrics;
use temporal_dynamicconfig::Collection;
use temporal_membership::{Monitor, ServiceName, ServiceResolver};
use temporal_proto::temporal::api::operatorservice::v1::operator_service_server::OperatorService;
use temporal_proto::temporal::api::workflowservice::v1::workflow_service_server::WorkflowService;
use temporal_rpc::client::Connection;

use crate::history::RoutedHistoryClient;
use crate::matching::RoutedMatchingClient;
use crate::{
    AdminClient, DirectClient, HistoryClient, MatchingClient, Metered, NamespaceNames, Role,
    Timeouts,
};

/// The client of a frontend with its connection.
#[derive(Clone)]
pub struct FrontendClient {
    /// For requests that are passed on without decoding them.
    pub connection: Connection,
    pub client: Arc<dyn WorkflowService>,
}

/// Creates clients. None of them repeats failed requests; see [`Retryable`](crate::Retryable) for that.
pub trait Factory: Send + Sync {
    fn history(&self, timeouts: Timeouts) -> Result<Arc<dyn HistoryClient>, ServiceError>;

    fn matching(
        &self,
        namespace_names: NamespaceNames,
        timeouts: Timeouts,
    ) -> Result<Arc<dyn MatchingClient>, ServiceError>;

    fn local_frontend(&self, timeouts: Timeouts) -> FrontendClient;

    fn remote_frontend(
        &self,
        address: &str,
        timeouts: Timeouts,
    ) -> Result<FrontendClient, ServiceError>;

    fn local_admin(&self, timeouts: Timeouts) -> Arc<dyn AdminClient>;

    fn remote_admin(
        &self,
        address: &str,
        timeouts: Timeouts,
    ) -> Result<Arc<dyn AdminClient>, ServiceError>;

    fn local_operator(&self, timeouts: Timeouts) -> Arc<dyn OperatorService>;

    fn remote_operator(
        &self,
        address: &str,
        timeouts: Timeouts,
    ) -> Result<Arc<dyn OperatorService>, ServiceError>;
}

/// The [`Factory`] for a server process. Use it inside a Tokio runtime.
pub struct ClientFactory {
    pub rpc: Arc<temporal_rpc::factory::Factory>,
    pub monitor: Arc<dyn Monitor>,
    pub metrics: metrics::Handler,
    pub config: Arc<Collection>,
    /// The number of history shards of this cluster.
    pub shards: i32,
}

impl ClientFactory {
    fn resolver(&self, service: ServiceName) -> Result<Arc<dyn ServiceResolver>, ServiceError> {
        self.monitor
            .resolver(service)
            .map_err(|error| ServiceError::unknown(error.to_string()))
    }

    fn metered<S>(&self, client: S, role: Role) -> Arc<Metered<S>> {
        Arc::new(Metered::new(Arc::new(client), role, self.metrics.clone()))
    }

    fn frontend(&self, connection: Connection, timeouts: Timeouts) -> FrontendClient {
        let client = DirectClient::new(connection.clone(), timeouts);
        FrontendClient {
            connection,
            client: self.metered(client, Role::Frontend),
        }
    }
}

impl Factory for ClientFactory {
    fn history(&self, timeouts: Timeouts) -> Result<Arc<dyn HistoryClient>, ServiceError> {
        let resolver = self.resolver(ServiceName::History)?;
        let rpc = self.rpc.clone();
        let client = RoutedHistoryClient::new(
            Arc::new(move |address: &str| rpc.history(address)),
            resolver,
            &self.config,
            self.shards,
            timeouts,
        );
        Ok(self.metered(client, Role::History))
    }

    fn matching(
        &self,
        namespace_names: NamespaceNames,
        timeouts: Timeouts,
    ) -> Result<Arc<dyn MatchingClient>, ServiceError> {
        let resolver = self.resolver(ServiceName::Matching)?;
        let rpc = self.rpc.clone();
        let client = RoutedMatchingClient::new(
            Arc::new(move |address: &str| rpc.matching(address)),
            resolver,
            &self.config,
            namespace_names,
            self.metrics.clone(),
            timeouts,
        );
        Ok(self.metered(client, Role::Matching))
    }

    fn local_frontend(&self, timeouts: Timeouts) -> FrontendClient {
        self.frontend(self.rpc.local_frontend(), timeouts)
    }

    fn remote_frontend(
        &self,
        address: &str,
        timeouts: Timeouts,
    ) -> Result<FrontendClient, ServiceError> {
        let connection = self.rpc.remote_frontend_pool(address);
        let connection = connection.map_err(ServiceError::unavailable)?;
        Ok(self.frontend(connection, timeouts))
    }

    fn local_admin(&self, timeouts: Timeouts) -> Arc<dyn AdminClient> {
        let client = DirectClient::new(self.rpc.local_frontend(), timeouts);
        self.metered(client, Role::Admin)
    }

    fn remote_admin(
        &self,
        address: &str,
        timeouts: Timeouts,
    ) -> Result<Arc<dyn AdminClient>, ServiceError> {
        let connection = self.rpc.remote_frontend(address);
        let connection = connection.map_err(ServiceError::unavailable)?;
        Ok(self.metered(DirectClient::new(connection, timeouts), Role::Admin))
    }

    fn local_operator(&self, timeouts: Timeouts) -> Arc<dyn OperatorService> {
        let client = DirectClient::new(self.rpc.local_frontend(), timeouts);
        self.metered(client, Role::Operator)
    }

    fn remote_operator(
        &self,
        address: &str,
        timeouts: Timeouts,
    ) -> Result<Arc<dyn OperatorService>, ServiceError> {
        let connection = self.rpc.remote_frontend(address);
        let connection = connection.map_err(ServiceError::unavailable)?;
        Ok(self.metered(DirectClient::new(connection, timeouts), Role::Operator))
    }
}
