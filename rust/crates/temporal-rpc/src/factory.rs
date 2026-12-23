//! The shared connections of a server process (`rpc.RPCFactory`).

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use http::HeaderName;
use temporal_common::metrics;
use temporal_common::primitives::service;
use temporal_config::{ClientKeepAlive, Config, Service};

use crate::client::{Connection, Options, Target, Token, TokenProvider};
use crate::tls::{ClientSide, TlsProvider};

/// What a [`Factory`] is made from besides the configuration.
pub struct Dependencies {
    pub tls: Option<Arc<TlsProvider>>,
    pub metrics: metrics::Handler,
    /// How to reach the frontend of this cluster, and with which TLS.
    pub local_frontend: Target,
    pub local_frontend_tls: Option<ClientSide>,
    /// Tokens for the frontends of other clusters.
    pub token_provider: Option<Arc<dyn TokenProvider>>,
    /// The setting `system.enableInternodeClientKeepAlive`.
    pub client_keep_alive: bool,
    /// Connections for each address of a remote frontend in pools; below two disables pooling.
    pub remote_frontend_pool_size: usize,
}

/// Makes connections once and shares them.
pub struct Factory {
    services: BTreeMap<String, Service>,
    tls: Option<Arc<TlsProvider>>,
    metrics: metrics::Handler,
    token: Option<Token>,
    client_keep_alive: bool,
    remote_frontend_pool_size: usize,
    local_frontend: Connection,
    connections: Mutex<Connections>,
}

#[derive(Default)]
struct Connections {
    closed: bool,
    internode: HashMap<String, Connection>,
    remote: HashMap<String, Connection>,
    remote_pools: HashMap<String, Connection>,
}

impl Factory {
    /// Must run inside a Tokio runtime, like all other methods that return connections.
    pub fn new(config: &Config, dependencies: Dependencies) -> Result<Self, String> {
        let authorization = &config.global.authorization;
        let required = authorization.remote_cluster_auth.require;
        let token = (dependencies.token_provider.is_some() || required)
            .then(|| {
                let header = match authorization.auth_header_name.as_str() {
                    "" => "authorization",
                    name => name,
                };
                Ok::<_, String>(Token {
                    provider: dependencies.token_provider.clone(),
                    header: HeaderName::try_from(header)
                        .map_err(|e| format!("invalid authHeaderName {header}: {e}"))?,
                    required,
                })
            })
            .transpose()?;
        let services = config.services.clone();
        let internal = service::INTERNAL_FRONTEND;
        let frontend = if services.contains_key(internal) {
            internal
        } else {
            service::FRONTEND
        };
        let options = Options {
            tls: dependencies.local_frontend_tls,
            keep_alive: keep_alive(&services, frontend, dependencies.client_keep_alive),
            token: None,
            metrics: dependencies.metrics.clone(),
            connections: 1,
        };
        Ok(Self {
            local_frontend: Connection::new(dependencies.local_frontend, options)?,
            services,
            tls: dependencies.tls,
            metrics: dependencies.metrics,
            token,
            client_keep_alive: dependencies.client_keep_alive,
            remote_frontend_pool_size: dependencies.remote_frontend_pool_size,
            connections: Mutex::default(),
        })
    }

    /// For internal calls to the frontend.
    pub fn local_frontend(&self) -> Connection {
        self.local_frontend.clone()
    }

    pub fn history(&self, address: &str) -> Result<Connection, String> {
        self.internode(address, service::HISTORY)
    }

    pub fn matching(&self, address: &str) -> Result<Connection, String> {
        self.internode(address, service::MATCHING)
    }

    fn internode(&self, address: &str, service: &str) -> Result<Connection, String> {
        self.cached(
            address,
            |c| &mut c.internode,
            || {
                let tls = self.tls.as_ref().map(|tls| tls.internode_client());
                self.connect(address, service, tls.transpose()?.flatten(), None, 1)
            },
        )
    }

    /// For calls to another cluster.
    pub fn remote_frontend(&self, address: &str) -> Result<Connection, String> {
        self.cached(
            address,
            |c| &mut c.remote,
            || self.connect_remote(address, 1),
        )
    }

    /// Like [`Self::remote_frontend`], with as many connections as configured.
    pub fn remote_frontend_pool(&self, address: &str) -> Result<Connection, String> {
        let size = self.remote_frontend_pool_size;
        if size < 2 {
            return self.remote_frontend(address);
        }
        self.cached(
            address,
            |c| &mut c.remote_pools,
            || self.connect_remote(address, size),
        )
    }

    fn connect_remote(&self, address: &str, connections: usize) -> Result<Connection, String> {
        let tls = match &self.tls {
            Some(tls) => {
                let (host, _) = address.rsplit_once(':').ok_or_else(|| {
                    format!("invalid rpcAddress for remote cluster {address}: missing port")
                })?;
                let host = host.trim_start_matches('[').trim_end_matches(']');
                tls.remote_cluster_client(host)?
            }
            None => None,
        };
        let token = self.token.clone();
        self.connect(address, service::FRONTEND, tls, token, connections)
    }

    fn connect(
        &self,
        address: &str,
        service: &str,
        tls: Option<ClientSide>,
        token: Option<Token>,
        connections: usize,
    ) -> Result<Connection, String> {
        let options = Options {
            tls,
            keep_alive: keep_alive(&self.services, service, self.client_keep_alive),
            token,
            metrics: self.metrics.clone(),
            connections,
        };
        Connection::new(Target::Host(address.to_owned()), options)
    }

    fn lock(&self) -> MutexGuard<'_, Connections> {
        self.connections
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn cached(
        &self,
        address: &str,
        cache: impl Fn(&mut Connections) -> &mut HashMap<String, Connection>,
        connect: impl FnOnce() -> Result<Connection, String>,
    ) -> Result<Connection, String> {
        let mut connections = self.lock();
        let closed = connections.closed;
        let cache = cache(&mut connections);
        if let Some(connection) = cache.get(address)
            && !connection.is_closed()
        {
            return Ok(connection.clone());
        }
        let connection = connect()?;
        if closed {
            connection.close();
        } else {
            // Users may close connections to hosts that are gone.
            cache.retain(|_, connection| !connection.is_closed());
            cache.insert(address.to_owned(), connection.clone());
        }
        Ok(connection)
    }

    /// Closes all connections. Later ones are closed from the start.
    pub fn close(&self) {
        self.local_frontend.close();
        let mut connections = self.lock();
        connections.closed = true;
        let Connections {
            internode,
            remote,
            remote_pools,
            ..
        } = &mut *connections;
        for cache in [internode, remote, remote_pools] {
            for (_, connection) in cache.drain() {
                connection.close();
            }
        }
    }
}

fn keep_alive(
    services: &BTreeMap<String, Service>,
    service: &str,
    enabled: bool,
) -> ClientKeepAlive {
    services
        .get(service)
        .filter(|_| enabled)
        .map(|settings| settings.rpc.client_connection_config.clone())
        .unwrap_or_default()
        .resolve()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn factory(pool: usize) -> Factory {
        let dependencies = Dependencies {
            tls: None,
            metrics: metrics::Handler::noop(),
            local_frontend: Target::Host("127.0.0.1:1".into()),
            local_frontend_tls: None,
            token_provider: None,
            client_keep_alive: true,
            remote_frontend_pool_size: pool,
        };
        Factory::new(&Config::default(), dependencies).unwrap()
    }

    #[tokio::test]
    async fn shares_connections() {
        let factory = factory(2);
        let count = |f: &dyn Fn(&Connections) -> usize| f(&factory.lock());
        let first = factory.history("127.0.0.1:2").unwrap();
        factory.matching("127.0.0.1:2").unwrap();
        assert_eq!(count(&|c| c.internode.len()), 1);
        first.close();
        assert!(!factory.history("127.0.0.1:2").unwrap().is_closed());
        factory.remote_frontend("127.0.0.1:2").unwrap();
        factory.remote_frontend_pool("127.0.0.1:2").unwrap();
        assert_eq!(count(&|c| c.remote.len()), 1);
        assert_eq!(count(&|c| c.remote_pools.len()), 1);
        let connection = factory.history("127.0.0.1:2").unwrap();
        factory.close();
        assert!(connection.is_closed());
        assert!(factory.local_frontend().is_closed());
        assert!(factory.history("127.0.0.1:2").unwrap().is_closed());
        assert_eq!(count(&|c| c.internode.len()), 0);
    }

    #[tokio::test]
    async fn no_pool_for_one_connection() {
        let factory = factory(1);
        factory.remote_frontend_pool("127.0.0.1:2").unwrap();
        assert_eq!(factory.lock().remote.len(), 1);
    }
}
