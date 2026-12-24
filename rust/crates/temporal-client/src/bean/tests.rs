use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use temporal_common::error::ErrorKind;
use temporal_common::go;
use temporal_dynamicconfig::{Collection, Property};
use temporal_proto::temporal::api::operatorservice::v1::operator_service_server::OperatorService;
use temporal_rpc::client::{Connection, Options, Target};

use super::*;
use crate::DirectClient;
use crate::history::RoutedHistoryClient;
use crate::matching::RoutedMatchingClient;
use crate::testing::{Hosts, connect};

struct FakeFactory {
    hosts: Arc<Hosts>,
    created: AtomicUsize,
}

impl FakeFactory {
    fn direct(&self, address: &str, timeouts: Timeouts) -> (Connection, Arc<DirectClient>) {
        self.created.fetch_add(1, Ordering::Relaxed);
        let target = Target::Host(address.to_owned());
        let connection = Connection::new(target, Options::default()).unwrap();
        let client = DirectClient::new(connection.clone(), timeouts);
        (connection, Arc::new(client))
    }
}

impl Factory for FakeFactory {
    fn history(&self, timeouts: Timeouts) -> Result<Arc<dyn HistoryClient>, ServiceError> {
        Ok(Arc::new(RoutedHistoryClient::new(
            connect(),
            self.hosts.clone(),
            &Collection::noop(),
            1,
            timeouts,
        )))
    }

    fn matching(
        &self,
        namespace_names: NamespaceNames,
        timeouts: Timeouts,
    ) -> Result<Arc<dyn MatchingClient>, ServiceError> {
        Ok(Arc::new(RoutedMatchingClient::new(
            connect(),
            self.hosts.clone(),
            &Collection::noop(),
            namespace_names,
            temporal_common::metrics::Handler::noop(),
            timeouts,
        )))
    }

    fn local_frontend(&self, timeouts: Timeouts) -> FrontendClient {
        self.remote_frontend("local:1", timeouts).unwrap()
    }

    fn remote_frontend(
        &self,
        address: &str,
        timeouts: Timeouts,
    ) -> Result<FrontendClient, ServiceError> {
        let (connection, client) = self.direct(address, timeouts);
        Ok(FrontendClient { connection, client })
    }

    fn local_admin(&self, timeouts: Timeouts) -> Arc<dyn AdminClient> {
        self.direct("local:1", timeouts).1
    }

    fn remote_admin(
        &self,
        address: &str,
        timeouts: Timeouts,
    ) -> Result<Arc<dyn AdminClient>, ServiceError> {
        Ok(self.direct(address, timeouts).1)
    }

    fn local_operator(&self, timeouts: Timeouts) -> Arc<dyn OperatorService> {
        self.direct("local:1", timeouts).1
    }

    fn remote_operator(
        &self,
        address: &str,
        timeouts: Timeouts,
    ) -> Result<Arc<dyn OperatorService>, ServiceError> {
        Ok(self.direct(address, timeouts).1)
    }
}

fn clusters() -> Arc<Metadata> {
    let cluster = |version, address: &str| temporal_config::ClusterInformation {
        enabled: true,
        initial_failover_version: version,
        rpc_address: address.into(),
        ..Default::default()
    };
    let config = temporal_config::ClusterMetadata {
        failover_version_increment: 10,
        master_cluster_name: "a".into(),
        current_cluster_name: "a".into(),
        cluster_information: BTreeMap::from([
            ("a".into(), cluster(1, "a:1")),
            ("b".into(), cluster(2, "b:1")),
        ]),
        ..Default::default()
    };
    Metadata::new(&config, None, Property::fixed(go::Duration::MINUTE)).unwrap()
}

#[tokio::test]
async fn shares_clients() {
    let factory = Arc::new(FakeFactory {
        hosts: Hosts::new(&[]),
        created: AtomicUsize::new(0),
    });
    let bean = ClientBean::new(factory.clone(), clusters()).unwrap();
    let created = || factory.created.load(Ordering::Relaxed);
    assert_eq!(created(), 3);
    let names: NamespaceNames = Arc::new(|_: &str| Ok(String::new()));
    let first = bean.matching(names.clone()).unwrap();
    assert!(Arc::ptr_eq(&first, &bean.matching(names).unwrap()));

    // The current cluster needs no other clients.
    bean.admin("a").unwrap();
    bean.remote_frontend("a").unwrap();
    assert_eq!(created(), 3);
    let admin = bean.admin("b").unwrap();
    assert!(Arc::ptr_eq(&admin, &bean.admin("b").unwrap()));
    let frontend = bean.remote_frontend("b").unwrap();
    let again = bean.remote_frontend("b").unwrap();
    assert!(Arc::ptr_eq(&frontend.client, &again.client));
    assert_eq!(created(), 5);

    let error = bean.admin("c").err().unwrap();
    assert_eq!(*error.kind(), ErrorKind::Internal);
    assert_eq!(
        error.message(),
        "Unknown cluster name: c with given cluster information map: {false 0    0 map[] false 0}."
    );
    let error = bean.remote_frontend("c").err().unwrap();
    assert_eq!(
        error.message(),
        "Unknown clusterName name: c with given clusterName information map: {false 0    0 map[] false 0}."
    );

    assert_eq!(factory.hosts.listeners(), 2);
    bean.close();
    assert_eq!(factory.hosts.listeners(), 0);
}
