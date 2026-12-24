//! What several tests need.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use temporal_common::clock::{Callback, RealTimeSource, Sleep, TimeSource, Timer};
use temporal_common::go::Duration;
use temporal_common::metrics::Handler;
use temporal_dynamicconfig::Property;
use temporal_namespace::{
    Lookup, NamespacePage, NamespacePersistence, NamespaceRecord, Registry,
};
use temporal_proto::temporal::server::api::persistence::v1::{
    NamespaceConfig, NamespaceDetail, NamespaceInfo, NamespaceReplicationConfig,
};
use tokio::time::Instant;

use crate::error::{Error, Result};

/// Wall-clock time that passes as fast as the paused time of tokio.
#[derive(Debug)]
pub(crate) struct TokioTime {
    base: DateTime<Utc>,
    start: Instant,
}

impl TokioTime {
    pub fn started_now() -> Arc<dyn TimeSource> {
        Arc::new(Self {
            base: RealTimeSource.now(),
            start: Instant::now(),
        })
    }
}

impl TimeSource for TokioTime {
    fn now(&self) -> DateTime<Utc> {
        self.base + self.start.elapsed()
    }

    fn after_func(&self, d: Duration, f: Callback) -> Box<dyn Timer> {
        RealTimeSource.after_func(d, f)
    }

    fn sleep(&self, d: Duration) -> Sleep {
        RealTimeSource.sleep(d)
    }
}

struct Namespaces;

#[async_trait]
impl NamespacePersistence for Namespaces {
    async fn get_namespace(&self, lookup: Lookup<'_>) -> Result<NamespaceRecord> {
        let (Lookup::Id(id) | Lookup::Name(id)) = lookup;
        if !["active", "passive", "local"].contains(&id) {
            return Err(Error::namespace_not_found(id));
        }
        Ok(NamespaceRecord {
            namespace: NamespaceDetail {
                info: Some(NamespaceInfo {
                    id: id.to_owned(),
                    name: id.to_owned(),
                    ..Default::default()
                }),
                config: Some(NamespaceConfig::default()),
                replication_config: Some(NamespaceReplicationConfig {
                    active_cluster_name: id.to_owned(),
                    clusters: vec!["active".to_owned(), "passive".to_owned()],
                    ..Default::default()
                }),
                ..Default::default()
            },
            is_global: id != "local",
            notification_version: 1,
        })
    }

    async fn list_namespaces(&self, _: i32, _: Vec<u8>) -> Result<NamespacePage> {
        panic!("not started")
    }
}

/// Knows the global namespaces `active` and `passive`, which are active in the clusters of these
/// names, and the namespace `local`, which is not global. The current cluster is `active`.
pub(crate) fn namespaces() -> Arc<Registry> {
    Registry::new(
        Arc::new(Namespaces),
        "active",
        Property::fixed(Duration::SECOND),
        Property::fixed(false),
        &Handler::noop(),
    )
}
