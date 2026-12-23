//! Caches the current and ramping version of task queues, so that history does not need to fetch
//! their user data for each task.

use temporal_common::metrics::defs::{CACHE_MISS_COUNTER, CACHE_REQUESTS};
use temporal_common::metrics::{Handler, tags};

use crate::Version;
use crate::membership::Cache;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RoutingInfoKey {
    pub namespace_id: String,
    pub task_queue: String,
    /// A value of the enum `TaskQueueType`.
    pub task_queue_type: i32,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct RoutingInfo {
    pub current: Option<Version>,
    pub current_revision: i64,
    pub ramping: Option<Version>,
    pub ramp_percentage: f32,
    pub ramping_revision: i64,
}

pub struct RoutingInfoCache {
    cache: Box<dyn Cache<RoutingInfoKey, RoutingInfo>>,
    metrics: Handler,
}

impl RoutingInfoCache {
    pub fn new(cache: Box<dyn Cache<RoutingInfoKey, RoutingInfo>>, metrics: &Handler) -> Self {
        let metrics = metrics.with_tags(&[tags::Tag::new(tags::CACHE_TYPE, "routing_info")]);
        Self { cache, metrics }
    }

    fn request(&self, operation: &str, key: &RoutingInfoKey) -> Handler {
        cache_request(&self.metrics, operation, &key.namespace_id)
    }

    pub fn get(&self, key: &RoutingInfoKey) -> Option<RoutingInfo> {
        let metrics = self.request("RoutingInfoCacheGet", key);
        let value = self.cache.get(key);
        if value.is_none() {
            CACHE_MISS_COUNTER.with(&metrics).record(1);
        }
        value
    }

    pub fn put(&self, key: RoutingInfoKey, value: RoutingInfo) {
        self.request("RoutingInfoCachePut", &key);
        self.cache.put(key, value);
    }
}

/// Counts a request to a cache and returns the handler for further metrics about it.
pub(crate) fn cache_request(metrics: &Handler, operation: &str, namespace_id: &str) -> Handler {
    let metrics = metrics.with_tags(&[
        tags::Tag::new(tags::OPERATION, operation),
        tags::namespace_id(namespace_id),
    ]);
    CACHE_REQUESTS.with(&metrics).record(1);
    metrics
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::membership::tests::MapCache;
    use std::sync::Arc;
    use temporal_common::metrics::Capture;

    fn key(namespace: &str, task_queue: &str, task_queue_type: i32) -> RoutingInfoKey {
        RoutingInfoKey {
            namespace_id: namespace.to_owned(),
            task_queue: task_queue.to_owned(),
            task_queue_type,
        }
    }

    fn info(revision: i64) -> RoutingInfo {
        RoutingInfo {
            current_revision: revision,
            ramp_percentage: 50.0,
            ..Default::default()
        }
    }

    #[test]
    fn stores_by_key() {
        let cache = RoutingInfoCache::new(Box::new(MapCache::default()), &Handler::noop());
        let keys = [
            key("ns1", "tq", 1),
            key("ns2", "tq", 1),
            key("ns1", "tq2", 1),
            key("ns1", "tq", 2),
        ];
        for (i, key) in (1..).zip(&keys) {
            assert_eq!(cache.get(key), None);
            cache.put(key.clone(), info(i));
        }
        for (i, key) in (1..).zip(&keys) {
            assert_eq!(cache.get(key), Some(info(i)));
        }
        cache.put(keys[0].clone(), info(9));
        assert_eq!(cache.get(&keys[0]), Some(info(9)));
    }

    #[test]
    fn counts_requests_and_misses() {
        let capture = Arc::new(Capture::default());
        let cache = RoutingInfoCache::new(Box::new(MapCache::default()), &capture.handler());
        let key = key("ns", "tq", 1);
        cache.get(&key);
        cache.put(key.clone(), info(1));
        cache.get(&key);
        assert_eq!(capture.named("cache_requests").len(), 3);
        assert_eq!(capture.named("cache_miss").len(), 1);
    }
}
