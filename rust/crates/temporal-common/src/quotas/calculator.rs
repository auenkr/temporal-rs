//! Splits a limit for the whole cluster among the hosts of a service.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use super::lock;

pub trait MemberCounter: Send + Sync {
    /// The hosts that currently serve requests.
    fn available_member_count(&self) -> usize;
}

impl<F: Fn() -> usize + Send + Sync> MemberCounter for F {
    fn available_member_count(&self) -> usize {
        self()
    }
}

/// The share of this host in `global_limit`, or `instance_limit` if there is no global limit or
/// the number of hosts is not known.
pub fn cluster_aware_quota(
    members: Option<&dyn MemberCounter>,
    instance_limit: i64,
    global_limit: i64,
) -> f64 {
    let hosts = members.map_or(0, |members| members.available_member_count());
    if global_limit > 0 && hosts > 0 {
        global_limit as f64 / hosts as f64
    } else {
        instance_limit as f64
    }
}

/// Logs quotas when they change.
#[derive(Debug, Default)]
pub struct QuotaLogger {
    name: &'static str,
    current: Mutex<HashMap<Arc<str>, f64>>,
}

impl QuotaLogger {
    /// `name` tells quotas apart in the log.
    pub fn new(name: &'static str) -> Self {
        Self {
            name,
            current: Mutex::default(),
        }
    }

    /// Records the quota of a namespace, or of everything if `namespace` is empty. Returns `quota`.
    pub fn observe(&self, namespace: &str, quota: f64) -> f64 {
        let mut current = lock(&self.current);
        let previous = current.get(namespace).copied();
        if previous == Some(quota) {
            return quota;
        }
        current.insert(namespace.into(), quota);
        drop(current);
        let namespace = (!namespace.is_empty()).then_some(namespace);
        tracing::info!(
            component = self.name,
            "wf-namespace" = namespace,
            "current-quota" = previous,
            "new-quota" = quota,
            "Quota changed"
        );
        quota
    }
}
