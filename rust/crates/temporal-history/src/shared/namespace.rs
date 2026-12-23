//! Namespaces as mutable state sees them.
// TODO(shared): replace with `temporal_namespace::Namespace` (M5), which has the same methods.

use temporal_common::go::Duration;

/// An immutable snapshot of a namespace.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Namespace {
    pub id: String,
    pub name: String,
    pub is_global: bool,
    pub failover_version: i64,
    pub retention: Duration,
    pub history_archival_enabled: bool,
    pub visibility_archival_enabled: bool,
}

impl Namespace {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn is_global(&self) -> bool {
        self.is_global
    }

    pub fn failover_version(&self) -> i64 {
        self.failover_version
    }

    pub fn retention(&self) -> Duration {
        self.retention
    }
}
