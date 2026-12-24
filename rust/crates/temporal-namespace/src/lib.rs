//! Namespaces and clusters as every service sees them: the namespace entity and its cached registry
//! (`common/namespace`), and the metadata of the connected clusters (`common/cluster`).
//!
//! Both caches read the database through a narrow trait: [`NamespacePersistence`] and
//! [`ClusterMetadataPersistence`].

pub mod archival;
pub mod cluster;
mod namespace;
mod registry;
pub mod replication;
pub mod validation;

pub use cluster::{ClusterMetadataPersistence, Metadata};
pub use namespace::{
    CustomSearchAttributesMapper, MIN_RETENTION_GLOBAL, MIN_RETENTION_LOCAL, Namespace,
};
pub use registry::{
    CallbackId, Lookup, NamespacePage, NamespacePersistence, NamespaceRecord, Registry,
};
