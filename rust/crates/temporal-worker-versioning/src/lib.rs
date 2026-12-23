//! Rules of worker versioning that several services share. Port of `common/worker_versioning`.
//!
//! Function names follow the Go names where that does not repeat the module name. Two Go types
//! name a deployment version: [`Version`] is the internal one, [`ExternalVersion`] the one of the
//! public API. [`Deployment`] is their predecessor. In all of them, Go's nil (here `None`) means
//! unversioned.

// Old clients and stored data still use the deprecated fields of versioning v0.30 and v0.31.
#![allow(deprecated)]

pub mod capabilities;
pub mod deployment_data;
pub mod membership;
pub mod overrides;
pub mod routing_info;
pub mod search_attributes;
pub mod version;

pub use temporal_proto::temporal::api::deployment::v1::{
    Deployment, WorkerDeploymentVersion as ExternalVersion,
};
pub use temporal_proto::temporal::server::api::deployment::v1::WorkerDeploymentVersion as Version;

/// Prefixes of the IDs of the workflows that manage worker deployments.
pub const WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX: &str = "temporal-sys-worker-deployment";
pub const WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX: &str =
    "temporal-sys-worker-deployment-version";
/// Escapes [`version::DELIMITER`] in those IDs.
pub const WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_ESCAPE: &str = "|";

/// Sent by the workflow of a worker controller instance to the version workflow when the
/// validation status changes.
pub const SIGNAL_SYNC_VALIDATION_STATUS: &str = "sync-validation-status";
