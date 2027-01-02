//! Visibility (`common/persistence/visibility` in Go): finds executions by search attributes.
//!
//! [`query`] turns the query language of the API into the expressions of a store, and [`sql`] is
//! the part for SQL databases. A [`Manager`] converts between the messages of the API and the
//! records of a [`store::Store`]. Services create theirs with [`new_manager`].

use temporal_common::error::{ErrorKind, ServiceError};
use temporal_persistence::PersistenceError;

mod dual;
pub mod elasticsearch;
mod factory;
mod manager;
mod memo;
pub mod query;
pub mod sql;
pub mod store;

pub use dual::DualManager;
pub use factory::{
    CustomStoreFactory, ManagerConfig, ManagerParams, allow_list_for_validation,
    elasticsearch_transport, new_manager, new_manager_with_dynamic_config,
};
pub use manager::Manager;

/// The reverse of `From<PersistenceError> for ServiceError`. Kinds that stores do not return keep
/// only their message.
pub(crate) fn from_service_error(error: ServiceError) -> PersistenceError {
    use PersistenceError as E;
    let msg = error.message().to_owned();
    match error.kind() {
        ErrorKind::Unavailable => E::Unavailable(msg),
        ErrorKind::NotFound(_) => E::NotFound(msg),
        ErrorKind::NamespaceNotFound(detail) => E::NamespaceNotFound(detail.namespace.clone()),
        ErrorKind::Internal => E::Internal(msg),
        ErrorKind::InvalidArgument => E::InvalidArgument(msg),
        ErrorKind::FailedPrecondition => E::FailedPrecondition(msg),
        ErrorKind::Unimplemented => E::Unimplemented(msg),
        ErrorKind::DataLoss => E::DataLoss(msg),
        ErrorKind::DeadlineExceeded => E::DeadlineExceeded(msg),
        ErrorKind::ResourceExhausted(detail) => E::ResourceExhausted {
            cause: detail.cause(),
            scope: detail.scope(),
            msg,
        },
        _ => E::Other(msg),
    }
}
