//! The services that this binary can run.

pub mod frontend;
pub mod history;
pub mod matching;
pub mod worker;

use async_trait::async_trait;
use temporal_membership::ServiceName;

use crate::startup::{Service, Services, Shared};

/// Production entry points. Registration does not imply full API parity.
pub const IMPLEMENTED: &[ServiceName] = &[
    ServiceName::Frontend,
    ServiceName::InternalFrontend,
    ServiceName::History,
    ServiceName::Matching,
];

/// Creates the services in [`IMPLEMENTED`].
pub struct Implementations;

#[async_trait]
impl Services for Implementations {
    async fn build(&self, shared: &Shared) -> Result<Box<dyn Service>, String> {
        #[cfg(feature = "worker-batch")]
        if shared.name == ServiceName::Worker {
            return worker::build(shared).await;
        }
        if matches!(
            shared.name,
            ServiceName::Frontend | ServiceName::InternalFrontend
        ) {
            return frontend::build(shared).await;
        }
        if shared.name == ServiceName::Matching {
            return matching::build(shared).await;
        }
        if shared.name == ServiceName::History {
            return history::build(shared).await;
        }
        Err(format!(
            "not implemented in the Rust server: {}",
            shared.name
        ))
    }
}
