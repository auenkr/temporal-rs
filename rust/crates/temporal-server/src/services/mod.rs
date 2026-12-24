//! The services that this binary can run.

pub mod frontend;
pub mod history;
pub mod matching;

use async_trait::async_trait;
use temporal_membership::ServiceName;

use crate::startup::{Service, Services, Shared};

/// Services that have a Rust implementation. Extended as milestones M4 to M7 land.
pub const IMPLEMENTED: &[ServiceName] = &[ServiceName::Frontend, ServiceName::History, ServiceName::Matching];

/// Creates the services in [`IMPLEMENTED`].
pub struct Implementations;

#[async_trait]
impl Services for Implementations {
    async fn build(&self, shared: &Shared) -> Result<Box<dyn Service>, String> {
        if shared.name == ServiceName::Frontend {
            return frontend::build(shared).await;
        }
        if shared.name == ServiceName::History { return history::build(shared).await; }
        if shared.name == ServiceName::Matching { return matching::build(shared).await; }
        Err(format!(
            "not implemented in the Rust server: {}",
            shared.name
        ))
    }
}
