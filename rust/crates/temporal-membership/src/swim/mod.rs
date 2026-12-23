//! The SWIM gossip protocol as spoken by ringpop-go.

mod core;
mod heal;
mod join;
mod member;
mod messages;
mod node;

#[cfg(test)]
pub(crate) use member::membership_checksum;
pub use member::{Labels, Member, Status};
pub use node::{Node, Options, SwimError};
