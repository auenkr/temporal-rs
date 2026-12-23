//! Private stand-ins for shared Go packages that other crates own and that are not on main yet.
//! Each one follows the interface of its replacement, so that removing it only changes imports.
//! `doc/memory/history.md` lists them.

pub mod namespace;
pub mod persistence;
pub(crate) mod search_attributes;
pub(crate) mod version_history;
pub(crate) mod worker_versioning;
