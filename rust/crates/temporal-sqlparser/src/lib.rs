//! The part of `github.com/temporalio/sqlparser` (a fork of the Vitess parser, Apache 2.0) that
//! Temporal's queries use: one SELECT from one table.
//!
//! Accepted queries, their formatting and syntax error texts are the same as Go's. What Go parses
//! and this crate does not is refused with [`ParseError::Unsupported`]: other statements, UNION,
//! joins, lists of tables, derived tables, index hints and the functions `case`, `cast`,
//! `convert`, `substr`, `match` and `values`. No Go caller accepts these after parsing.

mod ast;
mod format;
mod keywords;
mod parser;
mod token;

pub use ast::*;
pub use parser::{ParseError, parse};
