# CI coverage during service integration

The persistence workflow selects `temporal-persistence` and `temporal-persistence-interop`.
Their dependency graph includes the SQL visibility and namespace adapters. The Go suites exercise
the persistence API, including history nodes and tasks. They do not run a history controller or use
the history crate's task serializer. The server startup test in `tests/startup/history.rs` runs
the controller with a real membership monitor and a SQLite database. It checks leases and reads
typed transfer and timer tasks through a second persistence manager. Its engine is a test double.

The branch filters on matching and validation run **before** the dependency check. At ef20d8d,
changes on a different worker branch to a dependency of matching or validation do not start those
Go comparisons. For example, a change to `temporal-common` on an M2 branch is covered by Rust
tests and then by the Go comparisons on main. To require the comparisons before landing, allow
all worker branches and leave the decision to `affected.yml`. For tests using a Go overlay under
`evals/`, include the overlay in the triggers as well. Cargo cannot report it as a dependency.

At ef20d8d the push evals run Go as both baseline and candidate. Manual dispatch can select Rust.
When registering a service, enable a positive Rust candidate in CI and pass the remaining services
to `evals negative -services`. By default that command requires all four Rust services to fail as
unimplemented. When the last service lands, remove the negative step. A successful configuration
comparison or a successful Go-only candidate says nothing about whether the Rust service can be
substituted.
