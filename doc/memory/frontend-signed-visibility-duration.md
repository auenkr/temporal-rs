# Signed durations in standalone visibility lists

Pinned Go computes execution_duration in chasm/lib/activity/frontend.go
and chasm/lib/nexusoperation/frontend.go with durationpb.New applied to
CloseTime.Sub(StartTime). Missing or Go-zero timestamps suppress the
duration. Equal timestamps produce a present zero. Reversed timestamps
produce a signed duration, and time.Time.Sub saturates at the signed
64-bit nanosecond bounds.

At 6128db44a the Rust Frontend's shared times helper converted the
difference to std::time::Duration. Negative differences failed conversion
and became absent. Positive differences beyond Go's duration range could
also exceed Go's result. The fix uses the existing signed Go duration
encoder after saturating the difference. It changes only list response
construction for standalone activities and Nexus operations.

## Reproduction

Use the focused live_business_ids Actions job with CHASM_TERMINAL=true
and EVALS_SIGNED_DURATION=true on the disposable PostgreSQL fixture.
Leave CHASM_RUST_HISTORY false to isolate the two production Frontends
against one Go History. First verify the normal terminal list, count and
division controls. For each Frontend, the fixture changes close_time for
only the two known terminal visibility rows, guarded by namespace, run,
start and previous close timestamps. It requires exactly one update per
row and restores each original timestamp with the reverse condition.

The eval expects the original complete list messages with only close_time
and execution_duration changed. A skew of -1.250001 seconds exercises
negative seconds and nanos at PostgreSQL microsecond precision. This
models stored timestamps and does not reproduce a physical clock jump
or change History state. The Rust unit test adds absent, Go-zero, equal,
positive, negative and both overflow cases.

[Focused run 52981816935](https://github.com/auenkr/temporal-rs/actions/runs/52981816935)
used verification commit 800e1161f to check out 4759c09c0. Go and Rust
each returned -1.250001s for both activity and Nexus list entries. Both
restores, ordinary terminal comparisons, the signed_visibility_duration
unit test, Rust and Go formatting checks and Go vet passed.
