# Cancellation chains and scheduler timer handovers

`wip/dec30-cancel-hourly-aa9de3d1f` combines History `fcf637dd7..9ce172824`
and schedule `d4f460ef1..08cc56d3e` above `aa9de3d1f`. Preserve the two
History timeout lint fixes and the scheduler slice assertion. The focused
pending patch case remains alongside pending timers, hourly and due in the
selector, overlay, instrumented build and History-only matrix. The marker
fix, strict Worker gate and shared cache guards are unchanged. See the
[History cases](history-state-requested-cancellation.md) and [schedule
proofs](schedule-selected-handover.md) for separate focused coverage.

The CI API showed zero prior runs before the single [full dispatch](https://github.com/auenkr/temporal-rs/actions/runs/52854729194)
on `951bb4eecfbc7c7c55fc8ca23d9c913e4912f039`. Only workspace formatting
failed. Clippy, builds, tests and both 9,893-message protobuf comparisons
passed. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/52854729194/job/163632259538)
accepted eight lanes and 23 reports with 22 scenarios each over 16 service
configurations. All ten artifacts matched the original SHA and were unexpired.

[Actions formatting proof](https://github.com/auenkr/temporal-rs/actions/runs/52856718066/job/163627746068)
formatted the original checkout and passed cargo fmt --all --check. Its
patch touched six scheduler files. Corrected commit
`72c2e3196a86462be22bb3df909c95fd2edbc0c4` matches the runner's tree
`32f6749e26b920a66bcbb9236172dbf92b81b0be` exactly. No repeat full run
was dispatched. Neither SHA is eligible for main reuse from these runs.
