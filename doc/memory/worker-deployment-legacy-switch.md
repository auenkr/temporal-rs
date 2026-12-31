# Revision-one deployment switches across Worker takeover

Starting at 2de7688f5, use the focused deployment-provider workflow with
`legacy_switch=ramp` or `current` (or `both` for separate jobs). The default is
`none`. Pinned Go 6f1263af4e13f70502187053004d4680d582e043 creates revision-one
workflows with provider.current serving, provider.build ramping at 25% and
provider.next inactive. Replace the Worker with Go for the control or Rust for
the comparison. The persisted marker selects the old protocol through the
switch even after restoring revision-two defaults.

For these non-compute deployments, check missing queues against the current
version before activating the incoming version. Sync the incoming version
before demoting the outgoing one, with distinct recorded request IDs and a
single pending routing revision. Keep the legacy version-data revision stable.
The fixture checks the parent and Matching routing, the untouched summary,
deletion protection for both active builds, summary and propagation signals,
owner identities, natural drainage after continuation and closed-history replay.
It uses update-based demotion. This does not cover signal-mode legacy switches,
traffic distribution or missing-queue rejection. Capacity stays at 100 and
shared polling stays disabled.

## Focused evidence

[Initial run](https://github.com/auenkr/temporal-rs/actions/runs/52992424472)
on 54ea96eb6 used the original boolean input `legacy_switch=true`.

- [Ramp job](https://github.com/auenkr/temporal-rs/actions/runs/52992424472/job/164078126822)
  passed with both owners. Current stayed unchanged, next ramped at 50% and
  build drained. Both replayers accepted seven histories per owner
  (artifact 18341437524).
- [Current job](https://github.com/auenkr/temporal-rs/actions/runs/52992424472/job/164078127329)
  passed the Go control. Rust reached the expected routing and drainage but
  the strict history check caught UnhandledCommand at parent event 13 in
  c84e37db-748a-4f78-8d19-c36b4a0bf8a4 (artifact 18341363204). Rust replay
  was skipped. The exact buffered event was not captured. See
  [equal acknowledgement timing](worker-deployment-equal-acks.md) for related
  closure failures on both implementations.

[Current-only run](https://github.com/auenkr/temporal-rs/actions/runs/52994957724)
on bf5a7d504 passed with `legacy_switch=current` (artifact 18343102248).
Both owners made next current, preserved build at 25%, protected both active
versions and observed the former current move from Draining to Drained.
Go and Rust replay accepted all 14 histories. The runner produced no formatting
patch.

This fixture adds 24 incoming-only queues to the two shared queues. It checks
two writes followed by two propagation checks for the incoming batches of
25 and 1, and one write and check for the outgoing version. This changes
acknowledgement timing while retaining the strict workflow-task failure check.
It does not establish that equal-sized propagation is race-free. No runtime
logic changed between runs. The ramp job was not repeated after the fixture
and workflow selector changes.
