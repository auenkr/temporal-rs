# Equal-sized current reassignment after revision-one takeover

[Focused Actions 52999138997](https://github.com/auenkr/temporal-rs/actions/runs/52999138997)
passed on e7faa0a7c7716c32adb267c9dd75c8816877d0ce with pinned Go
6f1263af4e13f70502187053004d4680d582e043. Select `legacy_switch=current-equal`
in deployment-provider.yml with other defaults. Each job seeds revision-one
workflows in Go and compares Go and Rust replacement Workers. Both changed
versions propagate the same two shared queues. The disposable History overlay
orders real revision 3 signals before lease acquisition without changing payloads.
The parent continues into revision two with both acknowledgements pending.

- [Serial](https://github.com/auenkr/temporal-rs/actions/runs/52999138997/artifacts/18345460596)
  delivers next first and releases current after the parent commits its closure.
  Both owners recorded two acknowledgement runs with zero failed tasks. Only
  current remained pending after the first, then neither. Both replayers
  accepted all 16 histories.
- [Collision](https://github.com/auenkr/temporal-rs/actions/runs/52999138997/artifacts/18344672379)
  holds the close request until current is buffered. Next arrived at event 3
  for Go and 4 for Rust. Both histories show UnhandledCommand at 7, current
  at 8, exactly one successful recovery task by the replacement owner and
  continue-as-new at 21 with no pending revisions. Both replayers accepted
  all 14 histories including the rejected closures.

This reproduces the mechanism of the [earlier ramp race](worker-deployment-equal-acks.md)
with different event numbers. The [original spontaneous failure](worker-deployment-legacy-switch.md)
at event 13 lacked the buffered event, so its precise trigger remains unproven.
Both schedules converged on provider.next current and provider.build ramping
at 25% in the parent and Matching, protected both active builds from deletion
and drained provider.current. Only the injected collision requires one specific
failed task. Ordinary runs still reject all failures. No scoped divergence
warranted a runtime change. Capacity remains 100 and shared polling stays off.

[Initial instrumentation run](https://github.com/auenkr/temporal-rs/actions/runs/52997175773)
timed out in the Go controls because History's isolated environment omitted
the switch role and the gate expected build. Forward the role alongside the
schedule when reusing this overlay. Gate timeouts fail the job.
