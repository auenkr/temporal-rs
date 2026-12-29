# Parent-close Worker identity

Runtime and eval pick `d3c545bff` on `2c4de4e0e`. Keep the separate
registration check and any preflight or drain changes during integration.
The constructor now requires the Worker membership address after the
namespace. Supply it in any additional fixtures introduced on other branches.

Go `6f1263af4e13f70502187053004d4680d582e043` passes membership HostInfo
from service/worker/service.go to parentclosepolicy/processor.go.
getWorkerOptions uses temporal-system@ followed by HostInfo.Identity().
The address implementation in common/membership/hostinfo.go returns the
advertised service address. Rust's monitor.host_info() likewise uses
the broadcast IP and service port. The server now passes shared.host.address()
to Global::isolated. Only the dedicated processor overrides the namespace
manager identity. Empty addresses fail construction.

The scoped selector, parent enablement, registry validation, namespace
allocation, leases and drain sequence remain unchanged. Equal identities
at the same endpoint across process restart are expected. Use binary,
PID, namespace, queue and event checks together to attribute ownership.
An identity string alone cannot prove exclusivity or task completion.

The separate scoped SQL relay fixture at `a62945ef9` expects the old
PID-based owner. When combining it with this runtime, update the live
processor expectation to the advertised Worker address while retaining
its PID and namespace checks. Preserve historical evidence under its
original revision. That fixture is absent from this base.

## Disposable Actions evidence

[Job 162546154283](https://github.com/auenkr/temporal-rs/actions/runs/52537420933/job/162546154283)
passed on `9cb95e9e2`. The isolated options test used two namespaces and
IPv4 and bracketed IPv6 addresses. The live comparison used Go Frontend
and Matching, replaced Go History with Rust while the Worker was stopped,
then started Rust Worker. Incoming scoped work remained pending at both
checks before startup. Executable paths, service arguments and PID changes
were checked in addition to public event histories.

Go processor run `0e202f3f-3cae-4124-b241-3b62effb6569` and Rust processor
run `40dd636c-3f89-4a93-86a0-37b69d55630a` each recorded two workflow task
starts and completions plus one first-attempt activity start, all using
`temporal-system@127.0.0.1:7239`, and one activity completion. DLQ controls
retained the Go hostname and Rust PID plus namespace owners respectively.

Only the Go to Rust arm ran. The signal used an empty execution list.
Go consumed in temporal-system and Rust in a separate eval namespace.
This verifies identity, pending work and scoped consumption. It does not
establish automatic system polling, concurrent owner exclusion or physical
child termination. Lifecycle and CLI expectations were updated separately
and those suites were not run. The original workflow matrix and triggers
were restored after verification.
