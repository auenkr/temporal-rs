# Launch recovery with fresh Worker storage

[Focused Actions 53037370370](https://github.com/auenkr/temporal-rs/actions/runs/53037370370)
passed on a64453840348b1bb4cfcbe3b328aacdd35a91ec9 from 16777a8cd.
Dispatch deployment-provider.yml with controller_lifecycle=validation and
public_delete=false. [Artifact 18359638381](https://github.com/auenkr/temporal-rs/actions/runs/53037370370/artifacts/18359638381)
includes rust-go/provider-effects.tsv, provider.log, launch-crash.pb,
launch-replay.log and runner formatting. Earlier run 53036813556 failed
compilation because TCP timeouts require std::time::Duration.

The [loopback provider](../../evals/worker/testdata/deployment_effects_test.go)
owns a private ledger outside Worker scratch directories. Only the endpoint
is passed to Workers. Exclusive file creation is the effect and duplicate
detection uses the same operation. The provider syncs the file and directory,
returns success, then waits for the Worker to confirm receipt. Before killing
the blocked Worker, the harness checks the provider receipt and Temporal's
STARTED state for attempt one. The harness removes each killed Worker's
HOME and TMPDIR and checks its successor's directory is empty.

Crash run 01a2cdef-9191-7a74-941e-57f3d02d86fe used scratch directories
005, 006 and 007. Rust PID 26235 committed a. Go PID 26375 retried a as
a duplicate and committed b. Rust PID 27344 retried b as a duplicate.
Both retries followed start-to-close timeouts and reproduced the expected
launch key. Four requests caused two effects. Including both controls,
12 requests produced six effects. Go and Rust replayed all three histories.

This supersedes the [shared storage fixture](worker-controller-launch-crash.md).
The provider runs in the harness on the same runner. Isolation is by fresh
Worker directories and TCP access, without separate host or filesystem
sandboxes. Provider loss and external side effects remain untested. No
runtime changes were necessary. Shared polling remains disabled. No cloud
access or provisioning occurred.
