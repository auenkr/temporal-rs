# Rust Worker single-attempt ECS loopback dispatch

The [Worker adapter](../../rust/crates/temporal-worker/src/deployment/ecs_loopback.rs)
is compiled only with `ecs-loopback-eval`. A caller must explicitly register
it on a private registry with a loopback socket and an existing claim
directory. It accepts the scoped `UpdateWorkerSetSize` activity, a fixed
region and cluster, and two fixture services. No ordinary controller, shared
queue or production provider registration enables it. It sends unsigned
ECS-shaped JSON to the fake endpoint. It has no AWS credential path.

## Boundary

Before sending, the adapter exclusively creates the target's pending file,
records the operation and desired count, then syncs the file and directory.
The target key excludes activity and attempt so a new activity cannot bypass
an older claim. A fresh process sees the same file. The HTTP client disables
proxies, redirects and retries. Any send failure, unsuccessful status or
missing or mismatched service acknowledgement retains the claim. Only a
matching direct HTTP acknowledgement removes it. There is no readback or
timeout unlock. Failure after creating a claim can also strand an unsent
operation. This errs toward indefinite blocking.

The fixture assumes a trusted shared directory on a filesystem supporting
exclusive create and sync. Separate disks, directory loss, a second dispatcher
using another path or out-of-band deletion break that assumption. A successful
fixture acknowledgement is meaningful only under its single-send contract.
An ambiguous result requires authoritative terminal evidence or provider-side
ordering before recovery. This is no production ECS completion guarantee.

## Comparison method

The [Go harness](../../evals/worker/testdata/controller_ecs_loopback_test.go)
runs the [pinned Go controls](worker-controller-ecs-loopback.md) and Rust
against the same HTTP handler inside a loopback-only network namespace.
Each Rust delivery launches a new process and dispatches a synthetic activity
through `Registry::dispatch_for_test`. Attempt two reuses the original activity
identity. Further attempts use distinct IDs. The test also checks the pending
file contents, exercises a second service twice, and tries a new activity
after the simulator drains. This tests Worker registry dispatch across process
restarts without running a Temporal poller or a server-scheduled retry.

## Focused evidence

[Actions 53057371082](https://github.com/auenkr/temporal-rs/actions/runs/53057371082)
passed at `bd14eb61dffae0fead228eb819a1252ba3109950` from `6094675d3`.
Select `controller_lifecycle=ecs-loopback` in `deployment-provider.yml`.
The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53057371082/artifacts/18368575341)
contains `ecs.log`, `modules.txt` and the applied runner formatting patch.

| First request | Pinned Go default | Go one attempt | Rust opt-in |
| --- | --- | --- | --- |
| Delayed | Two sends, late seven overwrote four | One send, blocked | One send, blocked |
| Applied before lost response | Two sends, four survived | One send, blocked | One send, blocked |

The endpoint saw only `[7]` for the affected Rust target in each case.
Six fresh Rust processes per case exercised original, retry, new activity,
two independent writes and post-drain activity. Each independent target
received `[4, 2]`. Rust made zero status reads. Both original claims stayed
byte-for-byte unchanged, including after the fake service drained.
