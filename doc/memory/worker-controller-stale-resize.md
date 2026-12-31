# Stale resize retries overwrite newer capacity

[Focused Actions 53040737978](https://github.com/auenkr/temporal-rs/actions/runs/53040737978)
passed on 604c3481a4c9e71bcfe4de0a2eb11b572941706f from 0c6c5cb94.
Dispatch deployment-provider.yml with controller_lifecycle=validation and
public_delete=false. [Artifact 18360389088](https://github.com/auenkr/temporal-rs/actions/runs/53040737978/artifacts/18360389088)
includes rust-go/resize.tsv, provider.log, resize.pb, resize-stale.pb and
runner formatting. Go 6f1263af4e13f70502187053004d4680d582e043 pins
auto-scaled-workers 782664acf475.

The [fixture](../../evals/worker/testdata/deployment_resize_test.go) first
repeats the [ordered control](worker-controller-ambiguous-resize.md).
Four writes changed capacity twice. In the second run, after each initial
write lost its response and Temporal scheduled attempt two, the harness
stopped the original Worker. An independent writer committed four and
the observer read back four before starting the replacement.

- Rust applied seven. Pinned Go Activities.UpdateWorkerSetSize retried
  seven, overwriting four. The workflow waited for an observer signal
  before scheduling the next resize, allowing a direct read of seven.
- Go applied two. Rust PID 25660 retried two, overwriting four. The
  observer read back two after workflow completion.

All six writes changed state. Both second attempts succeeded following
retryable UpdateWorkerSetSizeFailed failures. The Go replayer accepted
both histories. The passing test explicitly reproduces stale overwrites.

Pinned Go and the scoped Rust activity both send absolute sizes without
a generation or conditional write. No scoped discrepancy was found.
A read before writing cannot close a concurrent write race. Rejecting stale
plans needs a provider-enforced ordering condition or coordinated writers
that exclude superseded retries. The independent writer is synthetic.
This does not establish that a single production controller issues
overlapping plans. No production or shared polling changes, AWS access
or provisioning were involved.
