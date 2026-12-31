# Pinned deployment protection across drainage refreshes

[Focused Actions 52962324847](https://github.com/auenkr/temporal-rs/actions/runs/52962324847) passed on `8634e9b1f0ea18a4db7754675d3a61c94ec10d49` above `2ca6e8f56`. Dispatch deployment-provider.yml with pinned=true, eviction=true, interrupt=true and public_delete=true. [Artifact 18329053626](https://github.com/auenkr/temporal-rs/actions/runs/52962324847/artifacts/18329053626) includes both provider logs, eight parent histories, replay results and an empty formatting patch. Go pin was 6f1263af4e13f70502187053004d4680d582e043.

The [eval](../../evals/worker/testdata/deployment_eviction_test.go) extends [natural drainage](worker-deployment-natural-drain.md). Register queue-last directly and start a real workflow with a pinned override for provider:last. Leave its first workflow task pending. Polling would introduce an independent eviction barrier through Matching's poller cache. The public visibility count was one before and after the initial check and after the failed capacity request. The parent published a new check time while retaining Draining. Automatic deletion recorded errVersionIsDraining with skip_drainage=false, and Matching retained the version.

Terminate that exact execution and wait for the running pinned count to reach zero. Replace the system Worker again while the subsequent refresh timer is pending. Both timers were observed in distinct version runs and fired naturally. All four visibility activities completed on attempt one.

| Initial check | Refresh | Time between check timestamps | Whole case |
| --- | --- | --- | --- |
| Rust Draining | Go Drained | 180.026 s | 433.53 s |
| Go Draining | Rust Drained | 180.026 s | 433.86 s |

Both parent and Matching reached Drained before the next capacity request evicted last. Current and actively polled versions survived. Both replayers accepted all eight eviction histories. No runtime change was needed. The namespace limit of three remains confined to the fixture, the default stays 100 and shared polling remains disabled.

This covers one pending pinned execution released by termination and one subsequent refresh per direction. Multiple pins, repeated positive refreshes and custom timer settings remain unverified.
