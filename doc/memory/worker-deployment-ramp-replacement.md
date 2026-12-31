# Versioned ramp replacement during system Worker takeover

[Focused Actions 52970573941](https://github.com/auenkr/temporal-rs/actions/runs/52970573941) passed at `1d4b0ac35de56b22b9ea7458a373365cfdb42791` above `30b079540`. Dispatch deployment-provider.yml with replace_ramp=true and other inputs at defaults. [Artifact 18332309080](https://github.com/auenkr/temporal-rs/actions/runs/52970573941/artifacts/18332309080) contains both provider logs, namespaces, six histories and replay output. The runner formatted one Rust call before building. Commit `fb0ac07ae` applies that exact patch. Go pin was 6f1263af4e13f70502187053004d4680d582e043.

The [scoped parent](../../rust/crates/temporal-worker/src/deployment/workflow/parent.rs) previously rejected replacing an existing versioned ramp. With unversioned current and the dedicated drainage provider, it now follows pinned Go setRamp. Apply the new version's sync first, then sample the recorded demotion decision, commit the signal path's routing and track the old build's propagation separately. Use the ramp update timestamp for deactivation. Current-version change time can be absent or stale. The default limit remains 100, shared polling stays disabled and the signal flag still defaults to false.

The [eval](../../evals/worker/testdata/deployment_demotion_test.go) registers build and next on provider-a and provider-z. It starts a workflow pinned to the original 25% ramp and replaces the system Worker before setting next to 50%. Both chains kept the same Go Frontend, History and Matching processes and the same first run IDs for the parent and both versions.

- Go → Rust → Go → Rust took 373.32 seconds. Rust PID 23915 owned replacement, Go checked the positive count and Rust PID 25872 completed drainage.
- Rust → Go → Rust → Go took 372.66 seconds. Go PID 28034 owned replacement, Rust PID 28089 checked the positive count and Go PID 29990 completed drainage.

Activation completed before the single demote-version signal. Both version workflows propagated revision 2 to both queues with the same routing payload. Each build acknowledged once and pending revisions cleared. The old build stayed Draining while visibility counted one pinned execution. After terminating that run and observing zero, the next three-minute refresh marked it Drained. Both queues and the parent retained next at 50%. Go and Rust replayed all six captured histories with the signal getter disabled.

This verifies routing state and ownership with an unversioned current. It does not measure traffic distribution or exercise versioned-current missing-queue policy, the flag-off update fallback, failed activation or failed delivery.
