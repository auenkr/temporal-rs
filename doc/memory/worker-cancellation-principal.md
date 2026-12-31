# Can a public cancellation link identify the originating Worker?

The current batch protocol does not bind a cancellation to an authenticated Worker or a particular batch execution. Keep the [linked ledger](worker-linked-cancel-recovery.md) diagnostic only. Do not convert its matches into Worker successes.

## Live negative control

[Focused Actions 52909915053](https://github.com/auenkr/temporal-rs/actions/runs/52909915053/job/163804612608) at `1632a5b07cc28cfa79ec4dac1e080539899047b9` used `worker-recovery.yml` with `principal_probe=true`. The fixture explicitly enabled both `frontend.enablePrincipalHeader` and `frontend.enablePrincipalPropagation`. It retained the existing unauthenticated Go Frontend and Go History and replaced both the system Worker and the coordinator after three cancellations with two checkpointed successes. Each trial read twelve cancellation request events from public history, including an excluded control. The competitor used the same identity and reason and a different request ID.

| Source to replacement | Competing member | Raw successes | Diagnostic links | Events with principal |
|---|---|---:|---:|---:|
| Go to Rust | No | 10 | 11 | 0/12 |
| Rust to Go | No | 10 | 11 | 0/12 |
| Go to Rust | Yes | 9 | 10 | 0/12 |
| Rust to Go | Yes | 9 | 10 | 0/12 |

All four strict count comparisons remained false. Zero authenticated credits follow from the absence of a principal in all 48 events. The probe asserts this negative control and flags any change for reassessment. It did not exercise a custom authenticated deployment.

## Where the binding is missing

* Go `service/worker/batcher/activities.go` and Rust `crates/temporal-worker/src/batcher/operations.rs` copy the submitted cancellation identity and reason. The stable request ID identifies the job ID, operation and target pair. It does not encode the batch run or Worker principal. Poller identity on an activity start cannot prove who sent a separate cancellation RPC.
* The eval cluster starts services with `--allow-no-auth`. Go's noop authorizer allows requests without returning a principal. The interceptor in `common/authorization/interceptor.go` can propagate a principal returned by an authorizer. History's `closeTransactionStampPrincipal` in `service/history/workflow/mutable_state_impl.go` needs that principal in context. Enabling propagation alone cannot supply it.
* Go's internal Frontend uses `NewInternalClaimMapper` in `temporal/fx.go`. Its shared `temporal/internal` identity in `common/authorization/claim_mapper.go` and `principal.go` cannot distinguish a specific Worker, batch job or execution attempt. This is a source finding. The live probe used the ordinary Frontend.
* The eval adapter selects a ledger run from fixture state and matches deterministic IDs. A matching link is durable, but an identical request from another caller is indistinguishable at that boundary. Existing unlinked history cannot be retroactively attributed.

## Required contract

A trusted acceptance path must authenticate a Worker and verify its authority to act for the exact namespace, batch workflow and run, operation, target workflow and run. It must resolve the authorized ledger run from durable state, reserve the attribution field against other writers, and persist the verified binding with the winning cancellation event. A shared service role alone does not identify an assignment. Replacement Workers need their own verified assignment to the same batch run. The recovering coordinator must validate the original winning event against the exact manifest and ledger run, reject missing or conflicting evidence, and deduplicate credits by operation and target across attempts. Protect manifest and credit writes as well. Until both implementations provide this contract, the strict count remains unresolved.
