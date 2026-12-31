# Automatic eviction at the scoped deployment limit

[Focused Actions 52956446505](https://github.com/auenkr/temporal-rs/actions/runs/52956446505) passed on `aaede708833480c4cfdbdb6ad4c32aa498d48c5f` above `44e28f83c`. [Artifact 18326207544](https://github.com/auenkr/temporal-rs/actions/runs/52956446505/artifacts/18326207544) retains six protobuf histories, replay logs and both live runs. Select eviction=true in deployment-provider.yml with other inputs at defaults. The initial Worker and its replacement used Go pin 6f1263af4e13f70502187053004d4680d582e043 and Rust worker-batch in both orders. Go provided Frontend, History and Matching.

## Behavior

The [parent](../../rust/crates/temporal-worker/src/deployment/workflow/parent.rs) tries candidates by creation time with a deterministic version key tie break. Registration and plain explicit creation share the existing deletion path under the caller's update lock. Current and ramping versions fail validation before any delete activity. The version workflow checks drainage and pollers. A failed candidate leaves the summary in place and the parent tries the next. After one successful deletion the parent admits the incoming version. When all candidates refuse deletion the caller gets errTooManyVersions.

Both automatic eviction and the real explicit version-start provider require the scoped registration and deletion opt-ins. The namespace checks, default limit 100, supported range 1 through 100, revision 2 and disabled demotion signals remain. No shared polling was enabled.

## Live and replay checks

The [fixture](../../evals/worker/testdata/deployment_eviction_test.go) filled a limit of three. Both Go → Rust → Go and Rust → Go → Rust preserved the parent chain and routing.

1. While provider.build ramped at 25%, registration tried provider.busy, which had a live poller, then evicted provider.old to admit provider.new.
2. After replacement, promotion made provider.build current. Explicit creation tried busy again and evicted new to admit provider.last. Each evicted version closed, disappeared from Matching and left the parent summary.
3. After replacement back, repeating the same create request succeeded without extra eviction. With pollers on busy and last, both refused deletion. A fourth registration failed at capacity. The final three summaries and routing survived. No delete command targeted provider.build. All six attempts used the server identity and retained drainage checks.

[Initial run 52955252980](https://github.com/auenkr/temporal-rs/actions/runs/52955252980) exposed an incorrect single-run assertion. Deployment updates continue as new. Track FirstRunId and traverse each continuation. Both Go and [Rust](../../rust/evals/deployment_eviction.rs) replayed all six histories containing eviction attempts with a getter returning 100 against the recorded limit of three. Four component tests also passed. The runner formatting patch was empty.

Scope remains limited to the isolated provider. This checks completed-update handovers, not a crash during deletion. Draining candidates, equal timestamps, compute provisioning, live limit reductions below the current count and capacity reached through allow-no-pollers routing updates were outside this comparison.
