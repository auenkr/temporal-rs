# Batch 16 integration evidence

[Batch 15](combined-replay-recovery-integration.md) was promoted: `origin/main` is `fa7070bd3f97ced96f928823a72f8f578e4e369f`. Batch 16 branch `wip/combined-fa7070bd3` is `0172717ce4c1ad338dd45c739a0288d63419e658`, tree `7dd5b0ea239b925247122ba26d253c18b2e46ed2`, Go `6f1263af4e13f70502187053004d4680d582e043`. It is a fast-forward of main. This note is outside the candidate.

## Integration boundaries

Each prior tip was an ancestor of its new tip. The applied ranges were compared line by line with the integration commits.

* Cassandra `e13b76d6a..6ecdf529b`, visibility `b6a5dd454..c2b4b41b2`, Frontend `c49224d9a..e45d74fa5`, scheduler `605f2e6db..c54b7b9fd`.
* Differences were formatting, two source-branch push triggers left out and the merged Evals scenario list. No manual scenario from either parent was lost. `scheduler_claim_owner_tls` was added.
* Later source tips (`d187cb434`, `309f88fc2`, `5e64cf70d`, `a67343a02`) are not in this batch.

[Preflight](https://github.com/auenkr/temporal-rs/actions/runs/53190263203) passed formatting with an empty patch, strict workspace and Worker feature Clippy, the scheduler chain build, Go vet and tests, and the role, RPC and CHASM inventories. An [earlier preflight](https://github.com/auenkr/temporal-rs/actions/runs/53189190025) on parent `d8f2e9421` passed Go vet and tests, then failed its clean tree check because the formatter had changed files. The candidate commits that formatting.

## Integrated comparisons

Every run below passed on attempt one. No run was dispatched or retried during takeover from the previous worker.

* [Cassandra startup and Frontend drains](https://github.com/auenkr/temporal-rs/actions/runs/53190267723), driver `a1a0d2093` with every checkout pinned to the candidate. Store recovery after lost replies, startup without authentication and startup with password and TLS passed. Six SQL jobs (MySQL and PostgreSQL by Go, Rust and control Matching) each reported 33 drain deadline runs and three active drains with none remaining.
* Cassandra stores and History: [metadata](https://github.com/auenkr/temporal-rs/actions/runs/53190320444), [one node](https://github.com/auenkr/temporal-rs/actions/runs/53190317429), [three nodes](https://github.com/auenkr/temporal-rs/actions/runs/53190313902), [replicas lost in flight](https://github.com/auenkr/temporal-rs/actions/runs/53190310794). The three-node run reconciled four uncertain queue writers after write timeouts.
* [Dual visibility](https://github.com/auenkr/temporal-rs/actions/runs/53190307679) passed the live comparison and all four check jobs. The batch 15 delete retry failure did not recur. One pass does not show that discovery flake is gone.
* [Scheduler owner mTLS](https://github.com/auenkr/temporal-rs/actions/runs/53190304430) passed success Go to Rust and failure Rust to Go on PostgreSQL. Both denied the wrong role and a stale owner, rejected altered grant input and completed one target with its original payload. Each side ran one iteration. Rust History took 1.32 times as long as Go in both, which is one sample each and not a performance result.

## Full matrix

[CI](https://github.com/auenkr/temporal-rs/actions/runs/53191669669) passed the workspace checks, both builds, baseline and seven Rust combinations. Its unit logs total 2250 passed, 0 failed and 128 ignored. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53191669669/job/164731198397) reported 23 sets of 22 passing scenarios.

Four lanes logged “Not enough hosts to serve the request” on worker polls in the first seconds after startup. The pollers recovered.

## Artifact verification

All 15 archives are unexpired and match the SHA-256 digests GitHub reports. Thirteen belong directly to the candidate (ten CI, two scheduler, one visibility) and two to preflight driver `12c94e467`. Thirteen were also integrity tested and extracted. The two server binary archives were checked by digest only. Zero-byte files inside archives are markers, empty stderr and clean formatting patches.

All 34 executed job logs record the full candidate SHA. The 11 driver jobs checked out that SHA explicitly and the others were dispatched at it. No log contains a failed test, panic or Actions error.

## Remaining limits

* Ignored unit tests were counted, not reviewed.
* Scheduler grants remain behind `eval-scheduler-chain`. The mTLS case covers PostgreSQL and two outcome directions only.
* Cassandra and drain checks used disposable fixtures with sequential owners. They do not certify concurrent owners or separate failure domains.
* The limits in the batch 15 note still apply unless listed as covered above.
