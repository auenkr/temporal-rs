# Reusing full dispatches on main

Only a push to refs/heads/main asks for reuse. The affected job uses the
read-only Actions API to look up the latest ci.yml workflow_dispatch at the
pushed SHA. It checks the workflow ID and path, repository and head repository
IDs and names, exact commit and referenced local evals-matrix revision.
The candidate must be completed successfully on attempt one. A final lookup
checks for a concurrent rerun. A pending, failed or ambiguous newest dispatch
falls back to full work even if an older dispatch passed.

The runs API does not expose the full input. The proof requires the successful
namespace cleanup comparison gated by inputs.full, all workspace and Go checks,
both eval builds, eight lanes with their attempt-one publication steps and the
final combination verifier. All twelve jobs must pass. The only skipped job
permitted is the unused affected selector. The three baseline-only steps must
pass on baseline and can be skipped in the seven swaps. A missing, duplicated,
truncated or unexpected job set fails the proof. Reruns are excluded because
GitHub can carry jobs forward with a new attempt number.

The selector writes a positive output only after verification and links the
dispatch in the run summary. Errors, missing output or a failed selector
cannot enable reuse. Main still runs the API pin and dependency checks,
workspace build, Go server/tools and harness builds, both Rust release
variants and their binary comparison. Existing main-only cache saves run
under the trusted main ref. The lookup consumes metadata only. It does not
download or promote branch artifacts. On a hit the repeated formatting,
Clippy, workspace tests, Go harness checks, protobuf comparison, eval lanes
and aggregate verifier are omitted. Other events and component workflows
keep their existing selection rules.

When changing CI jobs or step names, update the required inventory in
`.github/scripts/reuse_ci.py` and repeat the proof. Dispatch
`evals-attempt-proof.yml` with reuse_sha set to a known full dispatch
commit. Leave it empty for the original failed-attempt proof.

[Focused proof 52813603608](https://github.com/auenkr/temporal-rs/actions/runs/52813603608)
on 80d819efb linted all three workflows and accepted the actual API records
from [full dispatch 52804406541](https://github.com/auenkr/temporal-rs/actions/runs/52804406541)
at 8e010e3354ef88b4b5b22e78ffc011abae32b6fc. It simulated main output and
rejected non-main events, missing API data, wrong repository, SHA, workflow,
event or attempt, a rerun race, partial selection, missing and duplicate jobs,
skipped checks and missing required steps. No main push, cache publication
or full CI run was performed for this proof.

## Binary uploads on a reuse hit

[Main push 52938731091](https://github.com/auenkr/temporal-rs/actions/runs/52938731091)
at c538e28b6 selected reuse after [dispatch 52935554730](https://github.com/auenkr/temporal-rs/actions/runs/52935554730).
Formatting and Clippy were skipped while the workspace build ran.
The [previous main push](https://github.com/auenkr/temporal-rs/actions/runs/52931595075)
at b94b88295 also skipped the lanes and verifier but uploaded bin-go
(149,090,448 bytes in 10 seconds) and bin-rust (97,060,279 bytes in
7 seconds). These steps run in separate jobs, so their times do not
add up to a wall-clock saving.

Only the lane job downloads bin-* in this repository. Commit 250c745f5
gives both upload steps the same condition as the lane. A verified
main push now omits those two three-day archives. Anyone needing the
archives should use the original dispatch while it is retained. A full
dispatch, manual matrix run or fallback still publishes both binaries.
No branch binary is imported into main. The release variant comparison,
cache producers, API pin, farmhash check and workspace build stay active.
The workspace and release build jobs populate distinct main caches.
A dispatch on an integration branch cannot publish them under the main ref.

[Focused proof 52938990878](https://github.com/auenkr/temporal-rs/actions/runs/52938990878)
passed at 250c745f5. Actionlint checked the three workflows. The selector
accepted 52935554730 and rejected the negative controls. The workflow
structure check confirmed both uploads follow the lane condition and
the preceding build and cache steps remain unconditional. The proof
did not push main, publish caches or run the full matrix.
