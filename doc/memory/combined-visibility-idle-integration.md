# Batch 12 integration with Elasticsearch workflow visibility and idle queue cleanup

Branch `wip/combined-52050a59d` starts at promoted batch 11 `52050a59d6000f02494306739e541dd0c78eb695` and carries its evidence from `c847f68fc`. The tested candidate is `dc8a42733325e6028d2e5353bd2bfdbf21aa3041`, tree `972d393ed7493c928917e75d3b1541a2df682f10`. Keep this evidence commit separate.

## Source selection

Each left endpoint was already integrated by patch and is an ancestor of its right endpoint. Take only the incremental changes below. No other rollout branch ancestry, prototypes or temporary push triggers are included.

| Area | Incremental range | Focused source evidence |
| --- | --- | --- |
| Supervisor | `ba2a7e435..8c7ecc225` | [lost replies](https://github.com/auenkr/temporal-rs/actions/runs/53096175811) |
| Matching | `f5f934a93..4498e5fae` | [late overload](https://github.com/auenkr/temporal-rs/actions/runs/53093248264) |
| Archival | `e104f44e5..bfcd965f9` | [inventory](https://github.com/auenkr/temporal-rs/actions/runs/53095471863) |
| Visibility | `fee29793e..a9eddf42a` | [single Elasticsearch endpoint](https://github.com/auenkr/temporal-rs/actions/runs/53097332075) |
| Planned rollout evals | `eed395375..f45503eeb` | [idle unload](https://github.com/auenkr/temporal-rs/actions/runs/53095070551) |

Keep both S3 overlays under testdata and update the inventory overlay path. Preserve prior scenario choices and the scheduler timeout when adding the late-overload timeout. The planned transition workflow exposes idle-cleanup, paired-cleanup and the undrained-retry negative probe only by manual selection. Ramp stays the default. Only the two cleanup choices get 55 minutes. The supervisor uses isolated claims and journal databases, sequential owners and explicit fencing. No real AWS or shared polling was used.

## Verification

[Preflight](https://github.com/auenkr/temporal-rs/actions/runs/53145652993) checked out the exact SHA and reproduced the candidate tree. Go formatting, vet and tests, Rust formatting and strict locked all-target workspace Clippy passed. Worker Clippy passed separately for defaults, journal alone, ECS alone and both.

[Elasticsearch](https://github.com/auenkr/temporal-rs/actions/runs/53146583558) passed against a disposable node. Production changes are limited to Frontend workflow visibility. This covers workflow list and count on one endpoint and index. Dual Elasticsearch stores, URL lists, explicit TLS settings, signing, sniffing and health checks remain unsupported. No AdminService or OperatorService parity claim follows from this result.

[Supervisor](https://github.com/auenkr/temporal-rs/actions/runs/53146586487) passed all four loss-window cases. [Idle cleanup](https://github.com/auenkr/temporal-rs/actions/runs/53146589333) passed the manual idle-cleanup scope. The fixture samples a 330-second quiet period and verifies reopen and subsequent delivery. It does not establish a maximum row retention time. The undrained negative probe was left manual.

[Direct S3](https://github.com/auenkr/temporal-rs/actions/runs/53146600916) passed including the inventory case. This push-only workflow used a separate driver `64196cf6dd35a8416e743b5cceb2ebb242ebfc3a` with the checkout pinned to the candidate. The [job log](https://github.com/auenkr/temporal-rs/actions/runs/53146600916/job/164576126831) recorded the exact candidate SHA. GitHub associates the nonempty, unexpired archive with the driver SHA.

[Full CI](https://github.com/auenkr/temporal-rs/actions/runs/53146630988) passed on attempt one. Workspace checks, both builds, baseline and seven Rust combinations passed. The affected selector skipped as expected. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53146630988/job/164588840899) recorded 23 reports with 22 passing scenarios each. All ten CI artifacts, four supervisor outputs, one visibility output and one idle-cleanup output were nonempty, unexpired and matched the candidate SHA.

[Matching late overload](https://github.com/auenkr/temporal-rs/actions/runs/53146592404) passed on attempt one. Its artifact also matched the candidate and was nonempty and unexpired. In total 17 outputs have the candidate SHA and one S3 output has the pinned driver SHA.
