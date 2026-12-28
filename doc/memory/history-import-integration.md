# History import and standby integration picks

`t3/history-import-integration` uses M2 `wip/m2-validity-transitions`
`c026d6b944547546a983773264afe2edcf0d68fd`. M6 confirmed its evidence
base remains `04467fbd5665f69ae740c43f29a7543a1bc8bb6a`; do not move it.
Both have identical import overlay `33874ec17ef7b645129dcf6c0703a0859dd61c73`
and workflow `6424aa851ed13897dedf9cc16b62d079d111b80e`. Neither contains
the isolated validator. The M2 scenario selector does not change standby
launch or executable verification. Recheck these inputs on later bases.

- `492f08d5a` replaces, rather than follows, `a2b622ad2` and `f3454286`.
  Their overlapping delivery edits must keep `deliveryHost` for the four
  captured calls, not the original `host`. The first successful readiness
  delivery precedes structured capture. All five successes check peer,
  listener PID and binary. Keep two active import rows, four passive JSONL
  rows and five console successes. The full matrix, crash, lost-response,
  interrupted and passive state checks remain; retain `import.log` too.
  Do not pick the reduced producer workflows `456c15ad` or `51c875ed`.
- `0b8bba4d` is independent of the producer. For an empty validator base
  it includes the shared workflow and script identical to `78bd9952` plus
  the standalone replay identical to `f4883ae0`. If already at `ad4556808`,
  pick only `78bd9952` and `f4883ae0`; skip either if already present.
  The isolated control workflows are not needed. The pinned replay is
  only for the two retained ZIPs from 52186084166, not a generic validator
  for new PIDs or matrix artifacts.

The original pick audit was source-only. The integrated run below supersedes that limitation.
Archive checks 52188372153 (structured) and 52188147501 (text) remain
separate past results, not evidence for this branch or strict inventory.

## Integrated verification

After the two picks above, take `bc4a2085e` (validator) then `3f9c19b59`
(dependent workflow job). [History import 52189393741](https://github.com/auenkr/temporal-rs/actions/runs/52189393741)
attempt 1 passed all five jobs at `3f9c19b592d04f2d5e8aa9cb4b4a4fc3b4b2edc9`
on 2026-12-28 at 00:03:18 UTC. No individual producer repeats.

| First → second | Job | Archive | Standby PID |
|---|---|---|---|
| Go → Go | 161385280580 | 18009480514 | 33924 |
| Go → Rust | 161385280277 | 18008067108 | 35269 |
| Rust → Go | 161385280609 | 18008731906 | 34212 |
| Rust → Rust | 161385280549 | 18008372205 | 34108 |

Every row passed crash, lost-response and interrupted cold checks `[1 3 4 5]`.
Verifier `161393785081` checked archive digests and provenance, two active
`ImportWorkflowExecution` OK rows at 7234 and four `ReplicateEventsV2`
OK rows at 8234. Five console successes including readiness matched the
structured standby PID and binary before the retained-events marker and
test completion. It rejected incomplete and wrong-revision inputs and,
for both standby owners, wrong peer, inode, PID topology, executable and
transcript PID. The same-run verifier requires four successful matrix
jobs before it runs; external replay requires a completed successful run.

Supplement artifact `18008049826` (`supplement.json`, producer digests included),
Actions SHA-256 `0092ea21af81e48830c093b12fa46644b5506d392bd243de5511e5674846bf08`.
Supplemental only: no strict credit or change to M6's frozen revision.

## Seven-routes integration

At `80aaa0a85` the import fixture already used the verified standby client
after readiness. The full workflow now enables `HISTORY_IMPORT_PROOF` only
for the ordinary import invocation and retains its console log alongside
the structured evidence. The existing recovery cases keep their own
results directories and the four-file formatting check remains in place.
The isolated validator adds state and reapply to the existing families.
The separate pinned archive replay uses only its two original ZIPs.
The dependent verify-import job now uses the shared validator on M2. Run
52189393741 verified the source integration only. M2 has no new strict result.
