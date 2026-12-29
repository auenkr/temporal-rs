# Server loss during an SDK activity

On top of `0a46cdd93`, take `eee0ae66d` and the manual-only cleanup together.
Select `activity_crash=true` in Temporal live SDK rollback. This implies
SIGKILL. With that input off, `crash` selects the existing signal-wait
crash or graceful handoff. Those two controls were not rerun here.

[Actions 52464072302](https://github.com/auenkr/temporal-rs/actions/runs/52464072302/job/162299675019)
passed at `eee0ae66da81054e3e68f1240b0e88d0301d922e` via a temporary
branch-only push trigger. [Artifact 18120587647](https://github.com/auenkr/temporal-rs/actions/runs/52464072302/artifacts/18120587647)
has digest `sha256:cd2d29f1b874e27b9da034f87fd1a7d625ed0c5a570998f7fb3711ecdef6503c`.
Pinned Go was `6f1263af4e13f70502187053004d4680d582e043`.

| Service | Go killed | Rust killed | Go recovered |
| --- | ---: | ---: | ---: |
| Frontend | 22347 | 22522 | 22580 |
| History | 22698 | 22880 | 22997 |
| Matching | 23181 | 23378 | 23454 |
| System Worker | 23618 | 23791 | 23825 |

The Go SDK v1.51.0 worker intentionally fails attempt one. Attempt two
blocks inside Retry until the public client verifies recovery. Each
live arm records both callback identities and the return in
`live/<id>-{attempt-1,attempt-2,return}.json` as workflow ID, run ID,
activity ID and attempt. Before killing the service the launcher checks
the second callback and absence of a return. On both sides of each death,
`live/<id>-{before,after}-open/describe.json` showed a single started Retry
with activity ID 14 and attempt 2. The checker derives the ID from history.
Retryable starts can be buffered until completion, so open history must
contain the schedule and no completion. Final history must preserve both
prefixes, link schedule, start and completion, and decode to
`<id>/attempt-2`. The child and continuation produced the expected result.

All eight replacements matched the all-Go baseline on application event
order and outcomes. Five independent arms closed 45 distinct runs and
passed 170 rejection controls, including 64 mutations of pending ID,
attempt, state and completion timing. Round three ran after rollback.
Only held activities use 60s start-to-close and 75s schedule-to-close.

Database names, result rows and final history layout remain compatible
with separate SQL reconciliation. Persistence here is observed through
public reads and final histories. Direct SQL, application worker loss,
lost completion replies and simultaneous failures remain outside scope.
Only the History arm replaces the History process. The system Worker
uses the isolated worker-batch configuration.
