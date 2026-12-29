# SDK canary recovery after abrupt service loss

On `f7704a59e`, use `1fb716a15` together with the follow-up that restores
manual-only operation. Select **Temporal live SDK rollback** with
`crash=true` for SIGKILL. The default is still graceful shutdown.

[Actions 52462087241](https://github.com/auenkr/temporal-rs/actions/runs/52462087241/job/162293165628)
passed at `1fb716a15abe02364a52c7cc0e12d24bacb5f460` using a temporary
push trigger restricted to the isolated evaluation branch. The final
workflow removes that trigger. [Artifact 18120032671](https://github.com/auenkr/temporal-rs/actions/runs/52462087241/artifacts/18120032671)
has digest `sha256:f95cff84aef38843d89d6905057f6e6470fe6aed14337b97b7611680d3aa0682`.

| Selected service | Killed Go PID | Killed Rust PID | Recovered Go PID |
| --- | --- | --- | --- |
| Frontend | 24010 | 24146 | 24205 |
| History | 24364 | 24522 | 24641 |
| Matching | 24843 | 25025 | 25102 |
| System Worker | 25303 | 25459 | 25497 |

Each role had its own disposable PostgreSQL cluster. The first root waited
for a signal when the Go service died and Rust took over. The second waited
when Rust died and Go took over. Round three ran after rollback. The
launcher verified the kernel wait status of the reaped child before
starting its replacement. Each death record binds the signal, PID, role,
direction and open run ID. The three Go peer identities stayed unchanged.

Both sides of every replacement returned the same waiting state and open
run in public visibility. The pre-crash history remained a prefix of the
post-crash and final histories. The official Go SDK v1.51.0 client and
application worker stayed alive. All five arms including the all-Go
control matched the baseline, closing 45 distinct runs (30 completed,
15 continued as new). The checker rejected 106 mutations including a
wrong signal, replacement PID or unrelated run for each of eight deaths.
Pinned Go was `6f1263af4e13f70502187053004d4680d582e043`.

This covers single-process loss while waiting for a signal. It does not
measure in-flight activity or database commit loss, concurrent failures,
zero downtime, direct SQL invariants or background system task ownership.
The Rust system Worker used the isolated worker-batch configuration.
