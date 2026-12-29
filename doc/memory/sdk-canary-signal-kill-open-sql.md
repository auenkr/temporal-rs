# SQL observations around SIGKILL while waiting for a signal

Use the signal-wait crash and stopped SQL base 892772a5f. Enable both
`crash` and `crash_open_sql` on the manual Temporal live SDK rollback
workflow. Both default to false. Enabling only the SQL option fails
before the service build. Keep this mode separate from activity work.

The SDK holds the first root at its release signal across Go → Rust and
the second across Rust → Go. Before killing the selected process the
launcher checks its identity and calls the read-only checker. After
reaping the child, starting its replacement and checking process
identities, the launcher calls the same checker before releasing the SDK.
The kernel wait status must identify SIGKILL for the selected PID.
The other three peers retain their original process identities.

Each sample has a five-second database budget and an eight-second
subprocess bound. It checks the running execution, current run pointer,
namespace, workflow, shard, single branch, contiguous event IDs and
complete held SDK history. The two records must match, including the
deterministic history digest. The reporter binds the run ID to the
death record, SDK resume and final ledger. The independent crash checker
also validates PID and direction. Five corrupted in-memory copies per
sample exercise next event, current pointer, visibility, node and
history rejection. The separate stopped checks run on all five pairs.

Visibility is a single read after the SDK has already observed an open
row. It must match the run, type, queue and running status without a
close time. Visibility is asynchronous and its snapshot is independent
of the execution transaction. No cross-database atomicity, visibility
lag bound, uninterrupted availability or activity takeover is inferred.

For integration use da02ba017 and this note on 892772a5f. Skip the
temporary branch trigger and its removal. The SQL checker and launcher
helper match f596bd1d9. If merging both modes, keep only one copy of the
helper and checker and require the death record only for SIGKILL.

## One-revision verification

[Actions 52465909915, job 162305732687](https://github.com/auenkr/temporal-rs/actions/runs/52465909915/job/162305732687)
passed on 057ddf6148a506b949008fe0fcf59548d0197cab.
[Artifact 18122370814](https://github.com/auenkr/temporal-rs/actions/runs/52465909915/artifacts/18122370814)
has SHA-256 24190182af1bb88e940253ad17292b9330e44096625335a75fab7c45ce3aa656.
The same job ran the corrected reporter with the results directory,
all eight crash checks, 16 open snapshots and all five stopped pairs.

| Service | Go → Rust → Go PIDs | First held run prefix | Second held run prefix |
|---|---|---|---|
| Frontend | 22628 → 22798 → 22850 | 01a2c08a-8b75 | 01a2c08a-97e6 |
| History | 23017 → 23180 → 23316 | 01a2c08a-c3a6 | 9cb17bc9-97d4 |
| Matching | 23532 → 23729 → 23821 | 01a2c08b-211c | 01a2c08b-3445 |
| System Worker | 24021 → 24191 → 24241 | 01a2c08b-6831 | 01a2c08b-728c |

The eight pairs in open-sql.txt were unchanged. The four role arms and
the all-Go control matched 45 closed executions, 30 current pointers,
45 complete histories and 45 visibility rows. All 80 held SQL, 75
stopped SQL and 106 SDK/process rejection controls passed. The manual
revision differs from the tested workflow only in removal of the
isolated push event and its two input overrides.
