# History replacement after publication and before deletion

**Strict byte equality failed in all four arms.** [Producer job 162522873957](https://github.com/auenkr/temporal-rs/actions/runs/52530634539/job/162522873957)
ran at `50b51ff3cd807b68bee8bb0118b0538fcf62006d`.
[Artifact 18148832934](https://github.com/auenkr/temporal-rs/actions/runs/52530634539/artifacts/18148832934)
has SHA-256 `6323be94067c5242dc6a81c87c4cef2cc7cdaf6d85dea1a527a9325fd5e26ba5`.

[Retained diagnostic 162531404453](https://github.com/auenkr/temporal-rs/actions/runs/52533113184/job/162531404453)
at `cb54e9c35e534e8f162958dcb7f0f9dc4583b313` verified producer identity
and digest and compared the snapshots without starting services.
[Report 18148743356](https://github.com/auenkr/temporal-rs/actions/runs/52533113184/artifacts/18148743356)
has SHA-256 `63141c637f13ed14cc8e75b8036971016a701b3502e5e863d9e8d9c75c36e69d`.
Both artifacts have seven-day retention. The [filename and SHA-256 ledger](sdk-postarchive-sha256.tsv)
preserves all 48 observations.

The earlier [restart test](history-archival-filters.md) rejected retention
timer insertion for terminated runs. The [pre-publication SDK test](sdk-history-prearchive.md)
blocked both paths. Here each arm completed two SDK workflows, published
two history and two visibility files, and committed both deletion timers.
The launcher decoded the pending timer types and verified workflow and
run IDs against execution and current rows before SIGKILL and while
History was down. Closed visibility rows still existed. Only History
changed. Matching and Worker stayed Go.

| Arm | Frontend | History PIDs | Replacement | Final SQL | Archive census |
|---|---|---|---|---|---|
| gggg | Go | 23090 → 23279 | Go → Rust | 0/0/0 | 2 |
| rggg | Rust | 24021 → 24203 | Go → Rust | 0/0/0 | 2 |
| grgg | Go | 24948 → 25132 | Rust → Go | 0/0/0 | 2 |
| rrgg | Rust | 25878 → 26067 | Rust → Go | 0/0/0 | 2 |

Final SQL counts cover executions, current_executions and executions_visibility.
All eight five-event histories equaled the original live histories. Each
filtered archived visibility read returned its own run and an empty
terminal continuation. The diagnostic matched the complete two-record
census against both filtered records in each arm. No duplicates or missing
records were observed.

All 16 filenames and hashes stayed identical from publication to outage.
From outage to final retention all 16 filenames remained, but every hash
changed. Both transitions had zero JSON pointer deltas for every file.
Even serialization of the parsed values preserving object key order
matched. This localizes the observed differences to JSON formatting.
The snapshots cannot identify exactly when the files were rewritten or
prove the behavior of other storage providers. The strict producer stopped
at archive contents before its mutation suite. Diagnostic success does
not turn that failure into a pass.

On `ac3586889` take `7847ec51d` for manual after_publication and
`53df500e0` for the separate pinned diagnostic. Skip all temporary
push triggers and removals. No production changes.
