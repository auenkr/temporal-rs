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

## Filestore contract and integration decision

Go does not guarantee stable archive bytes. At the producer's Go pin
`6f1263af4e13f70502187053004d4680d582e043`, the
[archiver interfaces](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/common/archiver/interface.go#L44-L85)
allow History retries and repeated visibility archival. Visibility requires
lossless records. Neither interface requires immutable files or canonical JSON.

* Go [history](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/common/archiver/filestore/history_archiver.go#L164-L178)
  and [visibility](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/common/archiver/filestore/visibility_archiver.go#L106-L115)
  both call [writeFile](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/common/archiver/filestore/util.go#L57-L78).
  It removes the destination, creates it again and writes the new bytes.
  The [codec](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/common/codec/jsonpb.go#L24-L145)
  uses default protojson for a visibility message and wraps marshaled
  history batches in an array. The [pinned protobuf Marshal documentation](https://pkg.go.dev/google.golang.org/protobuf@v1.36.12/encoding/protojson#Marshal)
  explicitly disclaims stable output. The experiment did not measure Go-to-Go
  repeatability or isolate a particular whitespace choice.
* Rust [filestore publication](../../rust/crates/temporal-common/src/archival.rs#L103-L190)
  serializes reflected messages with serde_json, syncs a temporary file,
  persists it over the destination and syncs directories on Unix. This
  replaces a file without Go's remove/create gap on the tested filesystem.
  Neither path compares existing bytes before writing.
* Go readers (history_archiver.go lines 240–246 and visibility_archiver.go
  lines 198–203 above) decode JSON protobufs. Rust parses JSON values and
  [decodes history](../../rust/crates/temporal-common/src/archival.rs#L60-L65)
  and [visibility](../../rust/crates/temporal-common/src/archival.rs#L212-L223)
  with descriptors. Insignificant JSON whitespace has no effect on these
  readers. The eight successful final reads and visibility census support
  compatibility for these records. They do not cover arbitrary schema changes.

**Residual risk.** A reader racing Go's rewrite could observe a missing,
empty or partial file. An interrupted write could leave that state behind.
The snapshots bracket replacement and cannot establish uninterrupted
availability or identify the writer of each file. No such read failure was
observed. External consumers pinning byte digests would detect a change.

**Recommendation.** Integrate the retained comparison as supplemental
evidence only. Keep the strict producer failure visible and separate from
the passing suite. For a future interoperability gate require exact file
membership, parsed record equality, both public readers, complete pagination
and final SQL cleanup. Report raw hashes independently. Preserve byte
identity as a separate requirement for consumers that depend on it.
