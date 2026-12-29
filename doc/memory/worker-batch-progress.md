# System Worker batch checkpoint compatibility

Base `b11f702fd`, Go `6f1263af4e13f70502187053004d4680d582e043`.
The service uses `temporal-worker/src/batcher.rs`, not the SDK example's
`batch.rs`. M7 should retain the existing per-namespace gate
`ENABLE_BATCHER_NAMESPACE` and `Components::register_batcher`. Both workflow
names call the same workflow and schedule `BatchActivityWithProtobuf`.
No registration, startup or lifecycle edits are required by this patch.

Go recovers `HeartBeatDetails` in `BatchActivityWithProtobuf`; decoding
failure starts the query over. The same JSON is returned to the workflow
for memo counters. Previously lower-camel fields were silently ignored by
Rust, while numeric byte arrays and line-wrapped base64 failed decoding.
The existing canonical writer is unchanged. This covers selected accepted
JSON representations, not arbitrary field casing or duplicate keys.

The Actions probe compares the real Go type and SDK converter to the Rust
decoder on six shared records. The real Rust batch activity uses in-process
service doubles: four valid records resume at token 2 without a count and
signal only w2–w4; overflow and invalid base64 must count and signal w0–w4.
It checks page, totals and exact signal multiplicity. This is not a live
cluster takeover or an assertion that Go normally emits noncanonical JSON.

Actions `52219647058`, job `161482309558`, passed at `9e77749cb`. Go and
Rust output matched exactly: records 0–3 decoded to token `Mg==`, page 1,
total 7, one success and one error; records 4–5 selected restart. All 14
Rust batcher tests passed with zero failures, including the activity's
resume and restart target assertions. The comparison and format checks passed.

M7: pick `da0794b47` (decoder), then `9e77749cb` (fixtures and comparison),
then this evidence note. No shared registration changes.

## Unused bits in padded checkpoint tokens

[Actions job 162701142646](https://github.com/auenkr/temporal-rs/actions/runs/52582028897/job/162701142646)
passed on `bab0c56fe1f1cdd02b178fe859e873718f07ec3a` with the same Go pin.
The Go SDK converter accepted `Mh==` as ASCII 2 and wrote back `Mg==`.
Rust's previous STANDARD decoder rejected nonzero unused bits, causing
last_progress to discard the checkpoint. The batch-specific decoder now
ignores those bits while retaining standard alphabet and required padding.
Both probes reject `Mh=` and independently check line wrapping.

Shared row 3 combines line wrapping and unused bits. The six canonical
outputs matched, including two invalid rows selecting restart. The Rust
activity resumed row 3 without counting again, signaled only w2–w4 once
each and finished at page 3 with four successes, one error and estimate 7.
All 15 batcher tests and formatting passed. Run worker-batch-progress.yml
manually to repeat. This covers accepted noncanonical JSON with service
doubles. Normal Go writers emit canonical tokens. The [shared cancellation
undercount](worker-batch-count-parity.md) involved successful cursor recovery
and remains unresolved.

What a failed attempt does with its latest checkpoint is in
[worker-batch-failed-attempt.md](worker-batch-failed-attempt.md).
