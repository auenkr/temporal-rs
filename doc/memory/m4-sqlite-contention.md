# SQLite backlog owner startup on December 26, 2026

Before rerun, saved the complete original Actions logs for jobs `160536662943` and `160509956959`. Matching `51923683200` attempt 1 at `150e81c0` failed only SQLite Classic/Contention. At 08:54:52.552 UTC the test started. At 08:55:30.424 `backlog_interop_test.go:443` reported `context deadline exceeded` from `go owner`. The test reported 10,330 tasks, 5,824 Go deliveries, 5,136 Rust deliveries and 710 repeats at cleanup after 37.88s. These are interrupted totals. Fair/Contention passed in 21.92s. No SQLite error or goroutine dump was emitted.

Green `385fdee3` Matching `51915385250` SQLite job `160509956959` passed Classic/Contention in 21.71s with 27,990 tasks, 19,290 Go deliveries, 10,935 Rust deliveries and 2,295 repeats. No changes to Matching, persistence, pinned Go or Matching workflow between those commits. The lockfile delta adds flate2 to temporal-server. The Go owner waits up to 30s in `WaitUntilInitialized` while three producers still target the existing owner. SQLite uses shared cache, WAL and a 30s busy timeout. The first failure alone cannot identify the blocking operation.

Main attempt 2 job `160555153925` passed Classic/Contention in 21.44s. The 42 owners saw 59 failed writes. `spool` allocates IDs before calling the owner, so the first counter is attempts. 28,310 attempts minus 59 refusals equals 28,251 successful writes. Go 13,829 plus Rust 16,718 minus 2,296 repeats equals 28,251 unique deliveries. Green base had 37 owners and 60 failed writes, so 27,990 minus 60 equals 19,290 plus 10,935 minus 2,295, or 27,930. In general a failed write may still commit, so count those IDs separately.

`finish` keys the expected protobuf by scheduled event ID, rejects a different task and fails any duplicate by the same owner. `finishAll` requires every acknowledged ID to finish. The final owner drains, reaches count zero and stops, then new Go and Rust owners each check empty delivery and count. Both runs passed these assertions. Cross-owner repeats are allowed when the previous owner lost its ack.

Focused Actions `51929876260` on `f12742c8` passed 30/30 Classic/Contention trials, 10 each in jobs `160556235181`, `160556235443` and `160556235447`. No five-second Go startup warning or database-locked message in the three test.log artifacts. These trials retain the original 30s timeout and assertions. The timeout remains unreproduced.

Actions 51932015509 mixed job 160562952844 passed 10/10. Trial five had 27,930 attempts, 27,880 successes, 50 errors, 27,890 unique IDs and 2,357 cross-owner repeats. Ten delivered IDs corresponded to failed calls. All ten trials had zero missing successes or same-owner duplicates and passed final drain and two empty readers. The original artifact has no per-ID error or owner records, so those ten IDs cannot be identified retroactively. The successor probe records new occurrences by scheduled event ID, writer, next lease holder, action taken on the old owner, error and readers. The action describes the transition, not proof the error was caused by it.

The Go priority writer selects between a response and queue shutdown after enqueue. The Rust writer also allows cancellation while waiting for completion. Rust process death may lose the socket response to an entire ten-task batch. A cancellation, shutdown or transport failure alone does not establish rollback. A full append channel rejects before enqueue. The follow-up checks stale range and full-channel failures for unexpected delivery and retries identical task payloads after drain using a separate count for each writer. This is a backlog-level retry, not a History deduplication test.

The Go-only control in 51932015509 job 160562953075 also passed 10/10 with zero missing successes or same-owner repeats. Trial eight independently reproduced failed-call delivery with no Rust process. 26,550 attempts minus 74 errors gave 26,476 acknowledged. The readers delivered 29,150 minus 2,649 repeats, equaling 26,501 unique, of which 25 were failed-call IDs. The other nine trials delivered no failed-call IDs. Both groups saw this in one of ten runs. These counts do not establish equal rates or identical failure modes. Follow-up 51934821588 on 13330e17 collects per-call details.

## Per-ID results

The first diagnostic overlay used two variables for the single-valued Go `slices.Chunk` iterator. Run 51934821588 failed to compile and the superseding run cancelled the remaining job. Corrected 89eca84a passed 20/20 in Actions 51936350066. No missing successful IDs, same-owner duplicates, or failed empty reads.

| Job | Writer | Successor | Stale range | Shutdown | Socket errors | Delivered despite error |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| 160576772561 Go-only | Go | Go | 15 | 63 | 0 | 0 |
| 160576772898 mixed | Go | Go | 80 | 28 | 0 | 0 |
| mixed | Go | Rust | 90 | 20 | 0 | 0 |
| mixed | Rust | Go | 153 | 0 | 120 | 0 |
| mixed | Rust | Rust | 170 | 0 | 90 | 8 |

Mixed trial eight had 27,880 attempts, 27,770 acknowledgements, 110 errors and 27,778 distinct deliveries. After owner 5 took the lease, the harness killed owner 4. Both were Rust. The harness received EOF for the whole ten-task socket request. Owner 5 delivered IDs 3691–3698 once each. IDs 3699–3700 remained absent. The harness maps one transport error onto every ID in that request. The successful deliveries prove at least eight persisted before the response was lost. All socket errors occurred with kill, including 170 EOF, 30 connection reset and 10 broken pipe. None of the 493 stale range errors in the mixed trial group or 15 in Go-only resulted in delivery. The Go shutdown sentinel and stale range mismatch both use `*persistence.ConditionFailedError`, so type alone cannot distinguish them.

After drain, both fresh readers found nothing. Replaying identical protobufs on the same queue produced 78/78 once in the Go-only control, then 751/751 once for each of Go and Rust in the mixed group, including the eight previously delivered IDs. Each replay epoch drained and passed both empty checks. This shows a new explicit append may re-deliver a logical ID after its prior acknowledgement. It does not establish end-to-end retry deduplication. The earlier ten mixed and 25 Go-only IDs lack per-call logs. They cannot be attributed to this specific failure mode. No production change or timeout extension is justified by these traces.
