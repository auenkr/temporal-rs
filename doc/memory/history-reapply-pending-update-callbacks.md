# Reapplying callbacks for pending updates

Base `0686e3a7c`. Select `update_callbacks=true` on the manual History
direct ReapplyEvents workflow. The isolated job explicitly enables
history.enableUpdateCallbacks and history.enableUpdateCallbackRequestIDMirroring.
Production defaults stay unchanged.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` filters previously
attached update requests in service/history/ndc/workflow_resetter.go.
chasm/lib/workflow/workflow.go recognizes both an attachment event reference
and an older callback child. Filter against the branch receiving the event
after earlier admissions in the batch. For a closed workflow this is the
rebuilt branch. Keep other options and links when removing duplicates.
Skip a fully filtered event to avoid an empty write or workflow task.

[Paired job 162774292100](https://github.com/auenkr/temporal-rs/actions/runs/52603243507/job/162774292100)
at `088597b54` passed the service comparison then failed on one Rust line
wrap. The same sequence ran on Rust History and pinned Go History, each
with one running execution and one terminated execution reset. On both
owners the original pending task stayed at 2 on the running target and
the new task at 7 on the reset target. The terminated base stayed unchanged.

| Source events | Row version | Standby callbacks | Encoded bytes |
| --- | ---: | ---: | ---: |
| Admission and first attachment | 3 | 2 | 118 |
| Existing attachment under a fresh event ID | 3 | 2 | 118 |
| Existing and new attachments together | 4 | 4 | 236 |
| Retry of second attachment with fresh event ID | 4 | 4 | 236 |

The first attachment references local event 4 or 6 respectively. The mixed
event contains only the second attachment at 5 or 8. The fixture verifies
both CHASM and mirrored event IDs and types, cleared buffer positions, child
paths and headers, registration timestamps, standby status, zero attempts,
root totals, SQL current run and admission, and public history.

The direct route preserves guards for disabled storage, missing IDs and
new attachments without a pending persisted update. Rust's missing-update
control returned Unimplemented without changing history. The paired input
used admitted updates. It did not exercise post-acceptance attachment,
completed-update delivery, retries, legacy children or mirroring off.

[Retained verification](https://github.com/auenkr/temporal-rs/actions/runs/52604442118/job/162778438862)
passed on artifact 18180725458. It checked producer and digest, 25 direct
calls including the missing-update control, matched all 16 SQL rows by
owner, verified unchanged eval and other Rust sources, and compared the
formatted producer update.rs byte for byte. Go and Rust formatting passed.
Original trigger filters restored and temporary verifier removed.
