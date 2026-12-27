# Shared History activity verification

Standalone all-Go public baseline `52061721568` and original paired paused
heartbeat `52062080458` passed per coordinator. Neither result verifies the
combined revision or the extra retry stamp checks. The public gate was lifted
after the baseline passed. Standalone branches and their controls are intact.

`t3/history-activity-shared-verification` builds on public integration
`0514d1d0` with unchanged Rust. It imports validity and admin helpers from
`321623fb` and enhanced paused retry from `1ea175e6`. The workflow checks
four probe blob IDs and Go `6f1263af4e13f70502187053004d4680d582e043` before
building both servers, schema tool and eval binary once. No matrix fan-out.

One disposable PostgreSQL job runs four separate pairs: public routes,
direct validity, default retry and increment-enabled retry. Each pair uses
distinct workflow and visibility databases per side, Go peers, a fresh
all-Go control and then only Rust History. Public requires Go takeover;
other pairs require Go, original, Go. Keep all 27 validity records and eight
unchanged-state rejections per retry leg, comparing ordered probe logs.
Public assertions cover both run selectors and oversized payload routes.

Retrieve `history-activity-shared` by exact SHA. Inspect `revision.txt` and
each mode's config, reports, logs and comparison separately. A failed control
skips its candidate; later modes still run after successful builds. Results
for the original revision are recorded below. This does not replace direct force or start-race evidence.

## Enabled retry stamp follow-up

Coordinator-reported run `52064991824`, job `160986452688` on `58869462`:
public, validity and default retry passed both legs. Enabled retry passed Go
but failed Rust History after a running activity was paused: persisted stamp
1 instead of 2. This was not a four-pair pass.

Go `MutableStateImpl.RetryActivity` reads `EnableActivityRetryStampIncrement`
on paused retry. Rust already checks the mutable-state setting for paused and
ordinary retries, but the History server factory left it at the false default.
`t3/history-activity-retry-stamp-fix` binds the existing global dynamic key
when building mutable-state settings. Default remains false. No retry math,
probe blobs, config files or assertions changed. The coordinator confirmed
Actions run `52067240680` passed at `2f4296fd06fca86c7d5cbf29b8d4e8bbb45e8d13`:
public, validity, default retry and enabled retry all passed the paired job.
This does not test hot reload on cached runs or validate another integration SHA.
