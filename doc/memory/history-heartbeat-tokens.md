# Successor workflow-task heartbeat delivery

Paired probe, not a passing result. Run `history_heartbeat_dispatch` on disposable
Actions PostgreSQL with Go 6f1263af4e13f70502187053004d4680d582e043 and swap
only History. The branch push trigger is for verification, not integration.

After start 3, force an inline successor or leave an idle execution and admit
a seed Update while a capable worker polls. The Matching overlay records handler
entry, not guaranteed sync match: require seed delivery on start 6 and an unchanged
idle SQL row (version, next event ID and execution info) to reject normal fallback.
Inline must instead persist start 6 with the inherited queue, not the replacement.

Use direct History ADMITTED requests (Frontend disallows this wait stage). For
each successor try Update first and signal first. Require zero prior dispatches,
then one acknowledged command containing exactly the successor token before
introducing other inputs. Repeat A and admit B; Update-first must leave the row
unchanged until signal. Count Matching sends and captured category 7 inserts.
Finish seed when present, then A and B on the next task. Check acceptance links,
successful outcomes, one signal and linked close (16 inline / 18 speculative events).

Both legs require four distinct `token=` markers alongside the original 13.
Duplicate suppression is bounded to the observation window and workflow close;
this does not exercise eager start, restart or cross-owner takeover.

## Combined candidate (not dispatched)

On M2 retain capability gating once. If missing, take sender/fixtures 90a50a79
then selector safeguards deacedc6. From deacedc6 take metrics c46c41df then
tokens 2f57260f (replayed as 7bbab943 here, not a second pick). Do not take
bf0da0d8 or 1348d403: both add isolated push triggers to the same manual caller.
If the earlier observability audit already exists, retain the metrics version
which prepends the candidate section to that audit. Preserve other M2 selectors.

The reusable workflow merged cleanly: metrics extends the job budget to 120
minutes and adds five Go and three Rust capture tests; tokens adds Matching poll
observation and four markers per owner. The scenario itself still has its own
three-minute limit. Reload, rollback and the fail-closed manual gate remain.

The interaction to verify is clean release of admitted Updates: metrics records
buffered admissions but dispatch still requires first input. A later signal must
not send while unsent Updates exist. Conversely, an already delivered speculative
seed must not suppress the first new admission. The token fixture checks delivery,
not Update metric counts. Source compatibility is not combined runtime evidence.
At preparation: 52073031671 (13 cases) and 52074055281 (metrics) running;
52074897873 (tokens without metrics) queued. Hold combined verification.
