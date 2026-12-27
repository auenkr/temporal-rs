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
