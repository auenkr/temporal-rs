# Reverse History across two ancestor ranges

At d4ea4755b the reverse reset fixtures had one ancestor. Resetting the
same original repeatedly creates siblings. To exercise two ranges, reset
at task completion 4, manually complete the pending task of the new run,
then reset that run at completion 7. Use a unique queue without SDK pollers.
Check the leaf token for distinct branch IDs and ranges [1,4) and [4,7).
Both ancestor completions are replaced by task failures in the leaf.

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 caps each read at
the ancestor's exclusive end in common/persistence/history_manager.go.
ReadFullPageEventsReverse counts visible events across ranges. With
limit 1, [8,7] leaves [6], [5,4], [3], [2,1] for the next owner. With
limit 3, the first range falls short and the entire middle range joins
it, yielding [8,7,6,5,4]. Save both tokens before swapping. Compare the
remaining pages and large-limit replays against forward events, retaining
the leaf run and version tip through both ancestor crossings.

[PostgreSQL run 53039923847](https://github.com/auenkr/temporal-rs/actions/runs/53039923847)
passed at bbbe6f0cd. Both Go controls and Rust → Go and Go → Rust logged
forks=4,7 replay=ok. No runtime discrepancy was observed. These ancestors
retain their own suffixes, so the range bounds matter even without deletion.
