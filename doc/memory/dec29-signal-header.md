# Shared external signal header

[Focused job 162625864928](https://github.com/auenkr/temporal-rs/actions/runs/52560410199/job/162625864928) built both migration replay targets together on `97ede9a8c` plus the header change and two header equality assertions from `a35bdefaa`. It reused pinned Go artifacts 18038161791 and 18038132228 from run 52266663308.

Eight sharded histories and six user-data histories passed. The tests compared 39 and 18 commands respectively. Header equality was exercised on one sharded progress signal and six user-data signals, including failures. The guarded dispatch checks covered 28, 13 and 15 registrations. No services were started. This is migration caller evidence only. Deployment lifecycle and live transport require separate evidence.

The context.rs delta is identical to the change in `c921f9ee9..77b7ba435`. Take it once. If applying the full async deployment range, take only the two migration test changes and this note from this branch. The disposable verifier was retired.
