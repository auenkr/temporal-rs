# Schedule TZif interval across New Year

Main `11605dbc1` run `52021176583`, job `160845668739`, reported one mismatch in 712,309 searches. The same workflow on prior main `e4a77e11c` with input `seed=52021176583` reproduced it in `52021750942`. This predates the Frontend checkpoint. The workflow seed selects the corpus. The individual search seed was `2000335521635052351`.

The custom TZif2 file for `x` has a single XYZ zone with offset 1132 seconds, no explicit transitions and footer `<+03>-4ABC,351/-1,M12.5.3/100`. With `*/20 * * * *` after Unix second `1798912800`, Go returned `1798930800000` ms for both times and Rust returned `1798914000000` ms. Neither implementation reported a limit or warning.

Go `time.LoadLocationFromTZData` caches the interval at load time. `Location.lookup` checks it before evaluating the footer for the requested year. The December transition at hour 100 spills into January, so recomputing only from January's rules loses the active interval. `b11f702fd` mirrors the initial scan, half-open cache bounds and fallback lookup. The deterministic regression `zone::tests::footer_transition_spills_into_january` loads the same bytes with December and January clocks. These intentionally yield different answers. Replaying a random seed alone after December cannot reliably reproduce this issue.

GitHub Actions replay `52021955833` passed the frozen regression and all 712,309 searches across 65,610 specs. Fresh seed `52022731436` passed 716,027 searches across 65,617 specs. Both reported zero differences.

On the fix branch, strict run `52021962147` failed only in Go Admin job `160848164916`. Its one DeepHealthCheck sample reported History RPC latency 588 above enforced threshold 500. The gRPC, persistence and error ratio checks passed. The single sample cannot establish sustained failure. Main strict run `52021198280` passed including Admin job `160845750331`. A full independent workflow on the same fix commit preserves same-run provenance without changing any threshold.

The full strict repeat `52024073741` passed including Admin `160854883336`. Both PostgreSQL CI runs passed (`52021176689` on the Frontend checkpoint and `52021958948` on the fix). Of 18 main runs at `11605dbc1`, only the reproduced Schedule comparison failed. The single-file fix fast-forwarded main to `b11f702fd` on December 27, 2026 UTC. Main Schedule `52030560919` passed the regression and 700,863 searches across 65,616 specs with zero differences. The new main Admin job `160875845077` passed without a readiness change.

All nine workflows on main at `b11f702fd` passed on the first attempt, including full CI `52030560982` and strict Frontend acceptance `52030587615` (15 successful jobs and six conditional skips). The failed Admin sample above belongs to the earlier branch run only.
