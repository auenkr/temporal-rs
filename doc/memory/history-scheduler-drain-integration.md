# Combined scheduler drain comparison

Actions 52148014131 passed at 97b9865e4b7e6069504094824e1dba2a38c3f2b4
with one iteration each for pinned Go and mixed History. The four
BUFFER_ALL blocker outcomes are completion, failure, cancellation and
natural terminal run timeout without a retry successor.

At cf700adc4 the three Rust files from 493b82494 and 54770da93 already
matched the tested source exactly. The drain fixture differed only in
switch case order. Only the default selector needed the fourth outcome.
Keep the explicit timeout-only control and existing crash checks. The
source run predates this integration. No repeat dispatch was requested.
