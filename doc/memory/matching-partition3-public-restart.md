# Public partition 3 restart after lost acknowledgement

Branch wip/dec29-acb703 starts at b3834b924, a descendant of 829fde410.
Earlier synthetic runs 52193256878 and 52198276389 did not poll through
Frontend. Run 52190994928 observed forwarding without Matching replacement.

Runner-only overlays select partition 3 for both writes on fresh fixture
queues. Go History loses the first successful Matching response. Rust
History replays after takeover. The first public poll goes to the root
or directly to partition 3. Observe the actual physical acknowledgement,
outcome, reader watermark and deletion result independently of routing.
Compare physical keys and bytes, queue and subqueue watermarks, and the
single public attempt across graceful Matching restarts and both swaps.

After replacement, ForceLoad initializes the reader without polling.
Wait 16 seconds before the root duplicate poll to separate deletion age
from delivery order. The original token must complete with the exact
result. The audit requires one start and one completion. This controlled
placement cannot establish the actual order in the historical incident.
Actions evidence pending.
