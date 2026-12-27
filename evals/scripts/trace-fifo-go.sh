set -euo pipefail
[[ $GITHUB_ACTIONS == true && $ACK_TRACE == true ]]
source_file=$PWD/go/service/matching/pri_task_reader.go
trace=$RUNNER_TEMP/reader.go
sed -e '/^import (/a\ "fmt"' \
    -e '/numAcked := tr.ackTaskLocked/a\ fmt.Printf("FIFO ack queue=%s id=%d watermark=%d passed=%d forwarded=%t dropped=%d success=%t gc=%t age_ms=%d\\n", tr.backlogMgr.db.queue.PersistenceName(), task.event.TaskId, tr.ackLevel, numAcked, res.forwarded, res.dropReason, err == nil, tr.inGC, time.Since(tr.lastGCTime).Milliseconds())' \
    -e '/n, err := tr.backlogMgr.db.CompleteTasksLessThan/a\ fmt.Printf("FIFO delete queue=%s exclusive=%d affected=%d error=%v\\n", tr.backlogMgr.db.queue.PersistenceName(), ackLevel+1, n, err)' \
    "$source_file" > "$trace"
test "$(grep -c 'FIFO ' "$trace")" = 2
gofmt -w "$trace"
jq --arg file "$source_file" --arg trace "$trace" '.Replace[$file]=$trace' "$RUNNER_TEMP/unsent.json" > "$RUNNER_TEMP/with-reader.json"
mv "$RUNNER_TEMP/with-reader.json" "$RUNNER_TEMP/unsent.json"
