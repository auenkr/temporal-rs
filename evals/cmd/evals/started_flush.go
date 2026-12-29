package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/google/uuid"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

// Observe the current execution without loading mutable state through History.
func checkFlushRow(ctx context.Context, cell *restoreCluster, run string, flushed bool) error {
	db := &workerCluster{restoreCluster: cell}
	id := uuid.MustParse(run)
	row, err := db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,e.next_event_id,encode(e.data,'hex')
		FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
		WHERE e.shard_id=1 AND e.run_id=decode('%x','hex')`, id[:]))
	if err != nil {
		return err
	}
	var version, next int64
	var encoded string
	if _, err := fmt.Sscan(strings.ReplaceAll(row, "|", " "), &version, &next, &encoded); err != nil {
		return err
	}
	data, err := hex.DecodeString(encoded)
	var info pb.WorkflowExecutionInfo
	if err != nil || proto.Unmarshal(data, &info) != nil {
		return fmt.Errorf("invalid execution row")
	}
	h := info.GetVersionHistories()
	wantNext, scheduled, started, branches := int64(5), int64(2), int64(0), 1
	prefix := int64(4)
	if flushed {
		wantNext, scheduled, started, branches = 8, 7, 0, 2
		prefix = 5
	}
	if next != wantNext || info.WorkflowTaskScheduledEventId != scheduled || info.WorkflowTaskStartedEventId != started ||
		info.SignalCount != 2 || len(h.GetHistories()) != branches || h.CurrentVersionHistoryIndex < 0 || int(h.CurrentVersionHistoryIndex) >= branches {
		return fmt.Errorf("flush=%t next=%d schedule=%d start=%d signals=%d branches=%d", flushed, next, info.WorkflowTaskScheduledEventId, info.WorkflowTaskStartedEventId, info.SignalCount, len(h.GetHistories()))
	}
	items := h.Histories[h.CurrentVersionHistoryIndex].Items
	if len(items) != branches || items[0].EventId != prefix || items[0].Version != 2 || (flushed && (items[1].EventId != 7 || items[1].Version != 11)) {
		return fmt.Errorf("wrong current history %v", items)
	}
	fmt.Printf("flush SQL run=%s record=%d next=%d scheduled=%d started=%d branches=%d\n", run, version, next, scheduled, started, branches)
	return nil
}
