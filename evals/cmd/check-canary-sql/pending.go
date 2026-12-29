package main

import (
	"fmt"
	"os"
	"path/filepath"

	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

type activityRow struct {
	Shard    int32
	Schedule int64
	Data     []byte
}

type pendingProof struct {
	ID, Type, Queue, Request, Identity string
	Schedule, Started, StartNanos      int64
	Attempt                            int32
}

func heldActivity() bool {
	return os.Getenv("CANARY_ACTIVITY_CRASH") == "true"
}

func pendingIdentity(rows []activityRow, shard int32, schedule int64, aid string) (*pendingProof, error) {
	if len(rows) != 1 {
		return nil, fmt.Errorf("pending count")
	}
	row := rows[0]
	if row.Shard != shard || row.Schedule != schedule {
		return nil, fmt.Errorf("pending key")
	}
	var a persistence.ActivityInfo
	if err := proto.Unmarshal(row.Data, &a); err != nil {
		return nil, err
	}
	if a.ScheduledEventId != schedule || a.ActivityId != aid || a.ActivityType.GetName() != "Retry" || a.TaskQueue != "sdk-canary" {
		return nil, fmt.Errorf("pending identity")
	}
	// Pinned Go common.TransientEventID. Retryable starts are materialized
	// in history at completion, while ActivityInfo already holds the start.
	if !a.HasRetryPolicy || a.Attempt != 2 || a.StartedEventId != -124 || a.CancelRequested ||
		!a.StartedTime.IsValid() || a.StartedTime.Seconds <= 0 || a.RequestId == "" || a.StartedIdentity == "" {
		return nil, fmt.Errorf("pending start")
	}
	return &pendingProof{a.ActivityId, a.ActivityType.Name, a.TaskQueue, a.RequestId, a.StartedIdentity,
		a.ScheduledEventId, a.StartedEventId, a.StartedTime.AsTime().UnixNano(), a.Attempt}, nil
}

func checkPending(dir string, p *openProof, sdk *history.History, rows []activityRow) (*pendingProof, error) {
	if _, err := os.Stat(filepath.Join(dir, p.Workflow+"-return.json")); !os.IsNotExist(err) {
		return nil, fmt.Errorf("activity returned before SQL observation")
	}
	var callback []any
	if err := read(dir, p.Workflow+"-attempt-2.json", &callback); err != nil {
		return nil, err
	}
	var schedule int64
	var aid string
	count := map[enum.EventType]int{}
	for _, event := range sdk.Events {
		count[event.EventType]++
		if attrs := event.GetActivityTaskScheduledEventAttributes(); attrs != nil {
			schedule, aid = event.EventId, attrs.ActivityId
		}
	}
	if count[enum.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED] != 1 || count[enum.EVENT_TYPE_TIMER_FIRED] != 1 ||
		count[enum.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED] != 1 || count[enum.EVENT_TYPE_ACTIVITY_TASK_STARTED] != 0 ||
		count[enum.EVENT_TYPE_ACTIVITY_TASK_COMPLETED] != 0 || schedule <= 0 || aid == "" ||
		len(callback) != 4 || callback[0] != p.Workflow || callback[1] != p.Run || callback[2] != aid || callback[3] != float64(2) {
		return nil, fmt.Errorf("pending history or callback mismatch")
	}
	proof, err := pendingIdentity(rows, p.Shard, schedule, aid)
	if err != nil {
		return nil, err
	}
	for _, tc := range []struct {
		want string
		edit func(*persistence.ActivityInfo)
	}{
		{"pending identity", func(a *persistence.ActivityInfo) { a.ActivityId = "" }},
		{"pending identity", func(a *persistence.ActivityInfo) { a.ScheduledEventId++ }},
		{"pending start", func(a *persistence.ActivityInfo) { a.Attempt-- }},
		{"pending start", func(a *persistence.ActivityInfo) { a.StartedEventId = 0 }},
		{"pending start", func(a *persistence.ActivityInfo) { a.StartedTime = nil }},
	} {
		bad := rows[0]
		var a persistence.ActivityInfo
		if err := proto.Unmarshal(bad.Data, &a); err != nil {
			return nil, err
		}
		tc.edit(&a)
		bad.Data, err = proto.Marshal(&a)
		if err != nil {
			return nil, err
		}
		if _, err := pendingIdentity([]activityRow{bad}, p.Shard, schedule, aid); err == nil || err.Error() != tc.want {
			return nil, fmt.Errorf("expected %s rejection, got %v", tc.want, err)
		}
	}
	fmt.Printf("pending SQL run=%s activity=%s schedule=%d attempt=%d started=%d controls=5\n", p.Run, aid, schedule, proof.Attempt, proof.Started)
	return proof, nil
}
