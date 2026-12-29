package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
)

type childClose struct {
	id, run string
	end     int64
}

// WriteChildEvents reads the terminated children after the strict call window closes.
func (e *Env) WriteChildEvents(ctx context.Context, dir string, iterations int) error {
	if len(e.terminated) != iterations {
		return fmt.Errorf("got %d terminated children for %d iterations", len(e.terminated), iterations)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	f, err := os.Create(filepath.Join(dir, "child-events.jsonl"))
	if err != nil {
		return err
	}
	defer f.Close()
	for _, child := range e.terminated {
		it := e.Client.GetWorkflowHistory(ctx, child.id, child.run, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var events []map[string]any
		for it.HasNext() {
			ev, err := it.Next()
			if err != nil {
				return err
			}
			row := map[string]any{"id": ev.EventId, "type": ev.EventType.String()}
			if a := ev.GetWorkflowTaskStartedEventAttributes(); a != nil {
				row["scheduled"] = a.ScheduledEventId
			}
			if a := ev.GetWorkflowTaskCompletedEventAttributes(); a != nil {
				row["scheduled"], row["started"] = a.ScheduledEventId, a.StartedEventId
			}
			if a := ev.GetWorkflowTaskFailedEventAttributes(); a != nil {
				row["scheduled"], row["started"] = a.ScheduledEventId, a.StartedEventId
			}
			if a := ev.GetWorkflowExecutionTerminatedEventAttributes(); a != nil {
				row["parent_close"] = a.Reason == "by parent close policy"
			}
			events = append(events, row)
		}
		if err := json.NewEncoder(f).Encode(map[string]any{
			"workflow": child.id, "run": child.run, "close": child.end, "events": events,
		}); err != nil {
			return err
		}
	}
	e.terminated = nil
	return nil
}
