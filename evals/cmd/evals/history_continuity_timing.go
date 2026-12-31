package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	wf "go.temporal.io/api/workflowservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

type retryTiming struct {
	activity *failoverActivity
	db       *workerCluster
	due      time.Time
	queued   time.Time
	stamp    int32
}

func (p *retryTiming) state(ctx context.Context) (*pb.ActivityInfo, error) {
	id, err := uuid.Parse(p.activity.execution.RunId)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	row, err := p.db.sql(ctx, fmt.Sprintf("SELECT (extract(epoch FROM clock_timestamp())*1000000)::bigint,encode(data,'hex') FROM activity_info_maps WHERE run_id=decode('%x','hex')", id[:]))
	end := time.Now()
	clock, raw, ok := strings.Cut(row, "|")
	if err != nil || !ok {
		return nil, fmt.Errorf("missing retry state: %v", err)
	}
	us, err := strconv.ParseInt(clock, 10, 64)
	if err != nil || time.UnixMicro(us).Before(start.Add(-time.Millisecond)) || time.UnixMicro(us).After(end.Add(time.Millisecond)) {
		return nil, fmt.Errorf("database clock outside runner observation window")
	}
	data, err := hex.DecodeString(raw)
	var info pb.ActivityInfo
	if err != nil || proto.Unmarshal(data, &info) != nil || info.ScheduledEventId != 5 {
		return nil, fmt.Errorf("invalid retry state")
	}
	fmt.Printf("retry state attempt=%d stamp=%d started=%d db_offset=%s sample=%s\n", info.Attempt, info.Stamp, info.StartedEventId, time.UnixMicro(us).Sub(start), end.Sub(start))
	return &info, nil
}

func (p *retryTiming) matching(ctx context.Context, phase string) error {
	rows, err := p.db.sql(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM tasks WHERE position(convert_to('%s','UTF8') IN task_queue_id)>0 ORDER BY task_id", p.activity.poll.TaskQueue.Name))
	if err != nil {
		return err
	}
	for _, row := range strings.Fields(rows) {
		data, err := hex.DecodeString(row)
		var task pb.AllocatedTaskInfo
		if err != nil || proto.Unmarshal(data, &task) != nil || task.GetData().GetRunId() != p.activity.execution.RunId {
			return fmt.Errorf("unexpected matching task")
		}
		if task.Data.ScheduledEventId != 5 {
			continue
		}
		created := task.Data.CreateTime.AsTime()
		fmt.Printf("retry matching phase=%s id=%d created=%s stamp=%d\n", phase, task.TaskId, created.UTC().Format(time.RFC3339Nano), task.Data.Stamp)
		if phase == "retry" && task.Data.Stamp == p.stamp && (p.queued.IsZero() || created.Before(p.queued)) {
			p.queued = created
		}
	}
	return nil
}

func (p *retryTiming) beforeFailure(ctx context.Context) error {
	info, err := p.state(ctx)
	if err != nil || info.Attempt != 1 || info.StartedEventId == 0 || info.Stamp != 0 {
		return fmt.Errorf("expected started first attempt: %v", err)
	}
	return p.matching(ctx, "before-failure")
}

func (p *retryTiming) afterFailure(ctx context.Context, sent, received time.Time) error {
	if os.Getenv("READER_STAMP") == "increment" {
		p.stamp = 1
	}
	info, err := p.state(ctx)
	if err != nil || info.Attempt != 2 || info.StartedEventId != 0 || info.Stamp != p.stamp || info.ScheduledTime == nil {
		return fmt.Errorf("bad attempt 2 state: %v", err)
	}
	p.due = info.ScheduledTime.AsTime()
	inferred := p.due.Add(-35 * time.Second)
	if inferred.Before(sent) || inferred.After(received) {
		return fmt.Errorf("persisted retry time outside failure RPC window: %s", p.due)
	}
	rows, err := p.db.sql(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM timer_tasks WHERE position(convert_to('%s','UTF8') IN data)>0", p.activity.execution.RunId))
	if err != nil {
		return err
	}
	count := 0
	for _, row := range strings.Fields(rows) {
		data, err := hex.DecodeString(row)
		var timer pb.TimerTaskInfo
		if err != nil || proto.Unmarshal(data, &timer) != nil {
			return fmt.Errorf("bad timer data")
		}
		if timer.TaskType != enums.TASK_TYPE_ACTIVITY_RETRY_TIMER {
			continue
		}
		count++
		delta := timer.VisibilityTime.AsTime().Sub(p.due)
		if timer.EventId != 5 || timer.ScheduleAttempt != 2 || timer.Stamp != p.stamp || delta < 0 || delta > time.Millisecond {
			return fmt.Errorf("retry timer event=%d attempt=%d stamp=%d offset=%s", timer.EventId, timer.ScheduleAttempt, timer.Stamp, delta)
		}
		fmt.Printf("retry deadline sent=%s rpc=%s scheduled=%s timer_delta=%s\n", sent.UTC().Format(time.RFC3339Nano), received.Sub(sent), p.due.UTC().Format(time.RFC3339Nano), delta)
	}
	if count != 1 {
		return fmt.Errorf("found %d retry timers", count)
	}
	// Leave Matching unpolled so dispatch has a durable creation timestamp.
	return awaitRestore(ctx, "retry task persisted in Matching", func(call context.Context) error {
		if err := p.matching(call, "retry"); err != nil {
			return err
		}
		if p.queued.IsZero() {
			return fmt.Errorf("no matching task for stamp %d", p.stamp)
		}
		return nil
	})
}

func (p *retryTiming) verify(second *wf.PollActivityTaskQueueResponse, received time.Time) error {
	start := second.StartedTime.AsTime()
	if !second.CurrentAttemptScheduledTime.AsTime().Equal(p.due) || start.Before(p.queued) || start.After(received) || (p.stamp == 1 && start.Before(p.due)) {
		return fmt.Errorf("retry timing mismatch due=%s queued=%s started=%s received=%s", p.due, p.queued, start, received)
	}
	fmt.Printf("retry timing verified stamp=%d created_offset=%s start_offset=%s delivery_offset=%s\n", p.stamp, p.queued.Sub(p.due), start.Sub(p.due), received.Sub(p.due))
	return nil
}
