package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/workflow"
	enums "go.temporal.io/server/api/enums/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const calendarSchedule = "* * * * *"

func calendarChild(ctx workflow.Context) (int, error) {
	var n int
	if workflow.HasLastCompletionResult(ctx) {
		if err := workflow.GetLastCompletionResult(ctx, &n); err != nil {
			return 0, err
		}
	}
	return n + 1, nil
}

func calendarParent(ctx workflow.Context, name, schedule string, enter time.Time, lifetime time.Duration) error {
	if err := workflow.Sleep(ctx, enter.Sub(workflow.Now(ctx))); err != nil {
		return err
	}
	opts := workflow.ChildWorkflowOptions{
		WorkflowID: name, CronSchedule: schedule, WorkflowExecutionTimeout: lifetime, WorkflowRunTimeout: lifetime,
	}
	return workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, opts), calendarChild).Get(ctx, nil)
}

type calendarCase struct {
	name, schedule string
	boundary       time.Time
	// Expected absolute minutes relative to the boundary, including the
	// final tick preempted by expiration. The first positive tick is pending.
	minutes []int
}

func (c calendarCase) tick(i int) time.Time {
	return c.boundary.Add(time.Duration(c.minutes[i]) * time.Minute)
}

type calendarChain struct {
	calendarCase
	parent         *common.WorkflowExecution
	first, pending string
	skips          int
	expires        time.Time
	target         time.Time
	offset         time.Duration
	observed       bool
	closed         *history.History
}

// Build expectations from zone transitions, independently of either cron parser.
func calendarCases() ([]calendarCase, error) {
	year := time.Now().UTC().Year() + 1
	newYear := time.Date(year, time.January, 1, 0, 0, 0, 0, time.UTC)
	if time.Until(newYear) < time.Hour {
		newYear = newYear.AddDate(1, 0, 0)
	}
	zone, err := time.LoadLocation("America/New_York")
	if err != nil {
		return nil, err
	}
	_, spring := time.Date(year, time.January, 1, 0, 0, 0, 0, zone).ZoneBounds()
	_, fall := spring.ZoneBounds()
	if spring.Add(-time.Minute).Format("15:04 -0700") != "01:59 -0500" || spring.Format("15:04 -0700") != "03:00 -0400" ||
		fall.Add(-time.Hour).Format("15:04 -0700") != "01:00 -0400" || fall.Format("15:04 -0700") != "01:00 -0500" {
		return nil, fmt.Errorf("unexpected New York transition data %v %v", spring, fall)
	}
	for time.Date(year, time.March, 0, 0, 0, 0, 0, time.UTC).Day() != 29 {
		year++
	}
	leap := time.Date(year, time.March, 1, 0, 0, 0, 0, time.UTC)
	return []calendarCase{
		{"yearBoundary", calendarSchedule, newYear, []int{-1, 0, 1}},
		{"leapBoundary", calendarSchedule, leap, []int{-1, 0, 1, 2}},
		// No 02:xx slots exist. The first 03:00 slot follows 01:59 by a minute.
		{"springGap", "CRON_TZ=America/New_York 0,1,2,59 1,2,3 * * *", spring.UTC(), []int{-1, 0, 1, 2}},
		// 01:01 EDT, 01:02 EDT, 01:00 EST, 01:01 EST, then expiry before 01:02 EST.
		{"fallFold", "TZ=America/New_York 0,1,2 1 * * *", fall.UTC(), []int{-59, -58, 0, 1, 2}},
	}, nil
}

func (w *HistoryTimeWrites) startCalendar(ctx context.Context, e *Env) error {
	cases, err := calendarCases()
	if err != nil {
		return err
	}
	for _, test := range cases {
		name := test.name
		enter := test.tick(0).Add(-30 * time.Second)
		lifetime := test.tick(len(test.minutes) - 2).Add(35 * time.Second).Sub(enter)
		input, err := converter.GetDefaultDataConverter().ToPayloads(name, test.schedule, enter, lifetime)
		if err != nil {
			return err
		}
		window := time.Until(test.boundary.Add(8 * time.Second))
		start, err := e.Client.WorkflowService().StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
			Namespace: e.Namespace, WorkflowId: "parent-" + name, RequestId: uuid.NewString(), Input: input,
			WorkflowType: &common.WorkflowType{Name: "calendarParent"}, TaskQueue: &tq.TaskQueue{Name: taskQueue},
			WorkflowRunTimeout: durationpb.New(window + time.Hour), WorkflowTaskTimeout: durationpb.New(10 * time.Second),
			TimeSkippingConfig: &common.TimeSkippingConfig{Enabled: true, FastForwardConfig: &common.FastForwardConfig{
				Id: "calendar", Duration: durationpb.New(window), EnableFastForwardPropagation: true}},
		})
		if err != nil {
			return err
		}
		c := &calendarChain{calendarCase: test, parent: &common.WorkflowExecution{WorkflowId: "parent-" + name, RunId: start.RunId}}
		for i, minute := range test.minutes {
			if minute > 0 {
				c.skips = i + 1
				break
			}
		}
		if err := eventually(ctx, 16*time.Second, func() error {
			r, err := deliveryHistory(ctx, e, &common.WorkflowExecution{WorkflowId: name})
			if err != nil {
				return err
			}
			a := r.Events[0].GetWorkflowExecutionStartedEventAttributes()
			prop := a.GetTimeSkippingStatePropagation()
			if len(r.Events) != 2 || prop.GetInitialSkipCount() != int32(c.skips-1) || !r.Events[1].GetWorkflowExecutionTimeSkippingTransitionedEventAttributes().GetDisabledAfterFastForward() {
				return fmt.Errorf("waiting for backoff %d %s: %v", c.skips, name, r)
			}
			c.first, c.pending = a.FirstExecutionRunId, a.OriginalExecutionRunId
			c.target = prop.FastForwardTargetTime.AsTime()
			c.expires = a.WorkflowExecutionExpirationTime.AsTime()
			c.offset = prop.InitialSkippedDuration.AsDuration() + c.target.Sub(r.Events[1].EventTime.AsTime())
			if c.target.Before(c.boundary) || c.target.After(c.boundary.Add(15*time.Second)) || time.Until(c.expires.Add(-c.offset)) < 15*time.Second {
				return fmt.Errorf("invalid calendar window %v", r)
			}
			return nil
		}); err != nil {
			return err
		}
		if err := c.checkDeadline(ctx); err != nil {
			return err
		}
		w.calendar = append(w.calendar, c)
	}
	return nil
}

// A run timeout can mask a missing chain timer, so inspect the latter
// independently before replacing History. Earlier offsets leave stale rows.
func (c *calendarChain) checkDeadline(ctx context.Context) error {
	rows, err := chainSQL(ctx, c.name, "SELECT encode(data,'hex') FROM timer_tasks WHERE position(convert_to(:'wid','UTF8') IN data)>0")
	if err != nil {
		return err
	}
	due := c.expires.Add(-c.offset).Add(time.Millisecond).Truncate(time.Millisecond)
	found := 0
	for _, raw := range strings.Fields(rows) {
		data, err := hex.DecodeString(raw)
		var task p.TimerTaskInfo
		if err != nil || proto.Unmarshal(data, &task) != nil {
			return fmt.Errorf("invalid calendar timer")
		}
		if task.WorkflowId == c.name && task.TaskType == enums.TASK_TYPE_WORKFLOW_EXECUTION_TIMEOUT && task.VisibilityTime.AsTime().Equal(due) {
			if task.FirstRunId != c.first || task.RunId != "" {
				return fmt.Errorf("wrong chain timer %v", &task)
			}
			found++
		}
	}
	if found != 1 {
		return fmt.Errorf("%s execution timers at %v: %d", c.name, due, found)
	}
	return nil
}

func (w *HistoryTimeWrites) verifyCalendar(ctx context.Context, e *Env, ns string) error {
	for _, c := range w.calendar {
		// Administrative repair restarts execution timeouts, so preserve
		// the original deadline through both owner changes for these cases.
		if !c.observed && c.skips < len(c.minutes) {
			r, err := deliveryHistory(ctx, e, &common.WorkflowExecution{WorkflowId: c.name, RunId: c.pending})
			if err != nil || len(r.Events) != 2 || !time.Now().Before(c.tick(c.skips-1).Add(-c.offset)) {
				return fmt.Errorf("expected %s tick %d still pending %v %v", c.name, c.skips, r, err)
			}
			fmt.Printf("TIME_CALENDAR %s pending=%d\n", c.name, c.skips)
		} else {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Until(c.expires.Add(-c.offset))):
			}
			if err := eventually(ctx, 12*time.Second, func() error { return c.checkClosed(ctx, e, ns) }); err != nil {
				return fmt.Errorf("%s: %w", c.name, err)
			}
		}
		c.observed = true
	}
	return nil
}

func (c *calendarChain) checkClosed(ctx context.Context, e *Env, ns string) error {
	parent, err := deliveryHistory(ctx, e, c.parent)
	if err != nil {
		return err
	}
	if parent.Events[len(parent.Events)-1].GetWorkflowExecutionFailedEventAttributes() == nil || (c.closed != nil && !proto.Equal(parent, c.closed)) {
		return fmt.Errorf("expected failed parent %v", parent)
	}
	completed := len(c.minutes) - 1
	prev, id := "", c.first
	var offset time.Duration
	for i := 0; i <= completed; i++ {
		r, err := deliveryHistory(ctx, e, &common.WorkflowExecution{WorkflowId: c.name, RunId: id})
		if err != nil {
			return err
		}
		a := r.Events[0].GetWorkflowExecutionStartedEventAttributes()
		p := a.GetTimeSkippingStatePropagation()
		if a.GetCronSchedule() != c.schedule || a.GetAttempt() != 1 || a.GetInitiator() != api.CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE ||
			a.GetFirstExecutionRunId() != c.first || a.GetContinuedExecutionRunId() != prev || a.GetOriginalExecutionRunId() != id || !proto.Equal(a.ParentWorkflowExecution, c.parent) ||
			!a.WorkflowExecutionExpirationTime.AsTime().Equal(c.expires) || !p.GetFastForwardTargetTime().AsTime().Equal(c.target) || p.GetInitialSkipCount() != int32(min(i, c.skips)) ||
			(i > 0 && p.GetInitialSkippedDuration().AsDuration() != offset) || (i == c.skips-1 && id != c.pending) {
			return fmt.Errorf("calendar ancestry at %d: %v", i, a)
		}
		offset = p.InitialSkippedDuration.AsDuration()
		due := r.Events[0].EventTime.AsTime().Add(a.FirstWorkflowTaskBackoff.AsDuration())
		boundary := c.tick(i)
		if due.Before(boundary) || due.After(boundary.Add(1100*time.Millisecond)) {
			return fmt.Errorf("tick %d due %v, expected %v", i, due, boundary)
		}
		index := 1
		if i < c.skips {
			skip := r.Events[1].GetWorkflowExecutionTimeSkippingTransitionedEventAttributes()
			if !skip.GetTargetTime().AsTime().Equal(minTime(due, c.target)) || skip.GetDisabledAfterFastForward() != (i == c.skips-1) {
				return fmt.Errorf("wrong tick skip %v", r)
			}
			offset += skip.TargetTime.AsTime().Sub(r.Events[1].EventTime.AsTime())
			index++
		}
		if i == completed {
			last := r.Events[len(r.Events)-1]
			close := last.GetWorkflowExecutionTimedOutEventAttributes()
			if len(r.Events) != index+1 || close.GetRetryState() != api.RETRY_STATE_TIMEOUT || close.GetNewExecutionRunId() != "" || last.EventTime.AsTime().Before(c.expires) || !last.EventTime.AsTime().Before(due) {
				return fmt.Errorf("expected child expiry during backoff %v", r)
			}
			break
		}
		var result int
		last := r.Events[len(r.Events)-1].GetWorkflowExecutionCompletedEventAttributes()
		if len(r.Events) != index+4 || r.Events[index].GetWorkflowTaskScheduledEventAttributes() == nil || r.Events[index].EventTime.AsTime().Before(due) ||
			last.GetNewExecutionRunId() == "" || converter.GetDefaultDataConverter().FromPayloads(last.GetResult(), &result) != nil || result != i+1 {
			return fmt.Errorf("expected one on-time task at tick %d: %v", i, r)
		}
		prev, id = id, last.NewExecutionRunId
	}
	started, timedOut := 0, 0
	for _, ev := range parent.Events {
		if a := ev.GetChildWorkflowExecutionStartedEventAttributes(); a != nil && a.WorkflowExecution.GetRunId() == c.first {
			started++
		}
		if a := ev.GetChildWorkflowExecutionTimedOutEventAttributes(); a != nil && a.WorkflowExecution.GetRunId() == id {
			timedOut++
		}
	}
	rows, err := repairRows(ctx, ns, e.Client.GetWorkflow(ctx, c.name, id), `SELECT count(*) FROM executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid'`)
	if err != nil || rows != fmt.Sprint(completed+1) || started != 1 || timedOut != 1 {
		return fmt.Errorf("unexpected parent links %d/%d rows=%s %v", started, timedOut, rows, err)
	}
	c.closed = parent
	fmt.Printf("TIME_CALENDAR %s completed=%d skips=%d timeout=1 parent=failed rows=%s\n", c.name, completed, c.skips, rows)
	return nil
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
