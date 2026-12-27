package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

func HistoryActivityOverdue(impl string) Scenario {
	return overdueScenario(impl, "history_activity_overdue", false)
}

func HistoryActivityOverduePoll(impl string) Scenario {
	return overdueScenario(impl, "history_activity_overdue_poll", true)
}

func overdueScenario(impl, name string, poll bool) Scenario {
	return Scenario{Name: name, Once: true, Run: func(ctx context.Context, env *Env) error {
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		probe := expirationProbe{label: "overdue", maximum: 2, unpolled: true, delay: 30 * time.Second, budget: 50 * time.Second}
		probe.resetWorkflow = resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: uuid.NewString(), queue: "overdue-" + uuid.NewString()}
		if err := probe.startExpiration(ctx); err != nil {
			return err
		}
		if err := probe.checkPendingExpiration(ctx, false); err != nil {
			return err
		}
		if err := env.Cluster.StopService("history"); err != nil {
			return err
		}
		before, err := probe.queuedDeadlines(ctx)
		if err != nil {
			return err
		}
		closeAt := probe.first.Add(probe.budget)
		if time.Until(probe.retry) < time.Second || closeAt.Sub(probe.retry) < 5*time.Second {
			return fmt.Errorf("insufficient timer separation: now=%v retry=%v close=%v", time.Now(), probe.retry, closeAt)
		}
		wait := time.NewTimer(time.Until(closeAt.Add(2 * time.Second)))
		defer wait.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wait.C:
		}
		after, err := probe.queuedDeadlines(ctx)
		if err != nil {
			return err
		}
		if before != after || !time.Now().After(closeAt.Add(time.Millisecond*2)) {
			return fmt.Errorf("expected unchanged overdue retry and close tasks")
		}
		fmt.Println("failure limit overdue=retry,close unchanged=true")
		if poll {
			return probe.pollOverdue(ctx, impl)
		}
		if err := env.Cluster.StartStoppedHistory(ctx, impl); err != nil {
			return err
		}
		if err := probe.checkExpired(ctx, false); err != nil {
			return err
		}
		events, err := probe.history(ctx, probe.runID)
		if err != nil {
			return err
		}
		if err := probe.swapHistory(ctx, "go"); err != nil {
			return err
		}
		if err := probe.checkExpired(ctx, true); err != nil {
			return err
		}
		reloaded, err := probe.history(ctx, probe.runID)
		if err != nil {
			return err
		}
		if !proto.Equal(&historypb.History{Events: events}, &historypb.History{Events: reloaded}) {
			return fmt.Errorf("terminal history changed across takeover")
		}
		return nil
	}}
}

func (probe expirationProbe) queuedDeadlines(ctx context.Context) ([2]string, error) {
	var tasks [2]string
	rows, err := chainSQL(ctx, probe.runID, timersInQueue)
	if err != nil {
		return tasks, err
	}
	for _, row := range strings.Fields(rows) {
		data, err := hex.DecodeString(row)
		if err != nil {
			return tasks, err
		}
		var timer persistencespb.TimerTaskInfo
		if err := proto.Unmarshal(data, &timer); err != nil {
			return tasks, err
		}
		if timer.GetRunId() != probe.runID || timer.GetWorkflowId() != probe.id || timer.GetNamespaceId() != probe.namespaceID || timer.GetEventId() != 5 {
			continue
		}
		var slot int
		var want time.Time
		switch {
		case timer.GetTaskType() == enumsspb.TASK_TYPE_ACTIVITY_RETRY_TIMER && timer.GetScheduleAttempt() == 2:
			slot, want = 0, probe.retry
		case timer.GetTaskType() == enumsspb.TASK_TYPE_ACTIVITY_TIMEOUT && timer.GetTimeoutType() == enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE:
			slot, want = 1, probe.first.Add(probe.budget)
		default:
			continue
		}
		if tasks[slot] != "" || timer.GetVisibilityTime().AsTime().Sub(want).Abs() > 2*time.Millisecond {
			return tasks, fmt.Errorf("duplicate or mistimed task: %v expected %v", &timer, want)
		}
		tasks[slot] = row
	}
	if tasks[0] == "" || tasks[1] == "" {
		return tasks, fmt.Errorf("missing persisted timer: retry=%t close=%t", tasks[0] != "", tasks[1] != "")
	}
	return tasks, nil
}
