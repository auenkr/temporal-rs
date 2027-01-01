package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	nexus "go.temporal.io/api/nexus/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	matching "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type expiryActivity struct {
	resetWorkflow
	run     client.WorkflowRun
	mode    string
	direct  bool
	timeout bool
}

const expiryShort = 8 * time.Second

func (a *expiryActivity) schedule(ctx context.Context, queue *tq.TaskQueue) error {
	sst := 90 * time.Second
	if a.mode == "expired" || a.mode == "short" {
		sst = expiryShort
	}
	return a.sendCommands(ctx, a.run.GetRunID(), &cmd.Command{
		CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes: &cmd.Command_ScheduleActivityTaskCommandAttributes{
			ScheduleActivityTaskCommandAttributes: &cmd.ScheduleActivityTaskCommandAttributes{
				ActivityId: a.mode, ActivityType: &common.ActivityType{Name: "expiry"}, TaskQueue: queue,
				ScheduleToStartTimeout: durationpb.New(sst), StartToCloseTimeout: durationpb.New(30 * time.Second),
				ScheduleToCloseTimeout: durationpb.New(2 * time.Minute),
				RetryPolicy:            &common.RetryPolicy{MaximumAttempts: 2, InitialInterval: durationpb.New(2 * time.Second), BackoffCoefficient: 1},
			},
		},
	})
}

func (a *expiryActivity) verify(ctx context.Context) error {
	if err := a.completeTask(ctx, a.run.GetRunID(), true); err != nil {
		return err
	}
	events, err := a.history(ctx, a.run.GetRunID())
	if err != nil {
		return err
	}
	var scheduled time.Time
	var scheduledID int64
	var starts, completed, timedOut int
	for _, event := range events {
		if attr := event.GetActivityTaskScheduledEventAttributes(); attr != nil {
			if scheduledID != 0 || attr.ActivityId != a.mode {
				return fmt.Errorf("duplicate or wrong activity schedule %s", a.mode)
			}
			scheduled, scheduledID = event.EventTime.AsTime(), event.EventId
		}
		if attr := event.GetActivityTaskStartedEventAttributes(); attr != nil {
			starts++
			want := int32(1)
			if a.direct && a.mode == "zero" {
				want = 2 // History materializes only the final successful attempt.
			}
			if attr.ScheduledEventId != scheduledID || attr.Attempt != want {
				return fmt.Errorf("unexpected start %s attempt %d", a.mode, attr.Attempt)
			}
		}
		if attr := event.GetActivityTaskCompletedEventAttributes(); attr != nil {
			completed++
			if attr.ScheduledEventId != scheduledID {
				return fmt.Errorf("wrong completion %s", a.mode)
			}
		}
		if attr := event.GetActivityTaskTimedOutEventAttributes(); attr != nil {
			timedOut++
			delay := event.EventTime.AsTime().Sub(scheduled)
			if attr.ScheduledEventId != scheduledID || attr.StartedEventId != 0 ||
				attr.Failure.GetTimeoutFailureInfo().GetTimeoutType() != enums.TIMEOUT_TYPE_SCHEDULE_TO_START ||
				delay < expiryShort-100*time.Millisecond || delay > expiryShort+8*time.Second {
				return fmt.Errorf("unexpected timeout %s after %s: %v", a.mode, delay, attr)
			}
			fmt.Printf("expiry timeout direct=%t mode=%s ms=%d\n", a.direct, a.mode, delay.Milliseconds())
		}
	}
	if scheduledID == 0 || starts != completed || starts+timedOut != 1 || (timedOut == 1) != a.timeout ||
		events[len(events)-1].EventType != enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED {
		return fmt.Errorf("expiry history %s starts=%d completed=%d timeouts=%d", a.mode, starts, completed, timedOut)
	}
	return nil
}

func (p pollProbe) expiryPoll(ctx context.Context, a *expiryActivity, attempt int32, schedule bool) error {
	ctx, cancel := context.WithTimeout(ctx, livePollLimit+900*time.Millisecond)
	defer cancel()
	identity := uuid.NewString()
	type result struct {
		task *matching.PollActivityTaskQueueResponse
		err  error
	}
	ch := make(chan result, 1)
	start := time.Now()
	go func() {
		task, err := p.service.PollActivityTaskQueue(ctx, &matching.PollActivityTaskQueueRequest{
			NamespaceId: p.ns, PollerId: uuid.NewString(),
			PollRequest: &wf.PollActivityTaskQueueRequest{Namespace: p.namespace, TaskQueue: p.queue, Identity: identity},
		})
		ch <- result{task, err}
	}()
	if schedule {
		if err := p.history(ctx, identity, true); err != nil {
			return err
		}
		if err := a.schedule(ctx, p.queue); err != nil {
			return err
		}
	}
	r := <-ch
	if r.err != nil || r.task == nil || time.Since(start) > livePollLimit {
		return fmt.Errorf("expiry poll %s: %v", a.mode, r.err)
	}
	if a.timeout {
		if proto.Size(r.task) != 0 {
			return fmt.Errorf("unexpected receipt on empty poll %s", a.mode)
		}
		return nil
	}
	task := r.task
	if !proto.Equal(task.WorkflowExecution, a.execution(a.run.GetRunID())) || task.ActivityId != a.mode ||
		task.Attempt != attempt || len(task.TaskToken) == 0 {
		return fmt.Errorf("unexpected expiry receipt %s %v attempt=%d", a.mode, task.WorkflowExecution, task.Attempt)
	}
	fmt.Printf("expiry receipt direct=%t mode=%s attempt=%d\n", a.direct, a.mode, attempt)
	api := a.env.Client.WorkflowService()
	if schedule && a.mode == "zero" {
		failed := time.Now()
		_, err := api.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{
			Namespace: p.namespace, Identity: identity, TaskToken: task.TaskToken,
			Failure: &failure.Failure{Message: "retry", FailureInfo: &failure.Failure_ApplicationFailureInfo{
				ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "ExpiryRetry"},
			}},
		})
		if err != nil {
			return err
		}
		if err := p.expiryPoll(ctx, a, 2, false); err != nil {
			return err
		}
		delay := time.Since(failed)
		fmt.Printf("expiry retry ms=%d\n", delay.Milliseconds())
		if delay < 1900*time.Millisecond || delay > livePollLimit {
			return fmt.Errorf("unexpected retry delay %s", delay)
		}
		return nil
	}
	_, err := api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{
		Namespace: p.namespace, TaskToken: task.TaskToken, Identity: identity,
	})
	return err
}

func (p pollProbe) expiryKey() string {
	return strings.ReplaceAll(p.ns, "-", "") + hex.EncodeToString([]byte(p.queue.Name)) + "02"
}

// Exercise missing result channels directly. These IDs were never registered,
// which reaches the same lookup failure as an expired or duplicate result.
func (p pollProbe) missingResults(ctx context.Context) error {
	_, queryErr := p.service.RespondQueryTaskCompleted(ctx, &matching.RespondQueryTaskCompletedRequest{
		NamespaceId: p.ns, TaskQueue: p.queue, TaskId: uuid.NewString(),
		CompletedRequest: &wf.RespondQueryTaskCompletedRequest{CompletedType: enums.QUERY_RESULT_TYPE_ANSWERED},
	})
	_, completedErr := p.service.RespondNexusTaskCompleted(ctx, &matching.RespondNexusTaskCompletedRequest{
		NamespaceId: p.ns, TaskQueue: p.queue, TaskId: uuid.NewString(),
		Request: &wf.RespondNexusTaskCompletedRequest{Response: &nexus.Response{
			Variant: &nexus.Response_CancelOperation{CancelOperation: &nexus.CancelOperationResponse{}},
		}},
	})
	_, failedErr := p.service.RespondNexusTaskFailed(ctx, &matching.RespondNexusTaskFailedRequest{
		NamespaceId: p.ns, TaskQueue: p.queue, TaskId: uuid.NewString(),
		Request: &wf.RespondNexusTaskFailedRequest{Failure: &failure.Failure{Message: "late"}},
	})
	for _, err := range []error{queryErr, completedErr, failedErr} {
		if status.Code(err) != codes.NotFound {
			return fmt.Errorf("expected missing result, got %v", err)
		}
	}
	return eventually(ctx, 5*time.Second, func() error {
		families, err := scrapePollMetrics(ctx, "root")
		if err != nil {
			return err
		}
		for _, op := range []string{"RespondQueryTaskCompleted", "RespondNexusTaskCompleted", "RespondNexusTaskFailed"} {
			metric, kind := "respond_nexus_failed", "Nexus"
			if op == "RespondQueryTaskCompleted" {
				metric, kind = "respond_query_failed", "Workflow"
			}
			var count float64
			for _, sample := range families[metric].GetMetric() {
				tags := make(map[string]string)
				for _, label := range sample.GetLabel() {
					tags[label.GetName()] = label.GetValue()
				}
				if tags["namespace"] == strings.ReplaceAll(p.namespace, "-", "_") && tags["operation"] == op &&
					tags["task_type"] == kind && strings.ReplaceAll(tags["taskqueue"], "_", "-") == p.queue.Name {
					count += sample.GetCounter().GetValue()
				}
			}
			if count != 1 {
				return fmt.Errorf("missing result %s %s count=%g", op, metric, count)
			}
		}
		fmt.Println("missing result query=1 nexus_completed=1 nexus_failed=1 status=NotFound")
		return nil
	})
}

func (p pollProbe) expiryMatches(ctx context.Context, want uint64) error {
	return eventually(ctx, 4*time.Second, func() error {
		families, err := scrapePollMetrics(ctx, "root")
		if err != nil {
			return err
		}
		var count uint64
		for _, sample := range families["syncmatch_latency"].GetMetric() {
			tags := make(map[string]string)
			for _, label := range sample.GetLabel() {
				tags[label.GetName()] = label.GetValue()
			}
			if tags["namespace"] == strings.ReplaceAll(p.namespace, "-", "_") && tags["operation"] == "AddActivityTask" &&
				tags["task_type"] == "Activity" && strings.ReplaceAll(tags["taskqueue"], "_", "-") == p.queue.Name {
				count += sample.GetHistogram().GetSampleCount()
			}
		}
		if count != want {
			return fmt.Errorf("syncmatch_latency samples=%d want=%d", count, want)
		}
		fmt.Printf("expiry syncmatch_latency samples=%d\n", count)
		return nil
	})
}

func (p pollProbe) expiryAck(ctx context.Context) (int64, error) {
	row, err := chainSQL(ctx, p.expiryKey(), `SELECT encode(data,'hex') FROM task_queues WHERE task_queue_id=decode(:'wid','hex');`)
	if err != nil {
		return 0, err
	}
	data, err := hex.DecodeString(row)
	var info persistence.TaskQueueInfo
	if err != nil || proto.Unmarshal(data, &info) != nil || info.Name != p.queue.Name || info.NamespaceId != p.ns ||
		info.TaskType != p.kind || len(info.Subqueues) > 0 && info.Subqueues[0].GetAckLevel() != info.AckLevel {
		return 0, fmt.Errorf("invalid activity checkpoint for %s", p.queue.Name)
	}
	return info.AckLevel, nil
}

func (p pollProbe) expiryRows(ctx context.Context, queued []*expiryActivity) (string, int64, int64, error) {
	rows, err := matchingTaskRows(ctx, p.queue.Name)
	if err != nil {
		return "", 0, 0, err
	}
	parts := strings.Fields(rows)
	if len(parts) != len(queued) {
		return "", 0, 0, fmt.Errorf("expiry rows=%d want=%d", len(parts), len(queued))
	}
	var first, last int64
	for i, row := range parts {
		fields := strings.Split(row, "|")
		if len(fields) != 4 || fields[0] != p.expiryKey() || fields[3] != "priority" {
			return "", 0, 0, fmt.Errorf("unexpected activity partition or store")
		}
		raw, err := hex.DecodeString(fields[2])
		var task persistence.AllocatedTaskInfo
		if err != nil || proto.Unmarshal(raw, &task) != nil || fmt.Sprint(task.TaskId) != fields[1] || task.TaskId <= last {
			return "", 0, 0, fmt.Errorf("invalid activity row %d", i)
		}
		a, info := queued[i], task.GetData()
		if info.GetWorkflowId() != a.id || info.GetRunId() != a.run.GetRunID() || info.GetNamespaceId() != p.ns || info.CreateTime == nil {
			return "", 0, 0, fmt.Errorf("wrong activity row %d", i)
		}
		want := map[string]time.Duration{"expired": -time.Second, "short": expiryShort}[a.mode]
		if (info.ExpiryTime == nil) != (want == 0) || want != 0 && info.ExpiryTime.AsTime().Sub(info.CreateTime.AsTime()) != want {
			return "", 0, 0, fmt.Errorf("unexpected expiry %s created=%v expires=%v", a.mode, info.CreateTime, info.ExpiryTime)
		}
		if i == 0 {
			first = task.TaskId
		}
		last = task.TaskId
	}
	return rows, first, last, nil
}

func (e *Env) matchingTaskExpiry(ctx context.Context, ns, pair string, peer *cluster.Cluster, svc matching.MatchingServiceClient,
	route func(string, int, enums.TaskQueueType) (string, error), membership func(int32) error) error {
	p := pollProbe{svc, e.Namespace, ns, &tq.TaskQueue{Kind: enums.TASK_QUEUE_KIND_NORMAL}, enums.TASK_QUEUE_TYPE_ACTIVITY}
	check := func() error {
		addr, err := route(p.queue.Name, 0, p.kind)
		if err != nil || addr != "127.0.0.1:7335" {
			return fmt.Errorf("activity owner %s: %v", addr, err)
		}
		return nil
	}
	if err := eventually(ctx, 40*time.Second, func() error {
		p.queue.Name = "expiry-at-" + uuid.NewString()
		return check()
	}); err != nil {
		return err
	}
	order := strings.Split(pair, "-")
	stop := func() error {
		if err := peer.StopService("matching"); err != nil {
			return err
		}
		if err := membership(1); err != nil {
			return err
		}
		return e.Cluster.WaitHistoryMatching(ctx, 1)
	}
	rejoin := func(pid int) error {
		if err := peer.ReplaceMatchingPeer(order[0], pid); err != nil {
			return err
		}
		if err := membership(2); err != nil {
			return err
		}
		if err := e.Cluster.WaitHistoryMatching(ctx, 2); err != nil {
			return err
		}
		return eventually(ctx, 40*time.Second, check)
	}
	var all, queued []*expiryActivity
	var rows string
	var first, last int64
	for _, direct := range []bool{true, false} {
		// Live work on either side of the expired rows bounds the ACK.
		for _, mode := range []string{"zero", "expired", "short", "absent"} {
			id := mode + "-" + uuid.NewString()
			w := resetWorkflow{env: e, namespaceID: ns, id: id, queue: "expiry-wft-" + uuid.NewString()}
			run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
				ID: id, TaskQueue: w.queue, WorkflowExecutionTimeout: 3 * time.Minute,
			}, completeWorkflow, id)
			if err != nil {
				return err
			}
			a := &expiryActivity{w, run, mode, direct, mode == "expired" || !direct && mode == "short"}
			all = append(all, a)
			if direct {
				if err := p.expiryPoll(ctx, a, 1, true); err != nil {
					return err
				}
				if _, _, _, err := p.expiryRows(ctx, nil); err != nil {
					return err
				}
				// Four waiting polls plus the retry on zero. The expired task
				// counts as claimed even though no receipt reaches the worker.
				if err := p.expiryMatches(ctx, uint64(len(all)+1)); err != nil {
					return err
				}
				continue
			}
			if err := a.schedule(ctx, p.queue); err != nil {
				return err
			}
			queued = append(queued, a)
			if err := eventually(ctx, 5*time.Second, func() error {
				rows, first, last, err = p.expiryRows(ctx, queued)
				return err
			}); err != nil {
				return err
			}
		}
	}
	if err := p.expiryMatches(ctx, 5); err != nil {
		return err
	}
	if err := p.missingResults(ctx); err != nil {
		return err
	}
	pid := peer.PIDs()["matching"]
	if err := stop(); err != nil {
		return err
	}
	ack, err := p.expiryAck(ctx)
	if err != nil || ack >= first {
		return fmt.Errorf("premature ack %d first=%d: %v", ack, first, err)
	}
	if err := rejoin(pid); err != nil {
		return err
	}
	if err := waitForGCInterval(ctx); err != nil {
		return err
	}
	if after, _, _, err := p.expiryRows(ctx, queued); err != nil || after != rows {
		return fmt.Errorf("activity backlog changed across handover: %v", err)
	}
	for _, index := range []int{0, 3} {
		if index == 3 {
			if err := waitForGCInterval(ctx); err != nil {
				return err
			}
		}
		if err := p.expiryPoll(ctx, queued[index], 1, false); err != nil {
			return err
		}
	}
	for _, a := range all {
		if err := a.verify(ctx); err != nil {
			return err
		}
	}
	if err := eventually(ctx, 5*time.Second, func() error {
		_, _, _, err := p.expiryRows(ctx, nil)
		return err
	}); err != nil {
		return err
	}
	pid = peer.PIDs()["matching"]
	if err := stop(); err != nil {
		return err
	}
	final, err := p.expiryAck(ctx)
	if err != nil || final < last {
		return fmt.Errorf("final ack %d below %d: %v", final, last, err)
	}
	if err := rejoin(pid); err != nil {
		return err
	}
	if err := p.expiryPoll(ctx, queued[1], 0, false); err != nil {
		return err
	}
	if restored, err := p.expiryAck(ctx); err != nil || restored < final {
		return fmt.Errorf("restart ack %d below %d: %v", restored, final, err)
	}
	if _, _, _, err := p.expiryRows(ctx, nil); err != nil {
		return err
	}
	fmt.Printf("expiry owner=%s->%s workflows=8 timeout=3 receipts=6 ack=%d->%d last=%d empty=true\n", order[1], order[0], ack, final, last)
	return nil
}
