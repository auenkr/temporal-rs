package scenarios

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/common/expfmt"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// HistoryActivityMetrics ends one attempt in each way and compares every activity series of the
// History service with those that the pinned Go sources record.
var HistoryActivityMetrics = Scenario{Name: "history_activity_metrics", Once: true, Run: func(ctx context.Context, env *Env) error {
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	service := env.Client.WorkflowService()
	payload := func(value string) *commonpb.Payloads {
		return &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte(value)}}}
	}
	failure := func(final bool) *failurepb.Failure {
		return &failurepb.Failure{Message: "failure", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "metrics", NonRetryable: final}}}
	}
	start := func(name string, change func(*commandpb.ScheduleActivityTaskCommandAttributes)) (pausedWorkflow, []byte, error) {
		queue := "activity_metrics_" + name
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "metrics")
		if err != nil {
			return pausedWorkflow{}, nil, err
		}
		w := pausedWorkflow{resetWorkflow: resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: run.GetID(), queue: queue}, runID: run.GetRunID()}
		schedule := &commandpb.ScheduleActivityTaskCommandAttributes{
			ActivityId: "a", ActivityType: &commonpb.ActivityType{Name: "activity"}, TaskQueue: &taskqueuepb.TaskQueue{Name: queue},
			StartToCloseTimeout: durationpb.New(10 * time.Minute), RetryPolicy: &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Hour), MaximumAttempts: 5},
		}
		if change != nil {
			change(schedule)
		}
		if err := w.sendCommands(ctx, w.runID, &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes:  &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: schedule},
		}); err != nil {
			return pausedWorkflow{}, nil, err
		}
		task, err := w.pollActivity(ctx)
		return w, task.GetTaskToken(), err
	}

	// A failed attempt that is retried, then a completion by ID during the backoff.
	w, token, err := start("retry", nil)
	if err != nil {
		return fmt.Errorf("retry: %w", err)
	}
	for _, details := range []*commonpb.Payloads{payload("progress"), nil} {
		if _, err := service.RecordActivityTaskHeartbeat(ctx, &ws.RecordActivityTaskHeartbeatRequest{Namespace: env.Namespace, TaskToken: token, Details: details}); err != nil {
			return fmt.Errorf("heartbeat: %w", err)
		}
	}
	if _, err := service.RespondActivityTaskFailed(ctx, &ws.RespondActivityTaskFailedRequest{Namespace: env.Namespace, TaskToken: token, Failure: failure(false), LastHeartbeatDetails: payload("last")}); err != nil {
		return fmt.Errorf("retried failure: %w", err)
	}
	if err := w.staleHeartbeat(ctx); err != nil {
		return err
	}
	if _, err := service.RespondActivityTaskCompletedById(ctx, &ws.RespondActivityTaskCompletedByIdRequest{Namespace: env.Namespace, WorkflowId: w.id, RunId: w.runID, ActivityId: "a", Result: payload("result")}); err != nil {
		return fmt.Errorf("completion by ID: %w", err)
	}

	if _, token, err = start("complete", nil); err != nil {
		return fmt.Errorf("complete: %w", err)
	}
	if _, err := service.RespondActivityTaskCompleted(ctx, &ws.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, TaskToken: token}); err != nil {
		return fmt.Errorf("completion: %w", err)
	}

	if _, token, err = start("fail", nil); err != nil {
		return fmt.Errorf("fail: %w", err)
	}
	if _, err := service.RespondActivityTaskFailed(ctx, &ws.RespondActivityTaskFailedRequest{Namespace: env.Namespace, TaskToken: token, Failure: failure(true)}); err != nil {
		return fmt.Errorf("final failure: %w", err)
	}

	if w, token, err = start("cancel", nil); err != nil {
		return fmt.Errorf("cancel: %w", err)
	}
	if err := w.signal(ctx, w.runID, "cancel"); err != nil {
		return err
	}
	if err := w.sendCommands(ctx, w.runID, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
		Attributes:  &commandpb.Command_RequestCancelActivityTaskCommandAttributes{RequestCancelActivityTaskCommandAttributes: &commandpb.RequestCancelActivityTaskCommandAttributes{ScheduledEventId: 5}},
	}); err != nil {
		return err
	}
	if _, err := service.RespondActivityTaskCanceled(ctx, &ws.RespondActivityTaskCanceledRequest{Namespace: env.Namespace, TaskToken: token}); err != nil {
		return fmt.Errorf("cancellation: %w", err)
	}

	// The last attempt runs out of time.
	if w, _, err = start("timeout", func(schedule *commandpb.ScheduleActivityTaskCommandAttributes) {
		schedule.StartToCloseTimeout = durationpb.New(time.Second)
		schedule.RetryPolicy.MaximumAttempts = 1
		schedule.Input = payload("input")
	}); err != nil {
		return fmt.Errorf("timeout: %w", err)
	}
	if err := eventually(ctx, 30*time.Second, func() error {
		events, err := w.history(ctx, w.runID)
		if err != nil {
			return err
		}
		if !slices.ContainsFunc(events, func(event *historypb.HistoryEvent) bool {
			return event.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT
		}) {
			return errors.New("the activity has not timed out")
		}
		return nil
	}); err != nil {
		return err
	}

	// A missed heartbeat that is retried.
	if w, _, err = start("heartbeat", func(schedule *commandpb.ScheduleActivityTaskCommandAttributes) {
		schedule.HeartbeatTimeout = durationpb.New(time.Second)
	}); err != nil {
		return fmt.Errorf("heartbeat timeout: %w", err)
	}
	if err := eventually(ctx, 30*time.Second, func() error {
		description, err := env.Client.DescribeWorkflowExecution(ctx, w.id, w.runID)
		if err != nil {
			return err
		}
		if pending := description.GetPendingActivities(); len(pending) != 1 || pending[0].GetAttempt() != 2 {
			return fmt.Errorf("the missed heartbeat has not been retried: %v", pending)
		}
		return nil
	}); err != nil {
		return err
	}

	want := map[string]float64{}
	add := func(metric, operation string, value float64, labels ...string) {
		labels = append(labels, "operation="+operation)
		slices.Sort(labels)
		want[metric+"{"+strings.Join(labels, ",")+"}"] += value
	}
	ended := func(operation, queue, activityType string, metrics ...string) {
		for _, metric := range metrics {
			metric, timeout, _ := strings.Cut(metric, "/")
			labels := []string{"workflowType=metrics", "activityType=" + activityType, "taskqueue=activity_metrics_" + queue, "versioning_behavior=Unspecified"}
			if timeout != "" {
				labels = append(labels, "timeout_type="+timeout)
			}
			add(metric, operation, 1, labels...)
		}
	}
	const (
		heartbeat = "RecordActivityTaskHeartbeat"
		completed = "RespondActivityTaskCompleted"
		failed    = "RespondActivityTaskFailed"
		canceled  = "RespondActivityTaskCanceled"
		timedOut  = "TimerActiveTaskActivityTimeout"
		attempt   = "activity_end_to_end_latency"
		close     = "activity_start_to_close_latency"
		overall   = "activity_schedule_to_close_latency"
	)
	ended(failed, "retry", "activity", attempt, close, "activity_task_fail")
	// The frontend does not know the type of an activity that is completed by ID.
	ended(completed, "retry", "_unknown_", overall, "activity_success")
	ended(completed, "complete", "activity", attempt, close, overall, "activity_success")
	ended(failed, "fail", "activity", attempt, close, overall, "activity_task_fail", "activity_fail")
	ended(canceled, "cancel", "activity", attempt, close, overall, "activity_cancel")
	ended(timedOut, "timeout", "activity", overall, "activity_task_timeout/StartToClose", "activity_timeout/StartToClose")
	ended(timedOut, "heartbeat", "activity", "activity_task_timeout/Heartbeat")
	add("start_to_close_timeout", timedOut, 1, "first_attempt=true", "versioning_behavior=Unspecified")
	add("activity_heartbeat_count", heartbeat, 2, "has_details=true")
	add("activity_heartbeat_count", heartbeat, 1, "has_details=false")
	add("activity_payload_size", heartbeat, float64(proto.Size(payload("progress"))+proto.Size(payload("last"))))
	add("activity_payload_size", completed, float64(proto.Size(payload("result"))))
	add("activity_payload_size", failed, float64(proto.Size(failure(true))))
	add("activity_payload_size", "RecordActivityTaskStarted", float64(proto.Size(payload("input"))))
	// Two attempts of the handler.
	add("stale_mutable_state", heartbeat, 2)

	var got map[string]float64
	err = eventually(ctx, 15*time.Second, func() error {
		if got, err = activitySeries(ctx, env.Namespace); err != nil {
			return err
		}
		var differences []error
		for key, value := range want {
			if got[key] != value {
				differences = append(differences, fmt.Errorf("%s = %g, want %g", key, got[key], value))
			}
		}
		for key, value := range got {
			if _, ok := want[key]; !ok {
				differences = append(differences, fmt.Errorf("unexpected %s = %g", key, value))
			}
		}
		return errors.Join(differences...)
	})
	keys := make([]string, 0, len(got))
	for key := range got {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		fmt.Printf("activity-metrics %s %g\n", key, got[key])
	}
	return err
}}

// staleHeartbeat names an event that the workflow has not reached.
func (w pausedWorkflow) staleHeartbeat(ctx context.Context) error {
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	ahead, err := tasktoken.NewSerializer().Serialize(tasktoken.NewActivityTaskToken(w.namespaceID, w.id, w.runID, 6, "a", "activity", 1, nil, common.EmptyVersion, common.EmptyVersion, nil, 0))
	if err != nil {
		return err
	}
	_, err = history.NewHistoryServiceClient(conn).RecordActivityTaskHeartbeat(ctx, &history.RecordActivityTaskHeartbeatRequest{NamespaceId: w.namespaceID, HeartbeatRequest: &ws.RecordActivityTaskHeartbeatRequest{Namespace: w.env.Namespace, TaskToken: ahead}})
	if err := terminalStatus(err, consts.ErrStaleState); err != nil {
		return fmt.Errorf("stale heartbeat: %w", err)
	}
	return nil
}

// activitySeries reads the activity metrics of the History service: counters by value and timers
// by their number of samples. Empty labels are the same as absent ones in Prometheus.
func activitySeries(ctx context.Context, namespace string) (map[string]float64, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:9097/metrics", nil)
	if err != nil {
		return nil, err
	}
	response, err := (&http.Client{Timeout: 3 * time.Second}).Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("History metrics status %d", response.StatusCode)
	}
	var parser expfmt.TextParser
	families, err := parser.TextToMetricFamilies(response.Body)
	if err != nil {
		return nil, fmt.Errorf("parse History metrics: %w", err)
	}
	names := []string{
		"activity_end_to_end_latency", "activity_start_to_close_latency", "activity_schedule_to_close_latency",
		"activity_success", "activity_fail", "activity_task_fail", "activity_cancel", "activity_task_timeout", "activity_timeout",
		"activity_heartbeat_count", "activity_payload_size", "stale_mutable_state",
		"start_to_close_timeout", "schedule_to_start_timeout", "schedule_to_close_timeout", "heartbeat_timeout",
	}
	// Both reporters replace hyphens in label values.
	namespace = strings.ReplaceAll(namespace, "-", "_")
	series := make(map[string]float64)
	for _, name := range names {
		for _, sample := range families[name].GetMetric() {
			var labels []string
			owner := ""
			for _, label := range sample.GetLabel() {
				switch {
				case label.GetName() == "namespace":
					owner = label.GetValue()
				case label.GetName() != "service_name" && label.GetValue() != "":
					labels = append(labels, label.GetName()+"="+label.GetValue())
				}
			}
			if owner != namespace && name != "stale_mutable_state" {
				continue
			}
			// Other operations may meet stale state in the background.
			if name == "stale_mutable_state" && !slices.Contains(labels, "operation=RecordActivityTaskHeartbeat") {
				continue
			}
			slices.Sort(labels)
			value := sample.GetCounter().GetValue()
			if histogram := sample.GetHistogram(); histogram != nil {
				value = float64(histogram.GetSampleCount())
			}
			series[name+"{"+strings.Join(labels, ",")+"}"] += value
		}
	}
	return series, nil
}
