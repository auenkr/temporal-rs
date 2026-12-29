package migration

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	h "go.temporal.io/api/history/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/log"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// No service or activity implementation is attached to these histories.
func TestCatchupOffline(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	for _, mode := range []string{"legacy", "current", "emit-failed", "wait-failed", "namespace", "cluster"} {
		t.Run(mode, func(t *testing.T) {
			hist := &h.History{}
			add := func(kind enums.EventType) *h.HistoryEvent {
				e := &h.HistoryEvent{EventId: int64(len(hist.Events) + 1), EventType: kind, EventTime: timestamppb.Now()}
				hist.Events = append(hist.Events, e)
				return e
			}
			encode := func(v any) *common.Payloads {
				p, err := converter.GetDefaultDataConverter().ToPayloads(v)
				require.NoError(t, err)
				return p
			}
			params := CatchUpParams{Namespace: "tenant", CatchupCluster: "west", TargetCluster: "east"}
			if mode == "namespace" {
				params.Namespace = ""
			}
			if mode == "cluster" {
				params.CatchupCluster = ""
			}
			q := &tq.TaskQueue{Name: "fixture", Kind: enums.TASK_QUEUE_KIND_NORMAL}
			run := "11111111-2222-4333-8444-555555555555"
			add(enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED).Attributes = &h.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &h.WorkflowExecutionStartedEventAttributes{
				WorkflowType: &common.WorkflowType{Name: catchupWorkflowName}, TaskQueue: q, Input: encode(params), OriginalExecutionRunId: run, FirstExecutionRunId: run, WorkflowTaskTimeout: durationpb.New(10 * time.Second)}}
			task := func() int64 {
				s := add(enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED)
				s.Attributes = &h.HistoryEvent_WorkflowTaskScheduledEventAttributes{WorkflowTaskScheduledEventAttributes: &h.WorkflowTaskScheduledEventAttributes{TaskQueue: q, Attempt: 1, StartToCloseTimeout: durationpb.New(10 * time.Second)}}
				b := add(enums.EVENT_TYPE_WORKFLOW_TASK_STARTED)
				b.Attributes = &h.HistoryEvent_WorkflowTaskStartedEventAttributes{WorkflowTaskStartedEventAttributes: &h.WorkflowTaskStartedEventAttributes{ScheduledEventId: s.EventId}}
				c := add(enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED)
				c.Attributes = &h.HistoryEvent_WorkflowTaskCompletedEventAttributes{WorkflowTaskCompletedEventAttributes: &h.WorkflowTaskCompletedEventAttributes{ScheduledEventId: s.EventId, StartedEventId: b.EventId}}
				return c.EventId
			}
			id := task()
			invalid := mode == "namespace" || mode == "cluster"
			const emit = "EmitNamespaceMigrationWorkflowLifecycle"
			names := []string{emit, "WaitCatchup", emit}
			if invalid {
				names = nil
			} else if mode == "legacy" {
				names = []string{"WaitCatchup"}
			} else {
				add(enums.EVENT_TYPE_MARKER_RECORDED).Attributes = &h.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes: &h.MarkerRecordedEventAttributes{MarkerName: "Version", WorkflowTaskCompletedEventId: id, Details: map[string]*common.Payloads{"change-id": encode(migrationWorkflowLifecycleVersion), "version": encode(1), "version-search-attribute-updated": encode(false)}}}
			}
			problem := &failure.Failure{Message: "fixture", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "Fixture", NonRetryable: true}}}
			for _, name := range names {
				s := add(enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
				s.Attributes = &h.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &h.ActivityTaskScheduledEventAttributes{ActivityId: fmt.Sprint(s.EventId), ActivityType: &common.ActivityType{Name: name}, TaskQueue: q, WorkflowTaskCompletedEventId: id}}
				b := add(enums.EVENT_TYPE_ACTIVITY_TASK_STARTED)
				b.Attributes = &h.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &h.ActivityTaskStartedEventAttributes{ScheduledEventId: s.EventId, Attempt: 1}}
				if mode == "emit-failed" && name == emit || mode == "wait-failed" && name == "WaitCatchup" {
					add(enums.EVENT_TYPE_ACTIVITY_TASK_FAILED).Attributes = &h.HistoryEvent_ActivityTaskFailedEventAttributes{ActivityTaskFailedEventAttributes: &h.ActivityTaskFailedEventAttributes{ScheduledEventId: s.EventId, StartedEventId: b.EventId, Failure: problem, RetryState: enums.RETRY_STATE_NON_RETRYABLE_FAILURE}}
				} else {
					add(enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED).Attributes = &h.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &h.ActivityTaskCompletedEventAttributes{ScheduledEventId: s.EventId, StartedEventId: b.EventId}}
				}
				id = task()
			}
			failed := invalid || mode == "wait-failed"
			if failed {
				if invalid {
					field := "Namespace"
					if mode == "cluster" {
						field = "CatchupCluster"
					}
					problem.Message = "InvalidArgument: " + field + " is required"
					problem.GetApplicationFailureInfo().Type = "InvalidArgument"
				}
				add(enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED).Attributes = &h.HistoryEvent_WorkflowExecutionFailedEventAttributes{WorkflowExecutionFailedEventAttributes: &h.WorkflowExecutionFailedEventAttributes{WorkflowTaskCompletedEventId: id, Failure: problem}}
			} else {
				add(enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED).Attributes = &h.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &h.WorkflowExecutionCompletedEventAttributes{WorkflowTaskCompletedEventId: id, Result: encode(CatchUpOutput{})}}
			}
			replayer := worker.NewWorkflowReplayer()
			observed := make(chan error, 1)
			replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context, p CatchUpParams) (CatchUpOutput, error) {
				out, err := CatchupWorkflow(ctx, p)
				observed <- err
				return out, err
			}, workflow.RegisterOptions{Name: catchupWorkflowName})
			require.NoError(t, replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), hist))
			require.Len(t, observed, 1)
			err := <-observed
			if failed {
				require.ErrorContains(t, err, problem.Message)
			} else {
				require.NoError(t, err)
			}
			raw, err := proto.Marshal(hist)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), mode+".pb"), raw, 0600))
			t.Logf("verified Go replay %s", mode)
		})
	}
}
