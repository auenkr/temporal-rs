package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	dep "go.temporal.io/server/api/deployment/v1"
	details "go.temporal.io/server/api/errordetails/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	queue "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var HistoryWFTRouting = Scenario{Name: "history_wft_routing", Once: true, Run: historyWFTRouting}

func rejectWorkflowDispatch(ctx context.Context, h hs.HistoryServiceClient, run client.WorkflowRun, req *hs.RecordWorkflowTaskStartedRequest, code codes.Code, message string) error {
	before, err := readRepair(ctx, req.NamespaceId, run)
	if err != nil || before.info.WorkflowTaskStartedEventId != 0 {
		return fmt.Errorf("expected pending task: %v", err)
	}
	_, err = h.RecordWorkflowTaskStarted(ctx, req)
	s := status.Convert(err)
	if s.Code() != code || s.Message() != message {
		return fmt.Errorf("want %s %q got %v", code, message, err)
	}
	if code == codes.FailedPrecondition {
		if len(s.Details()) != 1 {
			return fmt.Errorf("expected obsolete detail: %v", s.Details())
		}
		if _, ok := s.Details()[0].(*details.ObsoleteMatchingTaskFailure); !ok {
			return fmt.Errorf("unexpected detail %T", s.Details()[0])
		}
	}
	after, err := readRepair(ctx, req.NamespaceId, run)
	if err != nil || before.version != after.version || before.next != after.next || !proto.Equal(before.info, after.info) {
		return fmt.Errorf("rejection changed scheduled task: %v", err)
	}
	return nil
}

func historyWFTRouting(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	desc, err := env.Client.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := desc.GetNamespaceInfo().GetId()
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	h := hs.NewHistoryServiceClient(conn)
	for _, mode := range []string{"modern", "legacy", "precedence"} {
		id := uuid.NewString()
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowTaskTimeout: time.Minute}, waitWorkflow)
		if err != nil {
			return err
		}
		poll := &wf.PollWorkflowTaskQueueRequest{Namespace: env.Namespace, Identity: mode, TaskQueue: &tq.TaskQueue{Name: id, Kind: enums.TASK_QUEUE_KIND_NORMAL}}
		req := &hs.RecordWorkflowTaskStartedRequest{
			NamespaceId: ns, WorkflowExecution: &common.WorkflowExecution{WorkflowId: id, RunId: run.GetRunID()},
			ScheduledEventId: 2, RequestId: uuid.NewString(), PollRequest: poll, TaskDispatchRevisionNumber: 17,
		}
		opts := &deployment.WorkerDeploymentOptions{WorkerVersioningMode: enums.WORKER_VERSIONING_MODE_VERSIONED, DeploymentName: "routing", BuildId: "blue"}
		legacy := &common.WorkerVersionCapabilities{UseVersioning: true, DeploymentSeriesName: "routing", BuildId: "blue"}
		if mode == "modern" {
			poll.DeploymentOptions = opts
			req.VersionDirective = &queue.TaskVersionDirective{Behavior: enums.VERSIONING_BEHAVIOR_PINNED}
			opts.BuildId = ""
			if err := rejectWorkflowDispatch(ctx, h, run, req, codes.InvalidArgument, "versioned worker must have build id"); err != nil {
				return err
			}
			opts.BuildId = "blue"
			if err := rejectWorkflowDispatch(ctx, h, run, req, codes.FailedPrecondition, "task was scheduled when workflow had versioning behavior Pinned, now it has versioning behavior Unspecified."); err != nil {
				return err
			}
			req.VersionDirective = &queue.TaskVersionDirective{DeploymentVersion: &dep.WorkerDeploymentVersion{DeploymentName: "routing", BuildId: "red"}}
			req.ScheduledDeployment = &deployment.Deployment{SeriesName: "routing", BuildId: "old"}
			for _, build := range []string{"red", "old"} {
				if err := rejectWorkflowDispatch(ctx, h, run, req, codes.FailedPrecondition, "task was scheduled when workflow was on build "+build+", now it is on build ."); err != nil {
					return err
				}
				req.VersionDirective = nil
			}
			req.ScheduledDeployment = nil
		} else {
			poll.WorkerVersionCapabilities = legacy
			if mode == "precedence" {
				legacy.BuildId = "ignored"
				poll.DeploymentOptions = opts
			}
		}
		started, err := h.RecordWorkflowTaskStarted(ctx, req)
		if err != nil || started.GetScheduledEventId() != 2 || started.GetStartedEventId() != 3 || started.GetAttempt() != 1 {
			return fmt.Errorf("%s start: %v %v", mode, started, err)
		}
		row, err := readRepair(ctx, ns, run)
		if err != nil || row.next != 4 || row.info.WorkflowTaskRequestId != req.RequestId || row.info.WorkflowTaskStartedEventId != 3 || row.info.WorkflowTaskStamp != req.Stamp {
			return fmt.Errorf("%s invalid persisted start: %v", mode, err)
		}
		info := row.info.GetVersioningInfo()
		version := info.GetVersionTransition().GetDeploymentVersion()
		if version.GetDeploymentName() != "routing" || version.GetBuildId() != "blue" || info.GetRevisionNumber() != 17 {
			return fmt.Errorf("%s transition: %v", mode, info)
		}
		req.TaskDispatchRevisionNumber++
		req.VersionDirective = &queue.TaskVersionDirective{Behavior: enums.VERSIONING_BEHAVIOR_PINNED}
		replay, err := h.RecordWorkflowTaskStarted(ctx, req)
		if err != nil || replay.GetStartedEventId() != 3 {
			return fmt.Errorf("%s replay: %v", mode, err)
		}
		again, err := readRepair(ctx, ns, run)
		if err != nil || again.version != row.version || again.next != row.next || !proto.Equal(row.info, again.info) {
			return fmt.Errorf("%s replay changed transition: %v", mode, err)
		}
		events, err := (resetWorkflow{env: env, id: id}).history(ctx, run.GetRunID())
		if err != nil || len(events) != 3 || events[2].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 2 || events[2].GetWorkflowTaskStartedEventAttributes().GetIdentity() != mode {
			return fmt.Errorf("%s start history: %v %v", mode, events, err)
		}
		fmt.Printf("dispatch=%s transition=routing:blue revision=17 started=3 replay=unchanged\n", mode)
	}
	for _, mode := range []string{"eager-pinned-rollout", "eager-auto-rollout"} {
		if err := deploymentEager(ctx, env, mode, nil); err != nil {
			return fmt.Errorf("%s: %w", mode, err)
		}
	}
	return nil
}

// Try a stale worker before the real Matching poll. An unspecified scheduled
// behavior must still respect the workflow's persisted pin.
func rejectPinnedMove(ctx context.Context, env *Env, run client.WorkflowRun, ns string, q *tq.TaskQueue, mode string) error {
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	row, err := readRepair(ctx, ns, run)
	if err != nil || row.info.GetWorkflowTaskScheduledEventId() <= 0 {
		return fmt.Errorf("missing post-signal task: %v", err)
	}
	request := &hs.RecordWorkflowTaskStartedRequest{
		NamespaceId: ns, WorkflowExecution: &common.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
		ScheduledEventId: row.info.WorkflowTaskScheduledEventId, Stamp: row.info.WorkflowTaskStamp, RequestId: uuid.NewString(),
		ScheduledDeployment: &deployment.Deployment{SeriesName: mode, BuildId: "blue"},
		PollRequest: &wf.PollWorkflowTaskQueueRequest{
			Namespace: env.Namespace, Identity: "stale-green", TaskQueue: q,
			DeploymentOptions: &deployment.WorkerDeploymentOptions{WorkerVersioningMode: enums.WORKER_VERSIONING_MODE_VERSIONED, DeploymentName: mode, BuildId: "green"},
		},
	}
	return rejectWorkflowDispatch(ctx, hs.NewHistoryServiceClient(conn), run, request, codes.FailedPrecondition, "unable to start transition on pinned workflows")
}
