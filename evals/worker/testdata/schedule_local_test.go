// Overlay into cmd/evals alongside the remote fixture for its direct client adapter.
package main

import (
	"context"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	spb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflow/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	schedule "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/service/worker/scheduler"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const localRun = "11111111-2222-4333-8444-555555555555"

type localStarts struct {
	ws.UnimplementedWorkflowServiceServer
	mu        sync.Mutex
	namespace string
	requests  map[string][]string
}

func (s *localStarts) StartWorkflowExecution(_ context.Context, req *ws.StartWorkflowExecutionRequest) (*ws.StartWorkflowExecutionResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := req.WorkflowId
	s.requests[id] = append(s.requests[id], req.RequestId)
	if req.Namespace != s.namespace || req.RequestId == "" || req.WorkflowIdReusePolicy != enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE {
		return nil, serviceerror.ToStatus(serviceerror.NewInvalidArgument("unexpected manual start")).Err()
	}
	if strings.Contains(id, "-duplicate-") {
		return nil, serviceerror.ToStatus(serviceerror.NewWorkflowExecutionAlreadyStarted("exists", req.RequestId, localRun)).Err()
	}
	if len(s.requests[id]) <= 2 {
		return nil, serviceerror.ToStatus(serviceerror.NewAlreadyExists("exists")).Err()
	}
	return &ws.StartWorkflowExecutionResponse{RunId: localRun, Started: true}, nil
}

func TestScheduleLocalAttempts(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	serverEnv, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	c, err := cluster.Start(ctx, cluster.Config{
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER")},
		Impl:     impl, Env: serverEnv, LogDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Kill()
	env, err := scenarios.Setup(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	cli, err := client.DialContext(ctx, client.Options{
		HostPort: cluster.FrontendAddress, Namespace: env.Namespace, Identity: "schedule-go", DataConverter: sdk.PreferProtoDataConverter,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	ns, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := &localStarts{namespace: env.Namespace, requests: map[string][]string{}}
	server := grpc.NewServer()
	ws.RegisterWorkflowServiceServer(server, endpoint)
	go server.Serve(l)
	defer server.Stop()
	conn, err := grpc.NewClient(l.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	a := scheduler.ActivitiesForEval(env.Namespace, ns.NamespaceInfo.Id, scheduleEndpoint{ws.NewWorkflowServiceClient(conn)}, nil)
	w := worker.New(cli, "schedule-go", worker.Options{})
	w.RegisterWorkflowWithOptions(scheduler.SchedulerWorkflow, workflow.RegisterOptions{Name: scheduler.WorkflowType})
	w.RegisterActivity(a.StartWorkflow)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	cmd := exec.CommandContext(ctx, os.Getenv("SCHEDULER_WORKER"))
	cmd.Env = append(os.Environ(), "TEMPORAL_ADDRESS=http://"+cluster.FrontendAddress,
		"TEMPORAL_NAMESPACE="+env.Namespace, "TEMPORAL_NAMESPACE_ID="+ns.NamespaceInfo.Id,
		"TASK_QUEUE=schedule-rust", "TEMPORAL_IDENTITY=schedule-rust", "HISTORY_ADDRESS=http://127.0.0.1:7234", "EVAL_SCHEDULE_START_ADDR="+l.Addr().String())
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := cmd.Process.Signal(os.Interrupt); err != nil {
			t.Error(err)
		}
		if err := cmd.Wait(); err != nil {
			t.Error(err)
		}
	}()
	at := time.Date(2026, 2, 1, 2, 3, 4, 0, time.UTC)
	for _, queue := range []string{"schedule-go", "schedule-rust"} {
		for _, mode := range []string{"duplicate", "generic"} {
			id := queue + "-" + mode
			target := id + "-" + at.Format(time.RFC3339)
			args := &schedule.StartScheduleArgs{
				State: &schedule.InternalState{Namespace: env.Namespace, NamespaceId: ns.NamespaceInfo.Id, ScheduleId: id},
				Schedule: &spb.Schedule{
					State:    &spb.ScheduleState{Paused: true},
					Policies: &spb.SchedulePolicies{OverlapPolicy: enums.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL},
					Action: &spb.ScheduleAction{Action: &spb.ScheduleAction_StartWorkflow{
						StartWorkflow: &wf.NewWorkflowExecutionInfo{
							WorkflowId: id, WorkflowType: &common.WorkflowType{Name: "fixture"},
							TaskQueue: &tq.TaskQueue{Name: "no-target-poller"},
						},
					}},
				},
				InitialPatch: &spb.SchedulePatch{TriggerImmediately: &spb.TriggerImmediatelyRequest{
					ScheduledTime: timestamppb.New(at), OverlapPolicy: enums.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
				}},
			}
			run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue}, scheduler.WorkflowType, args)
			if err != nil {
				t.Fatal(err)
			}
			want, actions, backoff := int32(1), int64(0), -time.Nanosecond
			if mode == "generic" {
				want, actions, backoff = 3, 1, 0
			}
			// Wait for the marker, not merely the last call to the conflict endpoint.
			for {
				iter := cli.GetWorkflowHistory(ctx, id, run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				var markerID, completed int64
				for iter.HasNext() {
					event, err := iter.Next()
					if err != nil {
						t.Fatal(err)
					}
					if event.GetActivityTaskScheduledEventAttributes() != nil || event.GetWorkflowTaskFailedEventAttributes() != nil || event.GetWorkflowTaskTimedOutEventAttributes() != nil {
						t.Fatalf("%s unexpected event %v", id, event)
					}
					if done := event.GetWorkflowTaskCompletedEventAttributes(); done != nil {
						if done.Identity != queue {
							t.Fatalf("%s unexpected worker %s", id, done.Identity)
						}
						completed = event.EventId
					}
					m := event.GetMarkerRecordedEventAttributes()
					if m.GetMarkerName() != "LocalActivity" {
						continue
					}
					var data struct {
						ActivityID, ActivityType string
						Attempt                  int32
						Backoff                  time.Duration
					}
					if err := sdk.PreferProtoDataConverter.FromPayloads(m.Details["data"], &data); err != nil {
						t.Fatal(err)
					}
					if data.ActivityType != "StartWorkflow" || data.ActivityID == "" || data.Attempt != want || data.Backoff != backoff ||
						markerID != 0 || completed == 0 || m.WorkflowTaskCompletedEventId != completed {
						t.Fatalf("%s unexpected local marker %+v %v", id, data, m)
					}
					markerID = event.EventId
					if mode == "duplicate" {
						info := m.Failure.GetApplicationFailureInfo()
						if info.GetType() != "serviceerror.WorkflowExecutionAlreadyStarted" || !info.GetNonRetryable() || m.Failure.GetMessage() != "StartWorkflowExecution: exists" || m.Details["result"] != nil {
							t.Fatalf("%s duplicate marker %v", id, m)
						}
					} else {
						var result schedule.StartWorkflowResponse
						if err := sdk.PreferProtoDataConverter.FromPayloads(m.Details["result"], &result); err != nil || m.Failure != nil || result.RunId != localRun {
							t.Fatalf("%s result %v: %v", id, m, err)
						}
					}
				}
				if markerID != 0 {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(250 * time.Millisecond):
				}
			}
			value, err := cli.QueryWorkflow(ctx, id, run.GetRunID(), scheduler.QueryNameDescribe)
			if err != nil {
				t.Fatal(err)
			}
			var desc schedule.DescribeResponse
			if err := value.Get(&desc); err != nil || desc.Info == nil || desc.Info.ActionCount != actions || int64(len(desc.Info.RecentActions)) != actions {
				t.Fatalf("%s description %v: %v", id, &desc, err)
			}
			if actions == 1 {
				ex := desc.Info.RecentActions[0].StartWorkflowResult
				if ex.GetWorkflowId() != target || ex.GetRunId() != localRun {
					t.Fatalf("%s unexpected target %v", id, ex)
				}
			}
			if err := cli.TerminateWorkflow(ctx, id, run.GetRunID(), "fixture complete"); err != nil {
				t.Fatal(err)
			}
			endpoint.mu.Lock()
			requests := append([]string(nil), endpoint.requests[target]...)
			endpoint.mu.Unlock()
			if len(requests) != int(want) || requests[0] == "" {
				t.Fatalf("%s requests %v", id, requests)
			}
			for _, req := range requests {
				if req != requests[0] {
					t.Fatalf("%s request ID changed %v", id, requests)
				}
			}
			t.Logf("verified %s run=%s calls=%d localAttempt=%d actions=%d", id, run.GetRunID(), len(requests), want, actions)
		}
	}
	endpoint.mu.Lock()
	defer endpoint.mu.Unlock()
	if len(endpoint.requests) != 4 {
		t.Fatalf("unexpected target count %d", len(endpoint.requests))
	}
}
