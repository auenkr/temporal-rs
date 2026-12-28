// Overlaid into cmd/evals on an isolated Actions runner.
package main

import (
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	schedule "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/service/worker/scheduler"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type scheduleConflicts struct {
	ws.UnimplementedWorkflowServiceServer
	mu        sync.Mutex
	namespace string
	calls     map[string]int32
}

func (s *scheduleConflicts) StartWorkflowExecution(_ context.Context, req *ws.StartWorkflowExecutionRequest) (*ws.StartWorkflowExecutionResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.Namespace != s.namespace || req.RequestId != "request-"+req.WorkflowId {
		return nil, serviceerror.ToStatus(serviceerror.NewInvalidArgument("unexpected start")).Err()
	}
	s.calls[req.WorkflowId]++
	switch req.WorkflowId {
	case "go-duplicate", "rust-duplicate":
		return nil, serviceerror.ToStatus(serviceerror.NewWorkflowExecutionAlreadyStarted("exists", req.RequestId, "existing-run")).Err()
	case "go-generic", "rust-generic":
		return nil, serviceerror.ToStatus(serviceerror.NewAlreadyExists("exists")).Err()
	default:
		return nil, serviceerror.ToStatus(serviceerror.NewInvalidArgument("unexpected target")).Err()
	}
}

// Restore the normal Go client service error conversion on this direct connection.
type scheduleEndpoint struct{ ws.WorkflowServiceClient }

func (s scheduleEndpoint) StartWorkflowExecution(ctx context.Context, req *ws.StartWorkflowExecutionRequest, opts ...grpc.CallOption) (*ws.StartWorkflowExecutionResponse, error) {
	res, err := s.WorkflowServiceClient.StartWorkflowExecution(ctx, req, opts...)
	return res, serviceerror.FromStatus(status.Convert(err))
}

func scheduleAttempt(ctx workflow.Context, queue, id string) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue: queue, StartToCloseTimeout: 10 * time.Second, ScheduleToCloseTimeout: time.Minute,
		RetryPolicy: &temporal.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 1, MaximumAttempts: 3},
	})
	input := &schedule.StartWorkflowRequest{Request: &ws.StartWorkflowExecutionRequest{
		Namespace: "override-me", WorkflowId: id, RequestId: "request-" + id,
	}}
	err := workflow.ExecuteActivity(ctx, "StartWorkflow", input).Get(ctx, nil)
	var app *temporal.ApplicationError
	if !errors.As(err, &app) {
		return "", temporal.NewNonRetryableApplicationError("expected application failure", "unexpected", err)
	}
	return app.Type(), nil
}

func TestScheduleLiveAttempts(t *testing.T) {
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
	endpoint := &scheduleConflicts{namespace: env.Namespace, calls: map[string]int32{}}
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
	w.RegisterWorkflow(scheduleAttempt)
	w.RegisterActivityWithOptions(a.StartWorkflow, activity.RegisterOptions{Name: "StartWorkflow"})
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	cmd := exec.CommandContext(ctx, os.Getenv("DRAINAGE_WORKER"))
	cmd.Env = append(os.Environ(), "TEMPORAL_ADDRESS=http://"+cluster.FrontendAddress,
		"TEMPORAL_NAMESPACE="+env.Namespace, "TEMPORAL_NAMESPACE_ID="+ns.NamespaceInfo.Id,
		"DRAINAGE_QUEUE=schedule-rust", "TEMPORAL_IDENTITY=schedule-rust", "BATCH_FRONTEND_URL=http://"+l.Addr().String())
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
	for _, side := range []string{"go", "rust"} {
		for _, tc := range []struct {
			mode, kind string
			attempts   int32
			state      enums.RetryState
		}{
			{"duplicate", "serviceerror.WorkflowExecutionAlreadyStarted", 1, enums.RETRY_STATE_NON_RETRYABLE_FAILURE},
			{"generic", "serviceerror.AlreadyExists", 3, enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED},
		} {
			id := side + "-" + tc.mode
			queue := "schedule-" + side
			run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "driver-" + id, TaskQueue: "schedule-go"}, scheduleAttempt, queue, id)
			if err != nil {
				t.Fatal(err)
			}
			var kind string
			if err := run.Get(ctx, &kind); err != nil || kind != tc.kind {
				t.Fatalf("%s workflow observed %q: %v", id, kind, err)
			}
			iter := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var scheduled, started int64
			var attempt int32
			failed := false
			for iter.HasNext() {
				event, err := iter.Next()
				if err != nil {
					t.Fatal(err)
				}
				if s := event.GetActivityTaskScheduledEventAttributes(); s != nil {
					if scheduled != 0 || s.ActivityType.Name != "StartWorkflow" || s.TaskQueue.Name != queue || s.RetryPolicy.GetMaximumAttempts() != 3 {
						t.Fatalf("%s bad schedule %v", id, s)
					}
					scheduled = event.EventId
				}
				if s := event.GetActivityTaskStartedEventAttributes(); s != nil {
					if scheduled == 0 || started != 0 || s.ScheduledEventId != scheduled || s.Attempt != tc.attempts || s.Identity != queue {
						t.Fatalf("%s bad start %v", id, s)
					}
					started, attempt = event.EventId, s.Attempt
				}
				if f := event.GetActivityTaskFailedEventAttributes(); f != nil {
					info := f.Failure.GetApplicationFailureInfo()
					if failed || started == 0 || f.ScheduledEventId != scheduled || f.StartedEventId != started || f.RetryState != tc.state ||
						info.GetType() != tc.kind || info.GetNonRetryable() != (tc.attempts == 1) || f.Failure.GetMessage() != "StartWorkflowExecution: exists" {
						t.Fatalf("%s bad failure %v", id, f)
					}
					failed = true
				}
			}
			endpoint.mu.Lock()
			calls := endpoint.calls[id]
			endpoint.mu.Unlock()
			if !failed || calls != tc.attempts {
				t.Fatalf("%s failed=%t calls=%d", id, failed, calls)
			}
			t.Logf("verified %s run=%s calls=%d attempt=%d type=%s retry=%s", id, run.GetRunID(), calls, attempt, kind, tc.state)
		}
	}
}
