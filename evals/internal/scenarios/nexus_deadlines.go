package scenarios

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	nexus "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

func NexusDeadlines() Scenario {
	return Scenario{Name: "nexus_deadlines", Once: true, Run: func(ctx context.Context, env *Env) error {
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" ||
			(os.Getenv("DBNAME") != "temporal_baseline" && os.Getenv("DBNAME") != "temporal_rust_history") {
			return fmt.Errorf("requires disposable History databases")
		}
		short, err := setupNamespace(ctx, env.Cluster, "evals-deadline-short", false)
		if err != nil {
			return err
		}
		defer short.Close()
		for _, test := range []struct {
			name string
			env  *Env
		}{
			{"buffer", env}, {"operation", env}, {"short-task", short}, {"both-short", short}, {"stall", env},
		} {
			if err := nexusDeadlineCase(ctx, test.env, test.name); err != nil {
				return fmt.Errorf("deadline %s: %w", test.name, err)
			}
			fmt.Printf("Nexus deadline %s verified\n", test.name)
		}
		return nil
	}}
}

func nexusDeadlineCase(ctx context.Context, env *Env, name string) error {
	var mu sync.Mutex
	var calls []time.Duration
	var bad string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		limit, err := time.ParseDuration(r.Header.Get("Request-Timeout"))
		mu.Lock()
		calls = append(calls, limit)
		cancel := len(calls) == 2
		path := "/deadline/probe"
		if cancel {
			path += "/cancel"
		}
		if err != nil || r.Method != "POST" || r.URL.Path != path || cancel && r.Header.Get("Nexus-Operation-Token") != "deadline-token" {
			bad = "invalid request path, token or deadline"
		}
		mu.Unlock()
		if name == "stall" {
			select {
			case <-r.Context().Done():
			case <-time.After(7 * time.Second):
				http.Error(w, "late", http.StatusServiceUnavailable)
			}
			return
		}
		if cancel {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"state":"running","token":"deadline-token"}`)
	}))
	defer server.Close()
	id := uuid.NewString()
	endpoint := "deadline-" + id
	_, err := env.Client.OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexus.EndpointSpec{Name: endpoint, Target: &nexus.EndpointTarget{
			Variant: &nexus.EndpointTarget_External_{External: &nexus.EndpointTarget_External{Url: server.URL}},
		}},
	})
	if err != nil {
		return err
	}
	service := env.Client.WorkflowService()
	ns, err := service.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	start := &wf.StartNexusOperationExecutionRequest{
		Namespace: env.Namespace, OperationId: id, RequestId: uuid.NewString(), Endpoint: endpoint,
		Service: "deadline", Operation: "probe", ScheduleToCloseTimeout: durationpb.New(time.Minute),
	}
	if name == "operation" {
		start.ScheduleToStartTimeout = durationpb.New(3 * time.Second)
		start.StartToCloseTimeout = durationpb.New(3 * time.Second)
	} else if name == "both-short" {
		start.ScheduleToStartTimeout = durationpb.New(time.Second)
	}
	begin := time.Now()
	result, err := service.StartNexusOperationExecution(ctx, start)
	if err != nil || !result.GetStarted() || result.GetRunId() == "" {
		return fmt.Errorf("start: %v", err)
	}
	key := nexusSyncKey{ns: ns.GetNamespaceInfo().GetId(), id: id, run: result.RunId}
	wantCalls := 2
	cancelSent := false
	wait, stop := context.WithTimeout(ctx, 12*time.Second)
	defer stop()
	for {
		desc, err := service.DescribeNexusOperationExecution(wait, &wf.DescribeNexusOperationExecutionRequest{
			Namespace: env.Namespace, OperationId: id, RunId: result.RunId, IncludeOutcome: true,
		})
		if err != nil {
			return err
		}
		info := desc.GetInfo()
		if info.GetRunId() != result.RunId {
			return fmt.Errorf("wrong operation")
		}
		if name == "both-short" && info.GetStatus() == enums.NEXUS_OPERATION_EXECUTION_STATUS_TIMED_OUT {
			if desc.GetFailure().GetMessage() != "operation timed out" || desc.GetFailure().GetTimeoutFailureInfo().GetTimeoutType() != enums.TIMEOUT_TYPE_SCHEDULE_TO_START {
				return fmt.Errorf("unexpected operation timeout: %v", desc.GetFailure())
			}
			wantCalls = 0
			break
		}
		if (name == "short-task" || name == "stall") && info.GetState() == enums.PENDING_NEXUS_OPERATION_STATE_BACKING_OFF {
			failure := info.GetLastAttemptFailure()
			if info.GetAttempt() != 1 || info.GetNextAttemptScheduleTime() == nil || failure.GetMessage() != "request timed out" ||
				failure.GetServerFailureInfo() == nil || failure.GetServerFailureInfo().GetNonRetryable() {
				return fmt.Errorf("invalid retry state: %v", failure)
			}
			wantCalls = 0
			if name == "stall" {
				wantCalls = 1
			}
			break
		}
		if info.GetState() == enums.PENDING_NEXUS_OPERATION_STATE_STARTED {
			if name != "operation" && name != "buffer" {
				return fmt.Errorf("unexpected delivery")
			}
			if !cancelSent {
				_, err := service.RequestCancelNexusOperationExecution(wait, &wf.RequestCancelNexusOperationExecutionRequest{
					Namespace: env.Namespace, OperationId: id, RunId: result.RunId, RequestId: uuid.NewString(),
				})
				if err != nil {
					return err
				}
				cancelSent = true
			}
			if info.GetCancellationInfo().GetState() == enums.NEXUS_OPERATION_CANCELLATION_STATE_SUCCEEDED && info.GetCancellationInfo().GetAttempt() == 1 {
				break
			}
		}
		select {
		case <-wait.Done():
			return fmt.Errorf("deadline state=%v status=%v: %w", info.GetState(), info.GetStatus(), wait.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	elapsed := time.Since(begin)
	row, err := key.read(ctx)
	if err != nil {
		return err
	}
	mu.Lock()
	defer mu.Unlock()
	fmt.Printf("Nexus budgets %s requests=%v elapsed=%v version=%d transition=%d\n", name, calls, elapsed, row.Version, row.transition.TransitionCount)
	if bad != "" || len(calls) != wantCalls {
		return fmt.Errorf("expected %d requests, got %v %s", wantCalls, calls, bad)
	}
	cap := 4 * time.Second
	if name == "operation" {
		cap = 3 * time.Second
	}
	for _, limit := range calls {
		if limit < cap-time.Second || limit > cap {
			return fmt.Errorf("request budget %v outside expected range ending at %v", limit, cap)
		}
	}
	if name == "stall" && (elapsed < 3*time.Second || elapsed > 7*time.Second) {
		return fmt.Errorf("unexpected timeout after %v", elapsed)
	}
	return nil
}
