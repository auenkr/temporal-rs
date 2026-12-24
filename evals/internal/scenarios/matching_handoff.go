package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// History can replay an unacknowledged transfer after a shard restart. Require
// every row to represent the same event and retain the exact original allocation.
func pendingTask(ctx context.Context, run client.WorkflowRun, original *persistencespb.AllocatedTaskInfo) (*persistencespb.AllocatedTaskInfo, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
		"-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"),
		"-d", os.Getenv("DBNAME"), "-v", "rid="+run.GetRunID())
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT encode(data,'hex') FROM
(SELECT data FROM tasks UNION ALL SELECT data FROM tasks_v2) AS backlog
WHERE position(convert_to(:'rid','UTF8') in data)>0;`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("read pending tasks: %w (%s)", err, out)
	}
	rows := strings.Fields(string(out))
	if original == nil && len(rows) != 1 {
		return nil, fmt.Errorf("expected one pending task, got %d", len(rows))
	}
	var retained *persistencespb.AllocatedTaskInfo
	for _, row := range rows {
		data, err := hex.DecodeString(row)
		if err != nil {
			return nil, err
		}
		var task persistencespb.AllocatedTaskInfo
		if err := proto.Unmarshal(data, &task); err != nil {
			return nil, err
		}
		info := task.GetData()
		if task.GetTaskId() <= 0 || info.GetWorkflowId() != run.GetID() || info.GetRunId() != run.GetRunID() || info.GetScheduledEventId() != 2 {
			return nil, fmt.Errorf("unexpected pending task %v", &task)
		}
		if original != nil && (info.GetNamespaceId() != original.GetData().GetNamespaceId() || info.GetStamp() != original.GetData().GetStamp()) {
			return nil, fmt.Errorf("unexpected transfer replay %v", &task)
		}
		if original == nil || proto.Equal(original, &task) {
			retained = &task
		}
	}
	if retained == nil {
		return nil, fmt.Errorf("original pending task missing after restart, rows=%d", len(rows))
	}
	fmt.Printf("run=%s pending_rows=%d original_task=%d scheduled=2\n", run.GetRunID(), len(rows), retained.GetTaskId())
	return retained, nil
}

func MatchingHandoff(candidate string) Scenario {
	return Scenario{Name: "matching_handoff", Once: true, Run: func(ctx context.Context, env *Env) error {
		if candidate != cluster.Go {
			if err := env.Cluster.SwapMatching(ctx, cluster.Go); err != nil {
				return err
			}
		}
		for _, next := range []string{candidate, cluster.Go} {
			if err := handoffTask(ctx, env, next, ""); err != nil {
				return fmt.Errorf("handoff to %s: %w", next, err)
			}
		}
		return nil
	}}
}

// Restart both owning processes while a real SDK workflow is waiting for its first poll.
func MatchingHistoryRestart(matching, history string) Scenario {
	return Scenario{Name: "matching_history_restart", Once: true, Run: func(ctx context.Context, env *Env) error {
		return handoffTask(ctx, env, matching, history)
	}}
}

func handoffTask(ctx context.Context, env *Env, next, history string) error {
	queue := "handoff-" + uuid.NewString()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: uuid.NewString(), TaskQueue: queue, WorkflowExecutionTimeout: 5 * time.Minute,
	}, completeWorkflow, queue)
	if err != nil {
		return err
	}
	var before *persistencespb.AllocatedTaskInfo
	if err := eventually(ctx, 20*time.Second, func() error {
		var err error
		before, err = pendingTask(ctx, run, nil)
		return err
	}); err != nil {
		return err
	}
	ns := before.GetData().GetNamespaceId()
	if history != "" {
		old, err := inspectRun(ctx, ns, run)
		if err != nil {
			return err
		}
		if err := env.Cluster.SwapHistory(ctx, history); err != nil {
			return err
		}
		if err := eventually(ctx, 20*time.Second, func() error {
			row, err := inspectRun(ctx, ns, run)
			if err != nil {
				return err
			}
			if row.shard != old.shard || row.epoch <= old.epoch || row.nodes != old.nodes {
				return fmt.Errorf("unexpected shard ownership after restart: %+v -> %+v", old, row)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	if err := env.Cluster.SwapMatching(ctx, next); err != nil {
		return err
	}
	var original *persistencespb.AllocatedTaskInfo
	if history != "" {
		original = before
	}
	after, err := pendingTask(ctx, run, original)
	if err != nil {
		return err
	}
	if !proto.Equal(before, after) {
		return fmt.Errorf("pending task changed across restart: %v -> %v", before, after)
	}

	// Observe the worker's actual poll response, leaving the SDK in charge of
	// executing and completing the task through Go frontend and history.
	var delivered atomic.Int32
	observed := make(chan []byte, 1)
	capture := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		err := invoke(ctx, method, req, reply, cc, opts...)
		if r, ok := reply.(*workflowservice.PollWorkflowTaskQueueResponse); ok && err == nil && r.GetWorkflowExecution().GetRunId() == run.GetRunID() {
			delivered.Add(1)
			select {
			case observed <- append([]byte(nil), r.GetTaskToken()...):
			default:
			}
		}
		return err
	}
	sdk, err := client.DialContext(ctx, client.Options{
		HostPort: cluster.FrontendAddress, Namespace: env.Namespace,
		ConnectionOptions: client.ConnectionOptions{DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(capture)}},
	})
	if err != nil {
		return err
	}
	defer sdk.Close()
	w := worker.New(sdk, queue, worker.Options{})
	w.RegisterWorkflow(completeWorkflow)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	if err := wantResult(ctx, run, "completed:"+queue); err != nil {
		return err
	}
	if n := delivered.Load(); n != 1 {
		return fmt.Errorf("expected one worker delivery, got %d", n)
	}
	var token tokenspb.Task
	select {
	case raw := <-observed:
		if err := proto.Unmarshal(raw, &token); err != nil {
			return err
		}
	default:
		return fmt.Errorf("worker completion without observed poll token")
	}
	if token.GetNamespaceId() != before.GetData().GetNamespaceId() || token.GetWorkflowId() != run.GetID() || token.GetRunId() != run.GetRunID() || token.GetScheduledEventId() != 2 || token.GetStartedEventId() != 3 || token.GetAttempt() != 1 || token.GetStartedTime() == nil {
		return fmt.Errorf("poll token does not match persisted workflow task for %s", run.GetRunID())
	}
	fmt.Printf("matching=%s pending_task=%d run=%s scheduled=2 started=3 attempt=1\n", next, before.GetTaskId(), run.GetRunID())
	for _, kind := range []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED} {
		if err := env.wantEvents(ctx, run, kind, 1); err != nil {
			return err
		}
	}
	if history != "" {
		row, err := inspectRun(ctx, ns, run)
		if err != nil {
			return err
		}
		return reread(ctx, env.Namespace, ns, run, history, row, "completed:"+queue)
	}
	return nil
}
