package scenarios

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/nexus-rpc/sdk-go/nexus"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/adminservice/v1"
	commonspb "go.temporal.io/server/api/common/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

const (
	dlqService   = "dlq-handoff"
	dlqOperation = "never-finishes"
	// Long enough to replace the history service before the timer fires.
	dlqOperationTimeout = 45 * time.Second
	// The task category of timers.
	timerCategory = 2
	// The cluster name in the default configuration.
	localCluster = "active"
)

// unfinishedOperation starts asynchronously and is never completed.
type unfinishedOperation struct {
	nexus.UnimplementedOperation[string, string]
}

func (*unfinishedOperation) Name() string { return dlqOperation }

func (*unfinishedOperation) Start(context.Context, string, nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[string], error) {
	return &nexus.HandlerStartOperationResultAsync{OperationToken: "token"}, nil
}

// operationTimesOut returns the kind of timeout that ended the Nexus operation.
func operationTimesOut(ctx workflow.Context, endpoint string) (string, error) {
	operation := workflow.NewNexusClient(endpoint, dlqService).ExecuteOperation(ctx, dlqOperation, "input",
		workflow.NexusOperationOptions{ScheduleToCloseTimeout: dlqOperationTimeout})
	err := operation.Get(ctx, nil)
	var timeout *temporal.TimeoutError
	if !errors.As(err, &timeout) {
		return "", fmt.Errorf("the operation did not time out: %w", err)
	}
	return timeout.TimeoutType().String(), nil
}

// DLQHandoff lets a timer of a Nexus operation fire while Rust, which has not ported it, owns the
// shard. Rust has to put the task in the DLQ in a form that Go can read and merge back, and only then
// may the operation time out. With Go alone the timer just fires. When Rust gets an executor for
// StateMachineTimer, the scenario needs another kind that is not ported.
func DLQHandoff(original string) Scenario {
	return Scenario{Name: "dlq_handoff", Once: true, Run: func(ctx context.Context, env *Env) error {
		if original != cluster.Go {
			if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
				return err
			}
		}
		run, stop, err := startUnfinishedOperation(ctx, env)
		if err != nil {
			return err
		}
		defer stop()
		if original != cluster.Go {
			if err := env.Cluster.SwapHistory(ctx, original); err != nil {
				return err
			}
			if err := mergeWithGo(ctx, env, run); err != nil {
				return err
			}
		}
		if err := wantResult(ctx, run, enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE.String()); err != nil {
			return err
		}
		return env.wantEvents(ctx, run, enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT, 1)
	}}
}

// startUnfinishedOperation returns when nothing but the timer of the operation is left to do.
func startUnfinishedOperation(ctx context.Context, env *Env) (client.WorkflowRun, func(), error) {
	id := uuid.NewString()
	queue := "dlq-" + id
	endpoint := "dlq-" + id
	_, err := env.Client.OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{
			Name: endpoint,
			Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{
				Worker: &nexuspb.EndpointTarget_Worker{Namespace: env.Namespace, TaskQueue: queue},
			}},
		},
	})
	if err != nil {
		return nil, nil, fmt.Errorf("create endpoint: %w", err)
	}
	service := nexus.NewService(dlqService)
	if err := service.Register(&unfinishedOperation{}); err != nil {
		return nil, nil, err
	}
	w := worker.New(env.Client, queue, worker.Options{})
	w.RegisterWorkflow(operationTimesOut)
	w.RegisterNexusService(service)
	if err := w.Start(); err != nil {
		return nil, nil, err
	}
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue}, operationTimesOut, endpoint)
	if err == nil {
		// The start of the operation causes a second workflow task.
		err = eventually(ctx, 30*time.Second, func() error {
			if err := env.wantEvents(ctx, run, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED, 1); err != nil {
				return err
			}
			return env.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, 2)
		})
	}
	if err != nil {
		w.Stop()
		return nil, nil, err
	}
	return run, w.Stop, nil
}

// mergeWithGo waits for the task in the DLQ, and merges it after Go has taken over.
func mergeWithGo(ctx context.Context, env *Env, run client.WorkflowRun) error {
	err := eventually(ctx, dlqOperationTimeout+30*time.Second, func() error {
		rows, err := chainSQL(ctx, run.GetRunID(), `
SELECT count(*) FROM queue_messages WHERE position(convert_to(:'wid', 'UTF8') IN message_payload) > 0;`)
		if err != nil {
			return err
		}
		return equal("tasks in the DLQ", rows, "1")
	})
	if err != nil {
		return err
	}
	if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	admin := adminservice.NewAdminServiceClient(conn)
	key := &commonspb.HistoryDLQKey{TaskCategory: timerCategory, SourceCluster: localCluster, TargetCluster: localCluster}

	stored, err := storedTimers(ctx, admin, key, run)
	if err != nil {
		return err
	}
	if len(stored) != 1 {
		return fmt.Errorf("Go reads %d tasks of the run from the DLQ, want 1", len(stored))
	}
	// Go has loaded the shard by now, and the timer is overdue. Only the DLQ knows about it.
	if err := env.wantEvents(ctx, run, enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT, 0); err != nil {
		return err
	}
	merge, err := admin.MergeDLQTasks(ctx, &adminservice.MergeDLQTasksRequest{
		DlqKey: key, InclusiveMaxTaskMetadata: stored[0],
	})
	if err != nil {
		return fmt.Errorf("merge: %w", err)
	}
	err = eventually(ctx, time.Minute, func() error {
		job, err := admin.DescribeDLQJob(ctx, &adminservice.DescribeDLQJobRequest{JobToken: merge.GetJobToken()})
		if err != nil {
			return err
		}
		if job.GetMessagesProcessed() < 1 {
			return fmt.Errorf("the job has merged nothing: %v", job)
		}
		return equal("state of the merge", job.GetOperationState(), enumsspb.DLQ_OPERATION_STATE_COMPLETED)
	})
	if err != nil {
		return err
	}
	stored, err = storedTimers(ctx, admin, key, run)
	if err != nil {
		return err
	}
	fmt.Printf("Go merged the DLQ task of %s\n", run.GetRunID())
	return equal("tasks in the DLQ after the merge", len(stored), 0)
}

// storedTimers reads the timer DLQ through Go and returns where the tasks of the run are.
func storedTimers(ctx context.Context, admin adminservice.AdminServiceClient, key *commonspb.HistoryDLQKey, run client.WorkflowRun) ([]*commonspb.HistoryDLQTaskMetadata, error) {
	var found []*commonspb.HistoryDLQTaskMetadata
	request := &adminservice.GetDLQTasksRequest{DlqKey: key, PageSize: 100}
	for {
		page, err := admin.GetDLQTasks(ctx, request)
		if err != nil {
			return nil, fmt.Errorf("read the DLQ: %w", err)
		}
		for _, task := range page.GetDlqTasks() {
			var timer persistencespb.TimerTaskInfo
			if err := proto.Unmarshal(task.GetPayload().GetBlob().GetData(), &timer); err != nil {
				return nil, err
			}
			if timer.GetRunId() != run.GetRunID() {
				continue
			}
			if err := equal("task type", timer.GetTaskType(), enumsspb.TASK_TYPE_STATE_MACHINE_TIMER); err != nil {
				return nil, err
			}
			found = append(found, task.GetMetadata())
		}
		if len(page.GetNextPageToken()) == 0 {
			return found, nil
		}
		request.NextPageToken = page.GetNextPageToken()
	}
}
