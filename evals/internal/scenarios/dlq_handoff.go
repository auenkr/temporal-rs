package scenarios

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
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
	"go.temporal.io/server/service/history/tasks"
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
	}, grpc.WaitForReady(true))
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

// dlqTask is what the task blobs of all categories have in common.
type dlqTask interface {
	proto.Message
	GetRunId() string
	GetTaskType() enumsspb.TaskType
}

func newDLQTask(category int) (dlqTask, error) {
	switch category {
	case tasks.CategoryIDTransfer:
		return &persistencespb.TransferTaskInfo{}, nil
	case tasks.CategoryIDTimer:
		return &persistencespb.TimerTaskInfo{}, nil
	case tasks.CategoryIDVisibility:
		return &persistencespb.VisibilityTaskInfo{}, nil
	case tasks.CategoryIDOutbound:
		return &persistencespb.OutboundTaskInfo{}, nil
	default:
		return nil, fmt.Errorf("unexpected task category %d in the DLQ", category)
	}
}

// mergeWithGo waits for the timer in the DLQ, and merges everything Rust put there after Go has taken
// over. Rust cannot load a run with a Nexus operation, so it also puts tasks there that Go had
// finished but not yet deleted. Go has to read all of them, and has to drop the finished ones.
func mergeWithGo(ctx context.Context, env *Env, run client.WorkflowRun) error {
	err := eventually(ctx, dlqOperationTimeout+30*time.Second, func() error {
		timers, err := countOperationTimers(ctx, run, timersInDLQ)
		if err != nil {
			return err
		}
		return equal("timers of the operation in the DLQ", timers, 1)
	})
	if err != nil {
		return err
	}
	// Before that, Go would read the timer from the queue again. The queue deletes it with its next
	// checkpoint, which history.timerProcessorUpdateAckInterval puts at 30 seconds.
	err = eventually(ctx, 90*time.Second, func() error {
		timers, err := countOperationTimers(ctx, run, timersInQueue)
		if err != nil {
			return err
		}
		return equal("timers of the operation left in the queue", timers, 0)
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

	written, err := writtenToDLQ(ctx, run)
	if err != nil {
		return err
	}
	last := map[int]*commonspb.HistoryDLQTaskMetadata{}
	timers := 0
	for category, count := range written {
		stored, err := readDLQ(ctx, admin, category, run)
		if err != nil {
			return err
		}
		if err := equal(fmt.Sprintf("tasks of category %d that Go reads", category), len(stored), count); err != nil {
			return err
		}
		for _, task := range stored {
			if task.kind == enumsspb.TASK_TYPE_STATE_MACHINE_TIMER {
				timers++
			}
			last[category] = task.metadata
		}
	}
	if err := equal("timers of the operation that Go reads", timers, 1); err != nil {
		return err
	}
	// Go has loaded the shard by now, and the timer is overdue. Only the DLQ still has it.
	if err := env.wantEvents(ctx, run, enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT, 0); err != nil {
		return err
	}
	for category, metadata := range last {
		if err := mergeDLQ(ctx, admin, category, metadata, written[category]); err != nil {
			return fmt.Errorf("merge category %d: %w", category, err)
		}
		stored, err := readDLQ(ctx, admin, category, run)
		if err != nil {
			return err
		}
		if err := equal("tasks in the DLQ after the merge", len(stored), 0); err != nil {
			return err
		}
	}
	fmt.Printf("Go merged the DLQ tasks of %s, by category: %v\n", run.GetRunID(), written)
	return nil
}

func mergeDLQ(ctx context.Context, admin adminservice.AdminServiceClient, category int, last *commonspb.HistoryDLQTaskMetadata, count int) error {
	merge, err := admin.MergeDLQTasks(ctx, &adminservice.MergeDLQTasksRequest{
		DlqKey: dlqKey(category), InclusiveMaxTaskMetadata: last,
	})
	if err != nil {
		return err
	}
	return eventually(ctx, time.Minute, func() error {
		job, err := admin.DescribeDLQJob(ctx, &adminservice.DescribeDLQJobRequest{JobToken: merge.GetJobToken()})
		if err != nil {
			return err
		}
		if job.GetMessagesProcessed() < int64(count) {
			return fmt.Errorf("the job has not merged %d tasks: %v", count, job)
		}
		return equal("state of the merge", job.GetOperationState(), enumsspb.DLQ_OPERATION_STATE_COMPLETED)
	})
}

func dlqKey(category int) *commonspb.HistoryDLQKey {
	return &commonspb.HistoryDLQKey{TaskCategory: int32(category), SourceCluster: localCluster, TargetCluster: localCluster}
}

const (
	timersInDLQ = `
SELECT encode(message_payload, 'hex') FROM queue_messages
WHERE queue_type = 2 AND split_part(queue_name, '_', 1) = '2'
  AND position(convert_to(:'wid', 'UTF8') IN message_payload) > 0;`
	timersInQueue = `
SELECT encode(data, 'hex') FROM timer_tasks
WHERE position(convert_to(:'wid', 'UTF8') IN data) > 0;`
)

// countOperationTimers reads the database, because Rust does not serve the DLQ yet.
func countOperationTimers(ctx context.Context, run client.WorkflowRun, query string) (int, error) {
	rows, err := chainSQL(ctx, run.GetRunID(), query)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, row := range strings.Fields(rows) {
		data, err := hex.DecodeString(row)
		if err != nil {
			return 0, err
		}
		if query == timersInDLQ {
			var stored persistencespb.HistoryTask
			if err := proto.Unmarshal(data, &stored); err != nil {
				return 0, err
			}
			data = stored.GetBlob().GetData()
		}
		var timer persistencespb.TimerTaskInfo
		if err := proto.Unmarshal(data, &timer); err != nil {
			return 0, err
		}
		if timer.GetTaskType() == enumsspb.TASK_TYPE_STATE_MACHINE_TIMER {
			count++
		}
	}
	return count, nil
}

// writtenToDLQ counts the tasks of the run in the database by category.
func writtenToDLQ(ctx context.Context, run client.WorkflowRun) (map[int]int, error) {
	rows, err := chainSQL(ctx, run.GetRunID(), `
SELECT split_part(queue_name, '_', 1) || ':' || count(*) FROM queue_messages
WHERE queue_type = 2 AND position(convert_to(:'wid', 'UTF8') IN message_payload) > 0
GROUP BY queue_name;`)
	if err != nil {
		return nil, err
	}
	written := map[int]int{}
	for _, row := range strings.Fields(rows) {
		var category, count int
		if _, err := fmt.Sscanf(row, "%d:%d", &category, &count); err != nil {
			return nil, fmt.Errorf("%q: %w", row, err)
		}
		written[category] = count
	}
	return written, nil
}

type storedTask struct {
	kind     enumsspb.TaskType
	metadata *commonspb.HistoryDLQTaskMetadata
}

// readDLQ returns the tasks of the run in the DLQ of the category, as Go reads them.
func readDLQ(ctx context.Context, admin adminservice.AdminServiceClient, category int, run client.WorkflowRun) ([]storedTask, error) {
	var found []storedTask
	request := &adminservice.GetDLQTasksRequest{DlqKey: dlqKey(category), PageSize: 100}
	for {
		page, err := admin.GetDLQTasks(ctx, request)
		if err != nil {
			return nil, fmt.Errorf("read the DLQ of category %d: %w", category, err)
		}
		for _, stored := range page.GetDlqTasks() {
			task, err := newDLQTask(category)
			if err != nil {
				return nil, err
			}
			if err := proto.Unmarshal(stored.GetPayload().GetBlob().GetData(), task); err != nil {
				return nil, err
			}
			if task.GetRunId() == run.GetRunID() {
				found = append(found, storedTask{kind: task.GetTaskType(), metadata: stored.GetMetadata()})
			}
		}
		if len(page.GetNextPageToken()) == 0 {
			return found, nil
		}
		request.NextPageToken = page.GetNextPageToken()
	}
}
