package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// LimiterDispatch starts a real activity with a committed slot and closes its
// workflow. Only the resulting ReleaseLimiter transfer can free the slot.
// The redrive variant targets History builds without the concurrency server.
func LimiterDispatch(frontend, history string, redrive bool) Scenario {
	name := "limiter_dispatch"
	if redrive {
		name = "limiter_redrive"
	}
	return Scenario{Name: name, Once: true, Run: func(ctx context.Context, env *Env) error {
		needsMerge := redrive && history == cluster.Rust
		if needsMerge {
			if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
				return err
			}
		}
		service := env.Client.WorkflowService()
		ns, err := service.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		namespaceID := ns.GetNamespaceInfo().GetId()
		id, key, slot := uuid.NewString(), uuid.NewString(), uuid.NewString()
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id}, "limiter")
		if err != nil {
			return err
		}
		task, err := env.pollWorkflow(ctx, id)
		if err != nil {
			return err
		}
		queue := &taskqueuepb.TaskQueue{Name: "act-" + id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
		_, err = service.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace, Identity: "limiter", TaskToken: task.GetTaskToken(),
			Commands: []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
					ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
						ActivityId: "activity", ActivityType: &commonpb.ActivityType{Name: "limited"},
						TaskQueue: queue, StartToCloseTimeout: durationpb.New(2 * time.Minute),
					},
				},
			}},
		})
		if err != nil {
			return err
		}
		if err := wantStoredTask(ctx, queue.Name); err != nil {
			return err
		}
		const scheduled = 5 // started, scheduled, started, completed, activity scheduled
		owner := &taskqueuespb.SlotOwner{Owner: &taskqueuespb.SlotOwner_WorkflowEvent{WorkflowEvent: &taskqueuespb.SlotOwner_WorkflowEventOwner{
			WorkflowId: id, RunId: run.GetRunID(), ScheduledEventId: scheduled,
		}}}
		if err := ReserveAndCommitSlot(ctx, namespaceID, key, slot, owner); err != nil {
			return err
		}
		if err := CheckSlotAvailable(ctx, namespaceID, key, false); err != nil {
			return err
		}
		if needsMerge {
			if err := env.Cluster.SwapHistory(ctx, history); err != nil {
				return err
			}
		}
		conn, err := slotClient()
		if err != nil {
			return err
		}
		defer conn.Close()
		start := &historyservice.RecordActivityTaskStartedRequest{
			NamespaceId: namespaceID, WorkflowExecution: task.GetWorkflowExecution(), ScheduledEventId: scheduled,
			RequestId: uuid.NewString(), PollRequest: &workflowservice.PollActivityTaskQueueRequest{
				Namespace: env.Namespace, Identity: "limited-worker", TaskQueue: queue,
			},
			Limiters: []*taskqueuespb.LimiterRef{{LimiterType: enumsspb.LIMITER_TYPE_CONCURRENCY, Key: key, SlotId: slot}},
		}
		for range 2 {
			if _, err := historyservice.NewHistoryServiceClient(conn).RecordActivityTaskStarted(ctx, start); err != nil {
				return fmt.Errorf("start limited activity: %w", err)
			}
		}
		if err := env.Client.TerminateWorkflow(ctx, id, run.GetRunID(), "release slot"); err != nil {
			return err
		}
		if needsMerge {
			if err := redriveLimiter(ctx, env, run, frontend, namespaceID, key, slot); err != nil {
				return err
			}
		}
		return eventually(ctx, 30*time.Second, func() error {
			return CheckSlotAvailable(ctx, namespaceID, key, true)
		})
	}}
}

func redriveLimiter(ctx context.Context, env *Env, run client.WorkflowRun, frontend, namespaceID, key, slot string) error {
	// A new owner can otherwise pick up the original task, hiding a lost DLQ write.
	err := eventually(ctx, 60*time.Second, func() error {
		written, err := writtenToDLQ(ctx, run)
		if err != nil {
			return err
		}
		if err := equal("DLQ transfers", written[tasks.CategoryIDTransfer], 1); err != nil {
			return err
		}
		left, err := chainSQL(ctx, slot, "SELECT count(*) FROM transfer_tasks WHERE position(convert_to(:'wid', 'UTF8') IN data) > 0;")
		if err != nil {
			return err
		}
		return equal("original release transfers", left, "0")
	})
	if err != nil {
		return err
	}
	if frontend != cluster.Go {
		if err := env.Cluster.SwapNamespaceFrontend(ctx, cluster.Go); err != nil {
			return err
		}
	}
	if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if err := CheckSlotAvailable(ctx, namespaceID, key, false); err != nil {
		return fmt.Errorf("before redrive: %w", err)
	}
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	admin := adminservice.NewAdminServiceClient(conn)
	stored, err := readDLQ(ctx, admin, tasks.CategoryIDTransfer, run)
	if err != nil {
		return err
	}
	if len(stored) != 1 || stored[0].kind != enumsspb.TASK_TYPE_TRANSFER_RELEASE_LIMITER {
		return fmt.Errorf("unexpected transfers in DLQ: %v", stored)
	}
	return mergeDLQ(ctx, admin, tasks.CategoryIDTransfer, stored[0].metadata, 1)
}
