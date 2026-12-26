package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueue "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// FrontendHandoff keeps the same SDK client, worker and workflow across SIGTERM.
func FrontendHandoff(target string) Scenario {
	return Scenario{Name: "handoff", Run: func(ctx context.Context, e *Env) error {
		run, err := e.start(ctx, phasedWorkflow, phasedTimer)
		if err != nil {
			return err
		}
		if err := e.waitForState(ctx, run, waiting); err != nil {
			return err
		}
		conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		api := workflowservice.NewWorkflowServiceClient(conn)
		queue := &taskqueue.TaskQueue{Name: "handoff-" + uuid.NewString()}
		pollCtx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		type outcome struct {
			kind enumspb.TaskQueueType
			size int
			err  error
		}
		done := make(chan outcome, 2)
		for _, kind := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY} {
			go func() {
				var response proto.Message
				var err error
				if kind == enumspb.TASK_QUEUE_TYPE_WORKFLOW {
					response, err = api.PollWorkflowTaskQueue(pollCtx, &workflowservice.PollWorkflowTaskQueueRequest{Namespace: e.Namespace, TaskQueue: queue, Identity: queue.Name})
				} else {
					response, err = api.PollActivityTaskQueue(pollCtx, &workflowservice.PollActivityTaskQueueRequest{Namespace: e.Namespace, TaskQueue: queue, Identity: queue.Name})
				}
				done <- outcome{kind, proto.Size(response), err}
			}()
			if err := eventually(ctx, 10*time.Second, func() error {
				r, err := api.DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{Namespace: e.Namespace, TaskQueue: queue, TaskQueueType: kind})
				if err != nil {
					return err
				}
				for _, p := range r.Pollers {
					if p.Identity == queue.Name {
						return nil
					}
				}
				return fmt.Errorf("no %v poller", kind)
			}); err != nil {
				return err
			}
		}
		select {
		case early := <-done:
			return fmt.Errorf("poll ended before SIGTERM: %+v", early)
		default:
		}
		if err := e.Cluster.SwapNamespaceFrontend(ctx, target); err != nil {
			return err
		}
		for range 2 {
			r := <-done
			fmt.Printf("frontend shutdown %v code=%v bytes=%d err=%v\n", r.kind, status.Code(r.err), r.size, r.err)
			if status.Code(r.err) != codes.Unavailable || r.size != 0 {
				return fmt.Errorf("unexpected shutdown response: %+v", r)
			}
		}
		if err := eventually(ctx, 30*time.Second, func() error {
			return e.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), finishSignal, "signal")
		}); err != nil {
			return err
		}
		return e.wantPhasedResult(ctx, run)
	}}
}
