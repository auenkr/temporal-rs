package scenarios

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

const (
	// Enough for several at each of the four partitions. The first at each child is forwarded to the root.
	lostPollers = 12
	// Only polls that went straight to the root and forwarded ones are known there. Balanced polls
	// go straight to it in a quarter of the cases.
	pollersAtRoot   = lostPollers/4 + 1
	livePollRounds  = 6
	lostTaskTimeout = 20 * time.Second
	// A task that a lost poller got comes back after lostTaskTimeout.
	livePollLimit = 5 * time.Second
)

var polledTypes = []enumspb.TaskQueueType{
	enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY,
}

// loseFrontendWhilePolling kills the frontend while Matching holds polls of its clients, some of them
// forwarded to the root partition. Matching must not give tasks to these: a poller that is still there
// has to get each task at once.
func loseFrontendWhilePolling(ctx context.Context, e *Env) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	queue := "lost-pollers-" + uuid.NewString()

	// The connection of the SDK client could send the polls again.
	lost, err := newPollClient(e.Namespace, queue)
	if err != nil {
		return err
	}
	defer lost.conn.Close()
	ended := make(chan error, len(polledTypes)*lostPollers)
	for i := range lostPollers {
		identity := fmt.Sprintf("lost-%d", i)
		go func() {
			_, err := lost.pollWorkflow(ctx, identity)
			ended <- err
		}()
		go func() {
			_, err := lost.pollActivity(ctx, identity)
			ended <- err
		}()
	}
	for _, kind := range polledTypes {
		err := eventually(ctx, 30*time.Second, func() error {
			response, err := lost.service.DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{
				Namespace: e.Namespace, TaskQueue: lost.queue(), TaskQueueType: kind,
			})
			if err != nil {
				return err
			}
			if got := len(response.GetPollers()); got < pollersAtRoot {
				return fmt.Errorf("the root partition of %s has %d pollers, want at least %d", kind, got, pollersAtRoot)
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	select {
	case err := <-ended:
		return fmt.Errorf("a poll ended before the frontend was lost: %v", err)
	default:
	}
	// Unlike a stop, this leaves the frontend no time to cancel the polls.
	if err := e.Cluster.CrashService("frontend"); err != nil {
		return err
	}
	for range cap(ended) {
		select {
		case err := <-ended:
			if err == nil {
				return errors.New("a poll succeeded without a task")
			}
		case <-time.After(10 * time.Second):
			return errors.New("a poll goes on without the frontend")
		}
	}
	lost.conn.Close()
	if err := e.Cluster.StartService(ctx, "frontend"); err != nil {
		return err
	}

	live, err := newPollClient(e.Namespace, queue)
	if err != nil {
		return err
	}
	defer live.conn.Close()
	for round := range livePollRounds {
		if err := live.round(ctx, uuid.NewString()); err != nil {
			return fmt.Errorf("round %d: %w", round+1, err)
		}
	}
	return nil
}

type pollClient struct {
	conn      *grpc.ClientConn
	service   workflowservice.WorkflowServiceClient
	namespace string
	name      string
}

func newPollClient(namespace, queue string) (*pollClient, error) {
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &pollClient{conn, workflowservice.NewWorkflowServiceClient(conn), namespace, queue}, nil
}

func (c *pollClient) queue() *taskqueuepb.TaskQueue {
	return &taskqueuepb.TaskQueue{Name: c.name, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
}

func (c *pollClient) pollWorkflow(ctx context.Context, identity string) (*workflowservice.PollWorkflowTaskQueueResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	return c.service.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: c.namespace, TaskQueue: c.queue(), Identity: identity,
	})
}

func (c *pollClient) pollActivity(ctx context.Context, identity string) (*workflowservice.PollActivityTaskQueueResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	return c.service.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
		Namespace: c.namespace, TaskQueue: c.queue(), Identity: identity,
	})
}

// round runs one workflow task and one activity task, each with a single poller that waits for it.
func (c *pollClient) round(ctx context.Context, id string) error {
	return c.roundWithPolls(ctx, id,
		func() (*workflowservice.PollWorkflowTaskQueueResponse, error) { return c.pollWorkflow(ctx, "live") },
		func() (*workflowservice.PollActivityTaskQueueResponse, error) { return c.pollActivity(ctx, "live") })
}

func (c *pollClient) roundWithPolls(ctx context.Context, id string,
	workflowPoll func() (*workflowservice.PollWorkflowTaskQueueResponse, error),
	activityPoll func() (*workflowservice.PollActivityTaskQueueResponse, error),
) error {
	workflowTask, err := receive(workflowPoll,
		func() error {
			_, err := c.service.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
				Namespace:                c.namespace,
				WorkflowId:               id,
				RequestId:                uuid.NewString(),
				WorkflowType:             &commonpb.WorkflowType{Name: "lost-pollers"},
				TaskQueue:                c.queue(),
				WorkflowExecutionTimeout: durationpb.New(5 * time.Minute),
				WorkflowTaskTimeout:      durationpb.New(lostTaskTimeout),
			})
			return err
		})
	if err != nil {
		return fmt.Errorf("workflow task: %w", err)
	}
	if err := equal("workflow of the workflow task", workflowTask.GetWorkflowExecution().GetWorkflowId(), id); err != nil {
		return err
	}

	activityTask, err := receive(activityPoll,
		func() error {
			_, err := c.service.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
				Namespace: c.namespace,
				TaskToken: workflowTask.GetTaskToken(),
				Identity:  "live",
				Commands: []*commandpb.Command{{
					CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
					Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
						ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
							ActivityId:          "activity",
							ActivityType:        &commonpb.ActivityType{Name: "lost-pollers"},
							TaskQueue:           c.queue(),
							StartToCloseTimeout: durationpb.New(lostTaskTimeout),
						},
					},
				}},
			})
			return err
		})
	if err != nil {
		return fmt.Errorf("activity task: %w", err)
	}
	if err := equal("workflow of the activity task", activityTask.GetWorkflowExecution().GetWorkflowId(), id); err != nil {
		return err
	}
	// The end of the activity would add a workflow task that the next round gets.
	_, err = c.service.TerminateWorkflowExecution(ctx, &workflowservice.TerminateWorkflowExecutionRequest{
		Namespace:         c.namespace,
		WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: id},
	})
	return err
}

// receive adds a task once a poll waits for it, and fails if the poll does not get it at once.
func receive[T any](poll func() (T, error), add func() error) (T, error) {
	type result struct {
		response T
		err      error
	}
	var none T
	polled := make(chan result, 1)
	go func() {
		response, err := poll()
		polled <- result{response, err}
	}()
	select {
	case r := <-polled:
		return none, fmt.Errorf("the poll ended without a task: %v", r.err)
	case <-time.After(300 * time.Millisecond):
	}
	if err := add(); err != nil {
		return none, err
	}
	select {
	case r := <-polled:
		return r.response, r.err
	case <-time.After(livePollLimit):
		return none, fmt.Errorf("the live poller did not get it within %s", livePollLimit)
	}
}
