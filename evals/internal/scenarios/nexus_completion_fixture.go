package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/nexus-rpc/sdk-go/nexus"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	tokenpb "go.temporal.io/server/api/token/v1"
	commonnexus "go.temporal.io/server/common/nexus"
	"google.golang.org/grpc"
)

type completionOperation struct {
	nexus.UnimplementedOperation[string, string]
	early bool
	token chan string
}

func (*completionOperation) Name() string { return "capture" }

func (op *completionOperation) Start(_ context.Context, _ string, opts nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[string], error) {
	select {
	case op.token <- opts.CallbackHeader.Get("temporal-callback-token"):
	default:
	}
	if op.early {
		// Keep the operation eligible for a start fabricated by completion.
		return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeInternal, "hold start for completion")
	}
	return &nexus.HandlerStartOperationResultAsync{OperationToken: "async-token"}, nil
}

func completionCaller(ctx workflow.Context, endpoint string) (string, error) {
	var result string
	err := workflow.NewNexusClient(endpoint, "completion").ExecuteOperation(ctx, "capture", "input",
		workflow.NexusOperationOptions{ScheduleToCloseTimeout: 5 * time.Minute}).Get(ctx, &result)
	return result, err
}

func completionWorker(ctx context.Context, c client.Client, namespace, queue string, early bool) (worker.Worker, *completionOperation, error) {
	_, err := c.OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{
			Name: queue,
			Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{
				Worker: &nexuspb.EndpointTarget_Worker{Namespace: namespace, TaskQueue: queue},
			}},
		},
	}, grpc.WaitForReady(true))
	if err != nil {
		return nil, nil, err
	}
	op := &completionOperation{early: early, token: make(chan string, 1)}
	service := nexus.NewService("completion")
	if err := service.Register(op); err != nil {
		return nil, nil, err
	}
	w := worker.New(c, queue, worker.Options{})
	w.RegisterWorkflow(completionCaller)
	w.RegisterNexusService(service)
	if err := w.Start(); err != nil {
		return nil, nil, err
	}
	return w, op, nil
}

// StartNexusCompletion uses Go History and Frontend to issue a real callback token.
// Stop the SDK worker before returning so terminal history stays available for inspection.
func StartNexusCompletion(ctx context.Context, c client.Client, namespace string, early bool) (client.WorkflowRun, string, *tokenpb.NexusOperationCompletion, error) {
	return startNexusCompletion(ctx, c, namespace, early, "")
}

func startNexusCompletion(ctx context.Context, c client.Client, namespace string, early bool, id string) (client.WorkflowRun, string, *tokenpb.NexusOperationCompletion, error) {
	if id == "" {
		id = uuid.NewString()
	}
	queue := "completion-" + id
	w, op, err := completionWorker(ctx, c, namespace, queue, early)
	if err != nil {
		return nil, "", nil, err
	}
	defer w.Stop()
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue}, completionCaller, queue)
	if err != nil {
		return nil, "", nil, err
	}
	var raw string
	select {
	case raw = <-op.token:
	case <-ctx.Done():
		return nil, "", nil, ctx.Err()
	case <-time.After(30 * time.Second):
		return nil, "", nil, fmt.Errorf("no Nexus callback token for %s", id)
	}
	token, err := commonnexus.DecodeCallbackToken(raw)
	if err != nil {
		return nil, "", nil, err
	}
	completion, err := commonnexus.NewCallbackTokenGenerator().DecodeCompletion(token)
	if err != nil {
		return nil, "", nil, err
	}
	_, workflowID, runID, err := commonnexus.CompletionTarget(completion)
	if err != nil || workflowID != id || runID != run.GetRunID() {
		return nil, "", nil, fmt.Errorf("unexpected callback token for %s", id)
	}
	if !early {
		env := &Env{Client: c, Namespace: namespace}
		if err := eventually(ctx, 30*time.Second, func() error {
			if err := env.wantEvents(ctx, run, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED, 1); err != nil {
				return err
			}
			return env.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, 2)
		}); err != nil {
			return nil, "", nil, err
		}
	}
	return run, raw, completion, nil
}
