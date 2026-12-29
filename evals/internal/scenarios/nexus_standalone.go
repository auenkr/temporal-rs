package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/server/api/historyservice/v1"
	commonnexus "go.temporal.io/server/common/nexus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// StartStandaloneHTTP keeps the original Go-issued callback header alongside
// the expected result used by the direct History comparison.
func StartStandaloneHTTP(ctx context.Context, env *Env, state enumspb.NexusOperationExecutionStatus) (string, *historyservice.CompleteNexusOperationChasmRequest, error) {
	var raw string
	req, err := standaloneRequest(ctx, env, state, &raw, nil, false)
	return raw, req, err
}

func standaloneRequest(ctx context.Context, env *Env, state enumspb.NexusOperationExecutionStatus, callback *string, callbacks []*commonpb.Callback, checkStart bool) (*historyservice.CompleteNexusOperationChasmRequest, error) {
	return standaloneTarget(ctx, env, env, state, callback, callbacks, checkStart)
}

func standaloneTarget(ctx context.Context, env, target *Env, state enumspb.NexusOperationExecutionStatus, callback *string, callbacks []*commonpb.Callback, checkStart bool) (*historyservice.CompleteNexusOperationChasmRequest, error) {
	id := uuid.NewString()
	queue := "standalone-" + id
	w, op, err := completionWorker(ctx, target.Client, target.Namespace, queue, false)
	if err != nil {
		return nil, err
	}
	defer w.Stop()
	return standaloneCapture(ctx, env, state, callback, callbacks, checkStart, id, op.token)
}

func standaloneCapture(ctx context.Context, env *Env, state enumspb.NexusOperationExecutionStatus, callback *string, callbacks []*commonpb.Callback, checkStart bool, id string, tokens <-chan string) (*historyservice.CompleteNexusOperationChasmRequest, error) {
	queue := "standalone-" + id
	wf := env.Client.WorkflowService()
	input, err := converter.GetDefaultDataConverter().ToPayload("input")
	if err != nil {
		return nil, err
	}
	request := &workflowservice.StartNexusOperationExecutionRequest{
		Namespace: env.Namespace, OperationId: id, Endpoint: queue, Service: "completion", Operation: "capture",
		CompletionCallbacks: callbacks, Input: input, RequestId: "start-" + id, ScheduleToCloseTimeout: durationpb.New(5 * time.Minute),
	}
	if state == enumspb.NEXUS_OPERATION_EXECUTION_STATUS_TIMED_OUT {
		request.StartToCloseTimeout = durationpb.New(40 * time.Second)
	}
	if state == enumspb.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED {
		request.NexusHeader = map[string]string{"x-cancel-control": id}
	}
	deadline := time.Now().Add(30 * time.Second)
	start, err := wf.StartNexusOperationExecution(ctx, request)
	for err != nil && (strings.Contains(err.Error(), "could not find Nexus endpoint by name: "+queue) || strings.Contains(err.Error(), "connect: connection refused")) && time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
		start, err = wf.StartNexusOperationExecution(ctx, request)
	}
	if err != nil {
		return nil, err
	}
	if checkStart {
		if !start.Started || start.RunId == "" {
			return nil, fmt.Errorf("invalid initial start: %v", start)
		}
		if err := checkStandaloneStart(ctx, env, request, start.RunId); err != nil {
			return nil, err
		}
	}
	var raw string
	select {
	case raw = <-tokens:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(30 * time.Second):
		return nil, fmt.Errorf("no callback for standalone operation %s", id)
	}
	token, err := commonnexus.DecodeCallbackToken(raw)
	if err != nil {
		return nil, err
	}
	completion, err := commonnexus.NewCallbackTokenGenerator().DecodeCompletion(token)
	if err != nil {
		return nil, err
	}
	_, business, run, err := commonnexus.CompletionTarget(completion)
	if err != nil || business != id || run != start.RunId {
		return nil, fmt.Errorf("wrong standalone completion target: %s %s %v", business, run, err)
	}
	started, err := wf.PollNexusOperationExecution(ctx, &workflowservice.PollNexusOperationExecutionRequest{
		Namespace: env.Namespace, OperationId: id, RunId: run, WaitStage: enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED,
	})
	if err != nil || started.GetRunId() != run || started.GetWaitStage() != enumspb.NEXUS_OPERATION_WAIT_STAGE_STARTED || started.GetOperationToken() != "async-token" {
		return nil, fmt.Errorf("waiting for durable start: %v %v", started, err)
	}
	req := &historyservice.CompleteNexusOperationChasmRequest{Completion: completion}
	if state == enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED {
		result, err := converter.GetDefaultDataConverter().ToPayload("standalone result")
		if err != nil {
			return nil, err
		}
		req.Outcome = &historyservice.CompleteNexusOperationChasmRequest_Success{Success: result}
	} else {
		failure := &failurepb.Failure{Message: "standalone " + state.String()}
		if state == enumspb.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED {
			failure.FailureInfo = &failurepb.Failure_CanceledFailureInfo{CanceledFailureInfo: &failurepb.CanceledFailureInfo{}}
		}
		req.Outcome = &historyservice.CompleteNexusOperationChasmRequest_Failure{Failure: failure}
	}
	if callback != nil {
		*callback = raw
	}
	return req, nil
}

func checkStandaloneStart(ctx context.Context, env *Env, request *workflowservice.StartNexusOperationExecutionRequest, run string) error {
	wf := env.Client.WorkflowService()
	replay, err := wf.StartNexusOperationExecution(ctx, request)
	if err != nil || replay.GetStarted() || replay.GetRunId() != run {
		return fmt.Errorf("start replay: %v %v", replay, err)
	}
	conflict := proto.Clone(request).(*workflowservice.StartNexusOperationExecutionRequest)
	conflict.RequestId = uuid.NewString()
	_, err = wf.StartNexusOperationExecution(ctx, conflict)
	var existing *serviceerror.NexusOperationExecutionAlreadyStarted
	if !errors.As(err, &existing) || existing.RunId != run || existing.StartRequestId != request.RequestId {
		return fmt.Errorf("start conflict: %T %v", err, err)
	}
	conflict.IdConflictPolicy = enumspb.NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING
	replay, err = wf.StartNexusOperationExecution(ctx, conflict)
	if err != nil || replay.GetStarted() || replay.GetRunId() != run {
		return fmt.Errorf("use existing: %v %v", replay, err)
	}
	return nil
}

func NexusStandalone(frontend, history string) Scenario {
	return standaloneScenario("nexus_standalone", frontend, history)
}

func NexusDelivery(frontend, history string) Scenario {
	return standaloneScenario("nexus_delivery", frontend, history)
}

func NexusVisibility(frontend, history string) Scenario {
	return standaloneScenario("nexus_visibility", frontend, history)
}

func standaloneScenario(name, frontend, history string) Scenario {
	return Scenario{Name: name, Once: true, Run: func(ctx context.Context, env *Env) error {
		if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
			return err
		}
		if frontend != cluster.Go {
			if err := env.Cluster.SwapNamespaceFrontend(ctx, cluster.Go); err != nil {
				return err
			}
		}
		deliverySync := name == "nexus_delivery" && frontend == cluster.Go && os.Getenv("GITHUB_ACTIONS") == "true" && (os.Getenv("DBNAME") == "temporal_baseline" || os.Getenv("DBNAME") == "temporal_rust_history")
		if deliverySync {
			if err := env.Cluster.SwapHistory(ctx, history); err != nil {
				return err
			}
		}
		var receiver *deliveryReceiver
		if name == "nexus_delivery" {
			var err error
			receiver, err = newDeliveryReceiver()
			if err != nil {
				return err
			}
			defer receiver.server.Close()
		}
		cases := map[enumspb.NexusOperationExecutionStatus]*historyservice.CompleteNexusOperationChasmRequest{}
		for _, state := range []enumspb.NexusOperationExecutionStatus{
			enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED,
			enumspb.NEXUS_OPERATION_EXECUTION_STATUS_FAILED,
			enumspb.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED,
		} {
			var callbacks []*commonpb.Callback
			if receiver != nil {
				callbacks = receiver.callbacks(state)
			}
			if name == "nexus_standalone" && state == enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED {
				continue
			}
			req, err := standaloneRequest(ctx, env, state, nil, callbacks, deliverySync)
			if err != nil {
				return fmt.Errorf("standalone setup: %w", err)
			}
			cases[state] = req
		}
		const timedOut = enumspb.NEXUS_OPERATION_EXECUTION_STATUS_TIMED_OUT
		const canceled = enumspb.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED
		var retryAt time.Time
		var reverse *historyservice.CompleteNexusOperationChasmRequest
		var earliestDeadline time.Time
		if name == "nexus_standalone" {
			if err := env.Cluster.SwapHistory(ctx, history); err != nil {
				return err
			}
			const completed = enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED
			var err error
			cases[completed], err = standaloneRequest(ctx, env, completed, nil, nil, true)
			if err != nil {
				return fmt.Errorf("completion start: %w", err)
			}
			reverse, err = standaloneRequest(ctx, env, canceled, nil, nil, true)
			if err != nil {
				return fmt.Errorf("reverse cancellation setup: %w", err)
			}
			earliestDeadline = time.Now().Add(40 * time.Second)
			req, err := standaloneRequest(ctx, env, timedOut, nil, nil, true)
			if err != nil {
				return fmt.Errorf("timeout setup: %w", err)
			}
			cases[timedOut] = req
			if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
				return err
			}
			for _, created := range []*historyservice.CompleteNexusOperationChasmRequest{cases[completed], reverse, req} {
				_, id, run, err := commonnexus.CompletionTarget(created.Completion)
				if err != nil {
					return err
				}
				start := &workflowservice.StartNexusOperationExecutionRequest{
					Namespace: env.Namespace, OperationId: id, Endpoint: "standalone-" + id, Service: "completion", Operation: "capture",
					RequestId: "start-" + id, ScheduleToCloseTimeout: durationpb.New(5 * time.Minute),
				}
				if err := checkStandaloneStart(ctx, env, start, run); err != nil {
					return fmt.Errorf("Go handoff: %w", err)
				}
				desc, err := env.Client.WorkflowService().DescribeNexusOperationExecution(ctx, &workflowservice.DescribeNexusOperationExecutionRequest{
					Namespace: env.Namespace, OperationId: id, RunId: run,
				})
				info := desc.GetInfo()
				if err != nil || info.GetStatus() != enumspb.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING || info.GetState() != enumspb.PENDING_NEXUS_OPERATION_STATE_STARTED || info.GetOperationToken() != "async-token" || info.GetAttempt() != 1 {
					return fmt.Errorf("Go readback of started operation: %v %v", desc, err)
				}
			}
			retryAt, err = seedCancellation(ctx, env, cases[canceled])
			if err != nil {
				return fmt.Errorf("Go cancellation setup: %w", err)
			}
		}
		if err := env.Cluster.SwapHistory(ctx, history); err != nil {
			return err
		}
		if !earliestDeadline.IsZero() && !time.Now().Before(earliestDeadline) {
			return fmt.Errorf("handoff missed the operation deadline")
		}
		if !retryAt.IsZero() {
			if err := resumeCancellation(ctx, env, cases[canceled], retryAt); err != nil {
				return err
			}
		}
		conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		h := historyservice.NewHistoryServiceClient(conn)
		for _, state := range []enumspb.NexusOperationExecutionStatus{timedOut, enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED, enumspb.NEXUS_OPERATION_EXECUTION_STATUS_FAILED, canceled} {
			req := cases[state]
			if req == nil {
				continue
			}
			if state == timedOut {
				_, id, run, err := commonnexus.CompletionTarget(req.Completion)
				if err != nil {
					return err
				}
				deadline := time.Now().Add(70 * time.Second)
				for {
					list, err := env.Client.WorkflowService().ListNexusOperationExecutions(ctx, &workflowservice.ListNexusOperationExecutionsRequest{
						Namespace: env.Namespace, Query: "OperationId = '" + id + "'",
					})
					if err != nil {
						return err
					}
					if len(list.Operations) == 1 && list.Operations[0].RunId == run && list.Operations[0].GetStatus() == timedOut && list.Operations[0].CloseTime != nil {
						break
					}
					if time.Now().After(deadline) {
						return fmt.Errorf("standalone timeout not indexed: %v", list)
					}
					time.Sleep(time.Second)
				}
				if _, err := h.CompleteNexusOperationChasm(ctx, req); status.Code(err) != codes.FailedPrecondition {
					return fmt.Errorf("late completion after timeout: %v", err)
				}
				continue
			}
			var probe *nexusSyncProbe
			if deliverySync || name == "nexus_standalone" && frontend == cluster.Go && os.Getenv("GITHUB_ACTIONS") == "true" && (os.Getenv("DBNAME") == "temporal_baseline" || os.Getenv("DBNAME") == "temporal_rust_history") {
				probe, err = beginNexusSync(ctx, h, req, cases)
				if err != nil {
					return fmt.Errorf("%s before completion: %w", state, err)
				}
			}
			bad := proto.Clone(req).(*historyservice.CompleteNexusOperationChasmRequest)
			bad.Completion.RequestId = "wrong-request"
			if _, err := h.CompleteNexusOperationChasm(ctx, bad); status.Code(err) != codes.NotFound {
				return fmt.Errorf("%s wrong request: %v", state, err)
			}
			if _, err := h.CompleteNexusOperationChasm(ctx, req); err != nil {
				return fmt.Errorf("%s completion: %w", state, err)
			}
			if _, err := h.CompleteNexusOperationChasm(ctx, req); status.Code(err) != codes.FailedPrecondition {
				return fmt.Errorf("%s duplicate: %v", state, err)
			} else {
				fmt.Printf("%s standalone duplicate: %v\n", state, err)
			}
			if deliverySync {
				if err := receiver.verify(ctx, map[enumspb.NexusOperationExecutionStatus]*historyservice.CompleteNexusOperationChasmRequest{state: req}); err != nil {
					return err
				}
				if err := probe.finishDelivery(ctx, h, deliveryAttempts(state)); err != nil {
					return fmt.Errorf("%s sync after delivery: %w", state, err)
				}
			} else if probe != nil {
				if err := probe.finish(ctx, h); err != nil {
					return fmt.Errorf("%s after completion: %w", state, err)
				}
			}
		}
		if receiver != nil && !deliverySync {
			if err := receiver.verify(ctx, cases); err != nil {
				return err
			}
		}
		if name == "nexus_visibility" {
			for state, req := range cases {
				_, id, run, err := commonnexus.CompletionTarget(req.Completion)
				if err != nil {
					return err
				}
				deadline := time.Now().Add(30 * time.Second)
				for {
					list, err := env.Client.WorkflowService().ListNexusOperationExecutions(ctx, &workflowservice.ListNexusOperationExecutionsRequest{
						Namespace: env.Namespace, Query: "OperationId = '" + id + "'",
					})
					if err != nil {
						return err
					}
					if len(list.Operations) == 1 && list.Operations[0].GetStatus() == state {
						op := list.Operations[0]
						if op.RunId != run || op.OperationId != id || op.Endpoint != "standalone-"+id || op.Service != "completion" || op.Operation != "capture" || op.ScheduleTime == nil || op.CloseTime == nil {
							return fmt.Errorf("wrong standalone visibility: %v", op)
						}
						fmt.Printf("standalone indexed %s %s\n", id, state)
						break
					}
					if time.Now().After(deadline) {
						return fmt.Errorf("visibility did not reach %s for %s: %v", state, id, list)
					}
					time.Sleep(200 * time.Millisecond)
				}
			}
		}
		if reverse != nil {
			if err := requestCancellation(ctx, env, cases[canceled], true); err != nil {
				return err
			}
			if err := requestCancellation(ctx, env, reverse, false); err != nil {
				return err
			}
			_, id, _, err := commonnexus.CompletionTarget(reverse.Completion)
			if err != nil {
				return err
			}
			if err := cancelAttempt(ctx, env, id, 1); err != nil {
				return err
			}
			time.Sleep(time.Second)
		}
		if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
			return err
		}
		if reverse != nil {
			if err := finishReverseCancellation(ctx, env, h, reverse); err != nil {
				return fmt.Errorf("reverse cancellation: %w", err)
			}
		}
		for state, req := range cases {
			_, id, run, err := commonnexus.CompletionTarget(req.Completion)
			if err != nil {
				return err
			}
			for _, runID := range []string{run, ""} {
				desc, err := env.Client.WorkflowService().DescribeNexusOperationExecution(ctx, &workflowservice.DescribeNexusOperationExecutionRequest{
					Namespace: env.Namespace, OperationId: id, RunId: runID, IncludeOutcome: true,
				})
				if err != nil {
					return err
				}
				if receiver != nil {
					cbs := desc.GetCompletionCallbacks()
					if len(cbs) != 1 || cbs[0].GetInfo().GetState() != enumspb.CALLBACK_STATE_SUCCEEDED || cbs[0].GetInfo().GetAttempt() != deliveryAttempts(state) {
						return fmt.Errorf("callback state after handoff for %v: %v", state, cbs)
					}
				}
				if name == "nexus_standalone" && state == canceled {
					if err := checkCancellation(desc.GetInfo().GetCancellationInfo()); err != nil {
						return err
					}
				}
				if state == timedOut {
					if desc.RunId != run || desc.GetInfo().GetStatus() != timedOut || desc.GetFailure().GetTimeoutFailureInfo().GetTimeoutType() != enumspb.TIMEOUT_TYPE_START_TO_CLOSE || desc.GetFailure().GetMessage() != "operation timed out" {
						return fmt.Errorf("timeout after handoff: %v", desc)
					}
					continue
				}
				if desc.RunId != run || desc.GetInfo().GetStatus() != state || !proto.Equal(desc.GetResult(), req.GetSuccess()) || !proto.Equal(desc.GetFailure(), req.GetFailure()) {
					return fmt.Errorf("%s standalone mismatch: %v", state, desc)
				}
			}
		}
		if frontend != cluster.Go {
			if err := env.Cluster.SwapNamespaceFrontend(ctx, frontend); err != nil {
				return err
			}
		}
		return env.Cluster.SwapHistory(ctx, history)
	}}
}
