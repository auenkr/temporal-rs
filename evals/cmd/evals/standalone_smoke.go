package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Go creates each kind on queues without pollers. Rust must return the same
// identities through SQL visibility and route each mutation to Go History.
type standaloneTargets struct {
	activity, nexus [3]string
	endpoint        string
	completionQueue string
	failedNexus     bool
	raceCallbacks   bool
	earlyCallback   bool
	concurrentStart bool
	cancelAckRace   bool
	cancelOrder     string
	membershipProbe bool
	namespaceID     string
	cancelAttempt   int32
	callbackToken   string
}

func retryStandalone(ctx context.Context, fn func() error) error {
	deadline := time.Now().Add(45 * time.Second)
	for {
		err := fn()
		if err == nil || time.Now().After(deadline) || ctx.Err() != nil {
			return err
		}
		time.Sleep(300 * time.Millisecond)
	}
}

func (s *standaloneTargets) start(ctx context.Context, conn *grpc.ClientConn, svc workflowservice.WorkflowServiceClient, ns string) error {
	s.endpoint = "eval-" + uuid.NewString()
	queue := "standalone-" + uuid.NewString()
	if err := retryStandalone(ctx, func() error {
		_, err := svc.CountActivityExecutions(ctx, &workflowservice.CountActivityExecutionsRequest{Namespace: ns})
		return err
	}); err != nil {
		return fmt.Errorf("Go count: %w", err)
	}
	_, err := operatorservice.NewOperatorServiceClient(conn).CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{Name: s.endpoint, Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{Worker: &nexuspb.EndpointTarget_Worker{Namespace: ns, TaskQueue: queue}}}},
	})
	if err != nil {
		return fmt.Errorf("create endpoint: %w", err)
	}
	if s.completionQueue != "" {
		_, err := operatorservice.NewOperatorServiceClient(conn).CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
			Spec: &nexuspb.EndpointSpec{Name: s.completionQueue, Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{Worker: &nexuspb.EndpointTarget_Worker{Namespace: ns, TaskQueue: s.completionQueue}}}},
		})
		if err != nil {
			return fmt.Errorf("create completion endpoint: %w", err)
		}
	}
	for i := range s.activity {
		id := fmt.Sprintf("target-%d", i)
		a := &workflowservice.StartActivityExecutionRequest{Namespace: ns, ActivityId: id, RequestId: uuid.NewString(), ActivityType: &commonpb.ActivityType{Name: "StandaloneEval"}, TaskQueue: &taskqueuepb.TaskQueue{Name: queue}, ScheduleToCloseTimeout: durationpb.New(10 * time.Minute)}
		n := &workflowservice.StartNexusOperationExecutionRequest{Namespace: ns, OperationId: id, RequestId: uuid.NewString(), Endpoint: s.endpoint, Service: "Eval", Operation: "Standalone", ScheduleToCloseTimeout: durationpb.New(10 * time.Minute)}
		if i == 0 && s.completionQueue != "" {
			a.TaskQueue.Name, n.Endpoint = s.completionQueue, s.completionQueue
		}
		if err := retryStandalone(ctx, func() error {
			resp, err := svc.StartActivityExecution(ctx, a)
			if err == nil {
				s.activity[i] = resp.RunId
			}
			return err
		}); err != nil {
			return fmt.Errorf("Go start activity: %w", err)
		}
		if err := retryStandalone(ctx, func() error {
			resp, err := svc.StartNexusOperationExecution(ctx, n)
			if err == nil {
				s.nexus[i] = resp.RunId
			}
			return err
		}); err != nil {
			return fmt.Errorf("Go start Nexus: %w", err)
		}
	}
	return retryStandalone(ctx, func() error { return s.visible(ctx, svc, ns) })
}

func (s *standaloneTargets) visible(ctx context.Context, svc workflowservice.WorkflowServiceClient, ns string) error {
	aq := "ActivityType = 'StandaloneEval'"
	nq := "Service = 'Eval' AND Operation = 'Standalone'"
	ac, err := svc.CountActivityExecutions(ctx, &workflowservice.CountActivityExecutionsRequest{Namespace: ns, Query: aq})
	if err != nil || ac.GetCount() != 3 {
		return fmt.Errorf("activity count %v: %v", ac, err)
	}
	nc, err := svc.CountNexusOperationExecutions(ctx, &workflowservice.CountNexusOperationExecutionsRequest{Namespace: ns, Query: nq})
	if err != nil || nc.GetCount() != 3 {
		return fmt.Errorf("Nexus count %v: %v", nc, err)
	}
	activities, operations := map[string]string{}, map[string]string{}
	var token []byte
	for page := 0; page < 4; page++ {
		a, err := svc.ListActivityExecutions(ctx, &workflowservice.ListActivityExecutionsRequest{Namespace: ns, Query: aq, PageSize: 2, NextPageToken: token})
		if err != nil {
			return err
		}
		for _, v := range a.Executions {
			if v.GetActivityType().GetName() != "StandaloneEval" || v.TaskQueue == "" || v.CloseTime != nil {
				return fmt.Errorf("unexpected activity: %v", v)
			}
			activities[v.ActivityId] = v.RunId
		}
		token = a.NextPageToken
		if len(token) == 0 {
			break
		}
	}
	token = nil
	for page := 0; page < 4; page++ {
		n, err := svc.ListNexusOperationExecutions(ctx, &workflowservice.ListNexusOperationExecutionsRequest{Namespace: ns, Query: nq, PageSize: 2, NextPageToken: token})
		if err != nil {
			return err
		}
		for _, v := range n.Operations {
			endpoint := s.endpoint
			if v.OperationId == "target-0" && s.completionQueue != "" {
				endpoint = s.completionQueue
			}
			if v.Endpoint != endpoint || v.Service != "Eval" || v.Operation != "Standalone" || v.CloseTime != nil {
				return fmt.Errorf("unexpected Nexus: %v", v)
			}
			operations[v.OperationId] = v.RunId
		}
		token = n.NextPageToken
		if len(token) == 0 {
			break
		}
	}
	for i := range s.activity {
		id := fmt.Sprintf("target-%d", i)
		if activities[id] != s.activity[i] || operations[id] != s.nexus[i] || s.activity[i] == "" || s.nexus[i] == "" {
			return fmt.Errorf("wrong run IDs for %s: %v %v", id, activities, operations)
		}
	}
	_, err = svc.TerminateActivityExecution(ctx, &workflowservice.TerminateActivityExecutionRequest{Namespace: ns, ActivityId: "target-0", RunId: "invalid"})
	if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "invalid run id: must be a valid UUID" {
		return fmt.Errorf("bad activity validation: %v", err)
	}
	_, err = svc.RequestCancelNexusOperationExecution(ctx, &workflowservice.RequestCancelNexusOperationExecutionRequest{Namespace: ns, OperationId: "target-0", RunId: "invalid"})
	if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "run_id is not a valid UUID" {
		return fmt.Errorf("bad Nexus validation: %v", err)
	}
	return nil
}

func (s *standaloneTargets) check(ctx context.Context, svc workflowservice.WorkflowServiceClient, ns string) error {
	if err := s.visible(ctx, svc, ns); err != nil {
		return err
	}
	_, err := svc.RequestCancelActivityExecution(ctx, &workflowservice.RequestCancelActivityExecutionRequest{Namespace: ns, ActivityId: "target-0", RunId: s.activity[0], Reason: "eval"})
	if err != nil {
		return fmt.Errorf("cancel activity: %w", err)
	}
	_, err = svc.RequestCancelNexusOperationExecution(ctx, &workflowservice.RequestCancelNexusOperationExecutionRequest{Namespace: ns, OperationId: "target-0", RunId: s.nexus[0], Reason: "eval"})
	if err != nil {
		return fmt.Errorf("cancel Nexus: %w", err)
	}
	_, err = svc.TerminateActivityExecution(ctx, &workflowservice.TerminateActivityExecutionRequest{Namespace: ns, ActivityId: "target-1", RunId: s.activity[1], Reason: "eval"})
	if err != nil {
		return fmt.Errorf("terminate activity: %w", err)
	}
	_, err = svc.TerminateNexusOperationExecution(ctx, &workflowservice.TerminateNexusOperationExecutionRequest{Namespace: ns, OperationId: "target-1", RunId: s.nexus[1], Reason: "eval"})
	if err != nil {
		return fmt.Errorf("terminate Nexus: %w", err)
	}
	_, err = svc.DeleteActivityExecution(ctx, &workflowservice.DeleteActivityExecutionRequest{Namespace: ns, ActivityId: "target-2", RunId: s.activity[2]})
	if err != nil {
		return fmt.Errorf("delete activity: %w", err)
	}
	_, err = svc.DeleteNexusOperationExecution(ctx, &workflowservice.DeleteNexusOperationExecutionRequest{Namespace: ns, OperationId: "target-2", RunId: s.nexus[2]})
	if err != nil {
		return fmt.Errorf("delete Nexus: %w", err)
	}
	return nil
}
