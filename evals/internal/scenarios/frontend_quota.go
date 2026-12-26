package scenarios

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	errordetailspb "go.temporal.io/api/errordetails/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

var FrontendQuota = Scenario{Name: "frontend_quota", Once: true, Run: func(ctx context.Context, e *Env) error {
	peer, err := e.Cluster.StartFrontendPeer(ctx)
	if err != nil {
		return err
	}
	defer peer.Kill()
	// Create the namespace after convergence, without SDK worker polls.
	env, err := setupNamespace(ctx, e.Cluster, "quota-"+uuid.NewString(), false)
	if err != nil {
		return err
	}
	defer env.Close()
	var hosts []wf.WorkflowServiceClient
	for _, address := range []string{cluster.FrontendAddress, cluster.FrontendPeer} {
		conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			return err
		}
		defer conn.Close()
		api := wf.NewWorkflowServiceClient(conn)
		if err := eventually(ctx, 30*time.Second, func() error {
			_, err := api.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
			return err
		}); err != nil {
			return err
		}
		hosts = append(hosts, api)
	}
	for round := range 2 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2200 * time.Millisecond):
		}
		// Both hosts must consume their shares inside a single refill interval.
		burst, cancel := context.WithTimeout(ctx, 900*time.Millisecond)
		for _, i := range []int{round, 1 - round} {
			if err := quotaReads(burst, hosts[i], env.Namespace, 2); err != nil {
				cancel()
				return fmt.Errorf("round %d host %d: %w", round, i, err)
			}
			fmt.Printf("QUOTA round=%d host=%d visibility=2+1 registration=2+1\n", round, i)
		}
		cancel()
	}
	if err := quotaPolls(ctx, hosts, env); err != nil {
		return err
	}
	return peer.CheckFrontendPair(ctx)
}}

func quotaReads(ctx context.Context, api wf.WorkflowServiceClient, ns string, capacity int) error {
	for i := 0; i <= capacity; i++ {
		var h, t metadata.MD
		_, err := api.ScanWorkflowExecutions(ctx, &wf.ScanWorkflowExecutionsRequest{Namespace: ns}, grpc.Header(&h), grpc.Trailer(&t))
		if i == capacity {
			if err := quotaError(err, h, t, enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE, "namespace rate limit exceeded"); err != nil {
				return err
			}
		} else if err != nil {
			return fmt.Errorf("visibility admission: %w", err)
		}
	}
	// A duplicate is a read-only way to prove the request reached the handler.
	for i := range 3 {
		var h, t metadata.MD
		_, err := api.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)}, grpc.Header(&h), grpc.Trailer(&t))
		if i == 2 {
			return quotaError(err, h, t, enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM, "service rate limit exceeded")
		}
		if status.Code(err) != codes.AlreadyExists {
			return fmt.Errorf("registration admission: %v", err)
		}
	}
	return nil
}

func quotaError(err error, h, t metadata.MD, cause enumspb.ResourceExhaustedCause, scope enumspb.ResourceExhaustedScope, message string) error {
	const causeKey, scopeKey = "x-resource-exhausted-cause", "x-resource-exhausted-scope"
	s := status.Convert(err)
	if s.Code() != codes.ResourceExhausted || s.Message() != message || !slices.Equal(h.Get(causeKey), []string{cause.String()}) || !slices.Equal(h.Get(scopeKey), []string{scope.String()}) || len(t.Get(causeKey))+len(t.Get(scopeKey)) != 0 {
		return fmt.Errorf("expected %s/%s, got %v headers=%v trailers=%v", cause, scope, err, h, t)
	}
	found := 0
	for _, detail := range s.Details() {
		if d, ok := detail.(*errordetailspb.ResourceExhaustedFailure); ok && d.Cause == cause && d.Scope == scope {
			found++
		}
	}
	if found != 1 {
		return fmt.Errorf("expected %s/%s typed detail, got %v", cause, scope, s.Details())
	}
	fmt.Printf("QUOTA %s %s %s\n", cause, scope, message)
	return nil
}

func quotaPolls(ctx context.Context, hosts []wf.WorkflowServiceClient, env *Env) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	type result struct {
		task *wf.PollWorkflowTaskQueueResponse
		err  error
	}
	var queues []*taskqueuepb.TaskQueue
	var pending []chan result
	for _, api := range hosts {
		q := &taskqueuepb.TaskQueue{Name: "quota-" + uuid.NewString()}
		queues = append(queues, q)
		done := make(chan result, 1)
		pending = append(pending, done)
		go func() {
			task, err := api.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: env.Namespace, TaskQueue: q, Identity: q.Name})
			done <- result{task, err}
		}()
		if err := eventually(ctx, 10*time.Second, func() error {
			resp, err := api.DescribeTaskQueue(ctx, &wf.DescribeTaskQueueRequest{Namespace: env.Namespace, TaskQueue: q, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW})
			if err != nil {
				return err
			}
			for _, p := range resp.Pollers {
				if p.Identity == q.Name {
					return nil
				}
			}
			return fmt.Errorf("missing poller for %s", q.Name)
		}); err != nil {
			return err
		}
	}
	for i, api := range hosts {
		var h, t metadata.MD
		probe, stop := context.WithTimeout(ctx, 5*time.Second)
		_, err := api.PollWorkflowTaskQueue(probe, &wf.PollWorkflowTaskQueueRequest{Namespace: env.Namespace, TaskQueue: queues[i], Identity: "extra"}, grpc.Header(&h), grpc.Trailer(&t))
		stop()
		if err := quotaError(err, h, t, enumspb.RESOURCE_EXHAUSTED_CAUSE_CONCURRENT_LIMIT, enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE, "namespace concurrent poller limit exceeded"); err != nil {
			return fmt.Errorf("poll host %d: %w", i, err)
		}
	}
	for i, api := range hosts {
		for attempt := range 2 {
			run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queues[i].Name}, "quota")
			if err != nil {
				return err
			}
			var r result
			if attempt == 0 {
				r = <-pending[i]
			} else {
				r.task, r.err = api.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: env.Namespace, TaskQueue: queues[i], Identity: "recovered"})
			}
			if r.err != nil || r.task.GetWorkflowExecution().GetRunId() != run.GetRunID() {
				return fmt.Errorf("host %d attempt %d poll %v: %v", i, attempt, r.task, r.err)
			}
		}
		fmt.Printf("QUOTA host=%d poll recovered\n", i)
	}
	return nil
}
