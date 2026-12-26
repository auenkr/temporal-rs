package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	errordetailspb "go.temporal.io/api/errordetails/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

var FrontendThrottle = Scenario{Name: "frontend_throttle", Once: true, Run: func(ctx context.Context, e *Env) error {
	conn, err := grpc.NewClient("127.0.0.1:7233", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	api := wf.NewWorkflowServiceClient(conn)
	names := []string{e.Namespace, "throttle-" + uuid.NewString()}
	if err := e.registerNamespace(ctx, names[1]); err != nil {
		return err
	}
	for _, ns := range names {
		if err := eventually(ctx, 10*time.Second, func() error {
			_, err := api.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
			return err
		}); err != nil {
			return err
		}
	}
	for round := range 2 {
		// Setup probes CountWorkflowExecutions in the primary namespace.
		// Allow two tokens to refill before both the initial and recovery bursts.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2200 * time.Millisecond):
		}
		if err := visibilityBurst(ctx, api, names, round); err != nil {
			return err
		}
	}
	return nil
}}

// Keep all calls inside one refill interval. Exhaust A, then B, then recheck A.
func visibilityBurst(ctx context.Context, api wf.WorkflowServiceClient, names []string, round int) error {
	ctx, cancel := context.WithTimeout(ctx, 900*time.Millisecond)
	defer cancel()
	for i, index := range []int{0, 0, 0, 1, 1, 1, 0} {
		ns := names[index^round]
		var header, trailer metadata.MD
		opts := []grpc.CallOption{grpc.Header(&header), grpc.Trailer(&trailer)}
		var err error
		switch (i + round) % 3 {
		case 0:
			_, err = api.ListOpenWorkflowExecutions(ctx, &wf.ListOpenWorkflowExecutionsRequest{Namespace: ns}, opts...)
		case 1:
			_, err = api.ListClosedWorkflowExecutions(ctx, &wf.ListClosedWorkflowExecutionsRequest{Namespace: ns}, opts...)
		case 2:
			_, err = api.ScanWorkflowExecutions(ctx, &wf.ScanWorkflowExecutionsRequest{Namespace: ns}, opts...)
		}
		fmt.Printf("THROTTLE round=%d call=%d namespace=%d code=%v header=%v/%v trailer=%v/%v\n", round, i, index^round, status.Code(err), header.Get("x-resource-exhausted-cause"), header.Get("x-resource-exhausted-scope"), trailer.Get("x-resource-exhausted-cause"), trailer.Get("x-resource-exhausted-scope"))
		if i != 2 && i != 5 && i != 6 {
			if err != nil {
				return fmt.Errorf("admitted read: %w", err)
			}
			continue
		}
		s := status.Convert(err)
		if s.Code() != codes.ResourceExhausted || s.Message() != "namespace rate limit exceeded" {
			return fmt.Errorf("expected namespace exhaustion, got %v", err)
		}
		var found int
		for _, detail := range s.Details() {
			if d, ok := detail.(*errordetailspb.ResourceExhaustedFailure); ok {
				found++
				if d.Cause != enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT || d.Scope != enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE {
					return fmt.Errorf("unexpected exhaustion detail %v", d)
				}
			}
		}
		if found != 1 {
			return fmt.Errorf("expected one typed rate failure, got %v", s.Details())
		}
	}
	return nil
}
