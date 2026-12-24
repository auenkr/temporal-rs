package scenarios

import (
	"context"
	"fmt"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

type completionCase struct {
	request *historyservice.CompleteNexusOperationRequest
	early   bool
}

func NexusCompletion(frontend, history string) Scenario {
	return Scenario{Name: "nexus_completion", Once: true, Run: func(ctx context.Context, env *Env) error {
		if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
			return err
		}
		if frontend != cluster.Go {
			if err := env.Cluster.SwapNamespaceFrontend(ctx, cluster.Go); err != nil {
				return err
			}
		}
		var cases []completionCase
		for _, state := range []string{"succeeded", "failed", "canceled"} {
			early := state == "succeeded"
			run, _, token, err := StartNexusCompletion(ctx, env.Client, env.Namespace, early)
			if err != nil {
				return fmt.Errorf("prepare %s: %w", state, err)
			}
			link := &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{WorkflowEvent: &commonpb.Link_WorkflowEvent{
				Namespace: env.Namespace, WorkflowId: run.GetID(), RunId: run.GetRunID(),
				Reference: &commonpb.Link_WorkflowEvent_EventRef{EventRef: &commonpb.Link_WorkflowEvent_EventReference{
					EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, EventId: 1,
				}},
			}}}
			req := &historyservice.CompleteNexusOperationRequest{
				Completion: token, State: state, OperationToken: "completion-token",
				StartTime: timestamppb.Now(), Links: []*commonpb.Link{link},
			}
			if early {
				result, err := converter.GetDefaultDataConverter().ToPayload("completed")
				if err != nil {
					return err
				}
				req.Outcome = &historyservice.CompleteNexusOperationRequest_Success{Success: result}
			} else if state == "canceled" {
				req.Outcome = &historyservice.CompleteNexusOperationRequest_Failure{Failure: &nexuspb.Failure{
					Message: "wrapper", Metadata: map[string]string{"type": "nexus.OperationError", "unwrap-error": "true"},
					Details: []byte(`{"state":"canceled"}`), Cause: &nexuspb.Failure{Message: "operation canceled"},
				}}
			} else {
				req.Outcome = &historyservice.CompleteNexusOperationRequest_Failure{Failure: &nexuspb.Failure{Message: "operation failed"}}
			}
			cases = append(cases, completionCase{req, early})
		}
		if frontend != cluster.Go {
			if err := env.Cluster.SwapNamespaceFrontend(ctx, frontend); err != nil {
				return err
			}
		}
		if err := env.Cluster.SwapHistory(ctx, history); err != nil {
			return err
		}
		conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		h := historyservice.NewHistoryServiceClient(conn)
		for _, test := range cases {
			req := test.request
			malformed := proto.Clone(req).(*historyservice.CompleteNexusOperationRequest)
			malformed.State = "failed"
			malformed.Outcome = &historyservice.CompleteNexusOperationRequest_Failure{Failure: &nexuspb.Failure{
				Metadata: map[string]string{"type": "nexus.OperationError"}, Details: []byte("{"),
			}}
			if _, err := h.CompleteNexusOperation(ctx, malformed); status.Code(err) != codes.InvalidArgument {
				return fmt.Errorf("malformed failure: want InvalidArgument, got %v", err)
			}
			for _, id := range []string{"", "wrong-request"} {
				bad := proto.Clone(req).(*historyservice.CompleteNexusOperationRequest)
				bad.Completion.RequestId = id
				if _, err := h.CompleteNexusOperation(ctx, bad); status.Code(err) != codes.NotFound {
					return fmt.Errorf("%s request ID %q: want NotFound, got %v", req.State, id, err)
				}
			}
			if _, err := h.CompleteNexusOperation(ctx, req); err != nil {
				return fmt.Errorf("%s completion: %w", req.State, err)
			}
			if _, err := h.CompleteNexusOperation(ctx, req); status.Code(err) != codes.NotFound {
				return fmt.Errorf("%s duplicate: want NotFound, got %v", req.State, err)
			}
		}
		if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
			return err
		}
		for _, test := range cases {
			if err := test.verify(ctx, env); err != nil {
				return err
			}
		}
		return env.Cluster.SwapHistory(ctx, history)
	}}
}

func (test completionCase) verify(ctx context.Context, env *Env) error {
	req := test.request
	token := req.Completion
	events, err := (resetWorkflow{env: env, id: token.WorkflowId}).history(ctx, token.RunId)
	if err != nil {
		return err
	}
	var started, terminal int
	var scheduled int64
	for _, event := range events {
		if event.GetNexusOperationScheduledEventAttributes() != nil {
			scheduled = event.EventId
		}
		if a := event.GetNexusOperationStartedEventAttributes(); a != nil {
			started++
			if scheduled == 0 || a.ScheduledEventId != scheduled || a.RequestId != token.RequestId {
				return fmt.Errorf("incorrect start identity: %v", a)
			}
			if test.early {
				if a.OperationToken != req.OperationToken || !proto.Equal(event.EventTime, req.StartTime) || len(event.Links) != 1 || !proto.Equal(event.Links[0], req.Links[0]) {
					return fmt.Errorf("fabricated start lost token, time or workflow link: %v", event)
				}
			} else if a.OperationToken != "async-token" {
				return fmt.Errorf("existing start overwritten: %v", a)
			}
		}
		if a := event.GetNexusOperationCompletedEventAttributes(); a != nil {
			terminal++
			if req.State != "succeeded" || a.ScheduledEventId != scheduled || !proto.Equal(a.Result, req.GetSuccess()) || len(event.Links) != 0 {
				return fmt.Errorf("invalid completion: %v", event)
			}
		}
		if a := event.GetNexusOperationFailedEventAttributes(); a != nil {
			terminal++
			if req.State != "failed" || a.ScheduledEventId != scheduled || a.Failure.GetCause().GetMessage() != "operation failed" {
				return fmt.Errorf("invalid failure: %v", event)
			}
		}
		if a := event.GetNexusOperationCanceledEventAttributes(); a != nil {
			terminal++
			if req.State != "canceled" || a.ScheduledEventId != scheduled || a.Failure.GetCause().GetMessage() != "operation canceled" || a.Failure.GetCause().GetCanceledFailureInfo() == nil {
				return fmt.Errorf("invalid cancellation: %v", event)
			}
		}
	}
	if started != 1 || terminal != 1 {
		return fmt.Errorf("%s after reload: started=%d terminal=%d", req.State, started, terminal)
	}
	fmt.Printf("verified %s and duplicate rejection after Go reload\n", req.State)
	return nil
}
