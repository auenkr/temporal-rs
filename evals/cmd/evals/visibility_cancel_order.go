package main

import (
	"context"
	"fmt"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	op "go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Read the cancellation child from the active History service while the real
// worker task is held. A Matching response alone does not prove persistence.
func (s *standaloneTargets) orderedCancel(ctx context.Context, api wf.WorkflowServiceClient, ns string, ack *wf.RespondNexusTaskCompletedRequest) error {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	history := op.NewNexusOperationServiceClient(conn)
	read := func() (*wf.DescribeNexusOperationExecutionResponse, error) {
		resp, err := history.DescribeNexusOperation(ctx, &op.DescribeNexusOperationRequest{
			NamespaceId: s.namespaceID, FrontendRequest: &wf.DescribeNexusOperationExecutionRequest{
				Namespace: ns, OperationId: "target-0", RunId: s.nexus[0], IncludeOutcome: true,
			},
		})
		d := resp.GetFrontendResponse()
		if err != nil || d.GetRunId() != s.nexus[0] || d.GetInfo().GetCancellationInfo().GetReason() != visibilityCancelReason {
			return nil, fmt.Errorf("History cancellation read: %v %v", d, err)
		}
		return d, nil
	}
	before, err := read()
	if err != nil {
		return err
	}
	info := before.GetInfo().GetCancellationInfo()
	s.cancelAttempt = info.GetAttempt()
	fmt.Printf("Held cancellation order=%s failed=%t attempt=%d state=%s prior_failure=%v prior_complete=%v\n",
		s.cancelOrder, s.failedNexus, s.cancelAttempt, info.GetState(), info.GetLastAttemptFailure(), info.GetLastAttemptCompleteTime())
	if before.GetInfo().GetStatus() != enumspb.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING ||
		info.GetState() != enumspb.NEXUS_OPERATION_CANCELLATION_STATE_SCHEDULED || s.cancelAttempt < 1 ||
		(s.cancelAttempt > 1 && (info.GetLastAttemptFailure() == nil || info.GetLastAttemptCompleteTime() == nil)) {
		return fmt.Errorf("unexpected held cancellation: %v", before)
	}
	respond := func() error {
		_, err := api.RespondNexusTaskCompleted(ctx, ack)
		return err
	}
	if s.cancelOrder == "ack-first" {
		if err := respond(); err != nil {
			return err
		}
		deadline := time.Now().Add(10 * time.Second)
		for {
			d, err := read()
			if err != nil {
				return err
			}
			child := d.GetInfo().GetCancellationInfo()
			if d.GetInfo().GetStatus() != enumspb.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING || child.GetAttempt() != s.cancelAttempt || time.Now().After(deadline) {
				return fmt.Errorf("waiting for persisted acknowledgment: %v", d)
			}
			if child.GetState() == enumspb.NEXUS_OPERATION_CANCELLATION_STATE_SUCCEEDED && child.GetLastAttemptCompleteTime() != nil && child.GetLastAttemptFailure() == nil {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		fmt.Println("History gate: running with successful cancellation before callback")
		return s.deliverCallback(ctx, ns, false)
	}
	if err := s.deliverCallback(ctx, ns, false); err != nil {
		return err
	}
	d, err := read()
	if err != nil {
		return err
	}
	want := enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED
	if s.failedNexus {
		want = enumspb.NEXUS_OPERATION_EXECUTION_STATUS_FAILED
	}
	child := d.GetInfo().GetCancellationInfo()
	if d.GetInfo().GetStatus() != want || child.GetAttempt() != s.cancelAttempt || child.GetState() != enumspb.NEXUS_OPERATION_CANCELLATION_STATE_SCHEDULED {
		return fmt.Errorf("callback did not close operation before acknowledgment: %v", d)
	}
	fmt.Println("History gate: terminal with scheduled cancellation before acknowledgment")
	return respond()
}
