package scenarios

import (
	"context"
	"fmt"
	"strings"
	"time"

	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	h "go.temporal.io/server/api/historyservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	op "go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func describeDifferences(a, b proto.Message) string {
	var names []string
	fields := a.ProtoReflect().Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		field := fields.Get(i)
		left, right := a.ProtoReflect(), b.ProtoReflect()
		if left.Has(field) != right.Has(field) || !left.Get(field).Equal(right.Get(field)) {
			name := string(field.Name())
			if field.Kind() == protoreflect.MessageKind && !field.IsList() && !field.IsMap() && left.Has(field) && right.Has(field) {
				name += "." + describeDifferences(left.Get(field).Message().Interface(), right.Get(field).Message().Interface())
			}
			names = append(names, name)
		}
	}
	return strings.Join(names, ",")
}

func describeSwap(ctx context.Context, client op.NexusOperationServiceClient, namespace string, key nexusSyncKey, token []byte, row nexusSyncRow, completion *h.CompleteNexusOperationChasmRequest) (*wf.DescribeNexusOperationExecutionResponse, error) {
	call, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	response, err := client.DescribeNexusOperation(call, &op.DescribeNexusOperationRequest{NamespaceId: key.ns, FrontendRequest: &wf.DescribeNexusOperationExecutionRequest{
		Namespace: namespace, OperationId: key.id, RunId: key.run, IncludeInput: true, IncludeOutcome: true, LongPollToken: token,
	}})
	if err != nil {
		return nil, err
	}
	desc := response.GetFrontendResponse()
	info := desc.GetInfo()
	input, err := converter.GetDefaultDataConverter().ToPayload("input")
	if err != nil || desc.GetRunId() != key.run || info.GetOperationId() != key.id || info.GetRunId() != key.run || info.GetOperationToken() != "async-token" || info.GetNexusHeader()["x-cancel-control"] != key.id || !proto.Equal(input, desc.GetInput()) {
		return nil, fmt.Errorf("identity, token, header or input mismatch")
	}
	var ref p.ChasmComponentRef
	if proto.Unmarshal(desc.LongPollToken, &ref) != nil || ref.NamespaceId != key.ns || ref.BusinessId != key.id || ref.RunId != key.run || !proto.Equal(ref.ExecutionVersionedTransition, row.transition) {
		return nil, fmt.Errorf("incorrect Describe reference at transition %d", row.transition.TransitionCount)
	}
	if info.GetStateTransitionCount() != row.transition.TransitionCount || info.GetStateSizeBytes() <= 0 {
		return nil, fmt.Errorf("unexpected Describe count=%d size=%d", info.GetStateTransitionCount(), info.GetStateSizeBytes())
	}
	ci := info.GetCancellationInfo()
	if ci.GetAttempt() != 1 || ci.GetState() != enums.NEXUS_OPERATION_CANCELLATION_STATE_SUCCEEDED || ci.GetReason() != cancelReason || ci.GetRequestedTime() == nil || ci.GetLastAttemptCompleteTime() == nil {
		return nil, fmt.Errorf("missing acknowledged cancellation")
	}
	if completion == nil {
		if info.Status != enums.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING || info.State != enums.PENDING_NEXUS_OPERATION_STATE_STARTED || info.CloseTime != nil || desc.Outcome != nil {
			return nil, fmt.Errorf("unexpected open operation")
		}
	} else if info.Status != enums.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED || info.CloseTime == nil || !proto.Equal(desc.GetFailure(), completion.GetFailure()) {
		return nil, fmt.Errorf("unexpected canceled outcome")
	}
	fmt.Printf("Nexus describe status=%v transition=%d count=%d size=%d changedToken=%t\n", info.Status, row.transition.TransitionCount, info.StateTransitionCount, info.StateSizeBytes, len(token) != 0)
	return desc, nil
}

func describeGuards(ctx context.Context, client op.NexusOperationServiceClient, namespace string, key nexusSyncKey, token []byte) error {
	request := &op.DescribeNexusOperationRequest{NamespaceId: key.ns, FrontendRequest: &wf.DescribeNexusOperationExecutionRequest{Namespace: namespace, OperationId: key.id}}
	plain, err := client.DescribeNexusOperation(ctx, request)
	if err != nil || plain.GetFrontendResponse().GetRunId() != key.run || plain.GetFrontendResponse().GetInput() != nil || plain.GetFrontendResponse().GetOutcome() != nil {
		return fmt.Errorf("current run projection: %v", err)
	}
	var ref p.ChasmComponentRef
	if err := proto.Unmarshal(token, &ref); err != nil {
		return err
	}
	ref.BusinessId += "-other"
	foreign, err := proto.Marshal(&ref)
	if err != nil {
		return err
	}
	for _, test := range []struct {
		token []byte
		want  string
	}{{[]byte{0xff}, "invalid long poll token"}, {foreign, "long poll token does not match execution"}} {
		request.FrontendRequest.LongPollToken = test.token
		_, err := client.DescribeNexusOperation(ctx, request)
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != test.want {
			return fmt.Errorf("want %s: %v", test.want, err)
		}
	}
	request.FrontendRequest.LongPollToken = token
	call, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	start := time.Now()
	empty, err := client.DescribeNexusOperation(call, request)
	if err != nil || time.Since(start) < time.Second || !proto.Equal(empty.GetFrontendResponse(), &wf.DescribeNexusOperationExecutionResponse{}) {
		return fmt.Errorf("unchanged long poll elapsed=%v: %v", time.Since(start), err)
	}
	return nil
}

func describeFuture(ctx context.Context, client op.NexusOperationServiceClient, namespace string, key nexusSyncKey, token []byte) error {
	for _, epoch := range []bool{false, true} {
		var ref p.ChasmComponentRef
		if err := proto.Unmarshal(token, &ref); err != nil {
			return err
		}
		if epoch {
			ref.ExecutionVersionedTransition.NamespaceFailoverVersion++
			ref.ExecutionVersionedTransition.TransitionCount = 1
		} else {
			ref.ExecutionVersionedTransition.TransitionCount++
		}
		future, err := proto.Marshal(&ref)
		if err != nil {
			return err
		}
		call, cancel := context.WithTimeout(ctx, 5*time.Second)
		resp, err := client.DescribeNexusOperation(call, &op.DescribeNexusOperationRequest{NamespaceId: key.ns, FrontendRequest: &wf.DescribeNexusOperationExecutionRequest{
			Namespace: namespace, OperationId: key.id, RunId: key.run, LongPollToken: future,
		}})
		cancel()
		fmt.Printf("Nexus future epoch=%t response=%t err=%v\n", epoch, resp != nil, err)
		if resp != nil || status.Code(err) != codes.Unknown || status.Convert(err).Message() != "cached mutable state could potentially be stale" {
			return fmt.Errorf("expected future reference rejection")
		}
	}
	return nil
}

// Observe both sends before allowing the writer to advance the operation.
func pendingDescribe(ctx context.Context, namespace string, key nexusSyncKey, token []byte) (func(*wf.DescribeNexusOperationExecutionResponse) error, error) {
	sent := make(closePollSent, 2)
	type result struct {
		received time.Time
		explicit bool
		response *op.DescribeNexusOperationResponse
		err      error
	}
	done := make(chan result, 2)
	for _, run := range []string{key.run, ""} {
		conn, err := historyConn(ctx, grpc.WithDisableRetry(), grpc.WithStatsHandler(sent))
		if err != nil {
			return nil, err
		}
		go func() {
			defer conn.Close()
			call, cancel := context.WithTimeout(ctx, 8*time.Second)
			defer cancel()
			resp, err := op.NewNexusOperationServiceClient(conn).DescribeNexusOperation(call, &op.DescribeNexusOperationRequest{NamespaceId: key.ns, FrontendRequest: &wf.DescribeNexusOperationExecutionRequest{
				Namespace: namespace, OperationId: key.id, RunId: run, LongPollToken: token, IncludeInput: true, IncludeOutcome: true,
			}})
			done <- result{time.Now(), run != "", resp, err}
		}()
	}
	for range 2 {
		select {
		case <-sent:
		case r := <-done:
			return nil, fmt.Errorf("Describe returned before both sends: %v", r.err)
		}
	}
	select {
	case r := <-done:
		return nil, fmt.Errorf("Describe returned before mutation: %v", r.err)
	case <-time.After(500 * time.Millisecond):
	}
	beforeWrite := time.Now()
	return func(want *wf.DescribeNexusOperationExecutionResponse) error {
		for range 2 {
			r := <-done
			got := r.response.GetFrontendResponse()
			// Running duration is sampled at projection time. Bound it by the
			// write and receipt on this runner, then compare every other field.
			if got.GetInfo() != nil && want.Info.CloseTime == nil {
				duration := got.Info.ExecutionDuration
				sampled := got.Info.ScheduleTime.AsTime().Add(duration.AsDuration())
				if !duration.IsValid() || sampled.Before(beforeWrite) || sampled.After(r.received) {
					return fmt.Errorf("running duration outside mutation window: %v <= %v <= %v", beforeWrite, sampled, r.received)
				}
				got.Info.ExecutionDuration = want.Info.ExecutionDuration
			}
			if r.err != nil || !proto.Equal(got, want) {
				if got != nil {
					fmt.Printf("wake differences=%s size=%d fresh=%d count=%d fresh=%d\n", describeDifferences(got, want), got.GetInfo().GetStateSizeBytes(), want.Info.StateSizeBytes, got.GetInfo().GetStateTransitionCount(), want.Info.StateTransitionCount)
				}
				return fmt.Errorf("Describe wake mismatch explicit=%t transition=%d: %v", r.explicit, want.Info.StateTransitionCount, r.err)
			}
			fmt.Printf("Nexus Describe wake matched explicit=%t transition=%d\n", r.explicit, want.Info.StateTransitionCount)
		}
		return nil
	}, nil
}
