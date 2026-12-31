package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Drop the decoded reply at the client boundary. Only the observer sees it.
// Retries use fresh connections, the original caller IDs and no learned run ID.
func signalReplacement(ctx context.Context, ns, impl string, loss *admissionLoss) error {
	ctx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	first, other := cluster.FrontendAddress, signalRustAddress
	if impl == cluster.Rust {
		first, other = other, first
	}
	var observed proto.Message
	drop := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if err := invoke(ctx, method, req, reply, cc, opts...); err != nil {
			return err
		}
		observed = proto.Clone(reply.(proto.Message))
		proto.Reset(reply.(proto.Message))
		return status.Error(codes.Unavailable, "lost signal reply")
	}
	connect := func(address string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
		return grpc.NewClient("passthrough:///"+address, append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())...)
	}
	conn, err := connect(first, grpc.WithUnaryInterceptor(drop))
	if err != nil {
		return err
	}
	defer conn.Close()
	api := wf.NewWorkflowServiceClient(conn)
	reader, err := connect(other)
	if err != nil {
		return err
	}
	defer reader.Close()
	var replays []func(wf.WorkflowServiceClient) error
	reset := os.Getenv("EVALS_RESET_REPLACEMENT") == "true"
	cases := []bool{false, true}
	if reset {
		cases = nil
		replays, err = lifecycleReplays(ctx, ns, api, wf.NewWorkflowServiceClient(reader), &observed)
		if err != nil {
			return err
		}
	}
	for _, indexed := range cases {
		id := "signal-loss-" + uuid.NewString()
		current := &commonpb.WorkflowExecution{WorkflowId: id}
		var runID string
		var calls []func(wf.WorkflowServiceClient) (proto.Message, error)
		var replies []proto.Message
		want := make(map[string]string)
		for _, name := range []string{"create", "existing", "signal"} {
			key := "caller-" + uuid.NewString()
			want[key] = name
			var call func(wf.WorkflowServiceClient) (proto.Message, error)
			if name == "signal" {
				req := &wf.SignalWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: current, RequestId: key, SignalName: name}
				call = func(client wf.WorkflowServiceClient) (proto.Message, error) {
					return client.SignalWorkflowExecution(ctx, proto.CloneOf(req))
				}
			} else {
				req := &wf.SignalWithStartWorkflowExecutionRequest{
					Namespace: ns, WorkflowId: id, RequestId: key, SignalName: name,
					WorkflowType: &commonpb.WorkflowType{Name: "SignalReplacement"},
					TaskQueue:    &taskqueuepb.TaskQueue{Name: id},
				}
				if indexed {
					value, err := converter.GetDefaultDataConverter().ToPayload([]string{"probe-1"})
					if err != nil {
						return err
					}
					req.SearchAttributes = &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{"TemporalChangeVersion": value}}
				}
				call = func(client wf.WorkflowServiceClient) (proto.Message, error) {
					return client.SignalWithStartWorkflowExecution(ctx, proto.CloneOf(req))
				}
			}
			observed = nil
			if _, err := call(api); status.Code(err) != codes.Unavailable || observed == nil {
				return fmt.Errorf("%s expected withheld success: %v %v", name, observed, err)
			}
			var link *commonpb.Link
			switch r := observed.(type) {
			case *wf.SignalWithStartWorkflowExecutionResponse:
				if name == "create" {
					runID = r.RunId
				}
				if runID == "" || r.RunId != runID || r.FirstExecutionRunId != runID || r.Started != (name == "create") {
					return fmt.Errorf("%s run mismatch: %v", name, r)
				}
				link = r.SignalLink
			case *wf.SignalWorkflowExecutionResponse:
				link = r.Link
			}
			event := link.GetWorkflowEvent()
			ref := event.GetRequestIdRef()
			if event.GetWorkflowId() != id || event.GetRunId() != runID || event.GetNamespace() != ns || ref.GetRequestId() != key || ref.GetEventType() != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
				return fmt.Errorf("%s incorrect link: %v", name, link)
			}
			calls, replies = append(calls, call), append(replies, observed)
		}
		before, err := fullLocalHistory(ctx, wf.NewWorkflowServiceClient(reader), ns, current)
		if err != nil {
			return err
		}
		starts := 0
		for _, event := range before.Events {
			if s := event.GetWorkflowExecutionStartedEventAttributes(); s != nil {
				starts++
				if s.FirstExecutionRunId != runID {
					return fmt.Errorf("wrong chain: %v", s)
				}
			}
			if s := event.GetWorkflowExecutionSignaledEventAttributes(); s != nil {
				if name, ok := want[s.RequestId]; !ok || name != s.SignalName {
					return fmt.Errorf("extra or incorrect signal %v", s)
				}
				delete(want, s.RequestId)
			}
		}
		if starts != 1 || len(want) != 0 {
			return fmt.Errorf("starts=%d missing=%v", starts, want)
		}
		replays = append(replays, func(client wf.WorkflowServiceClient) error {
			for i, call := range calls {
				got, err := call(client)
				if err != nil || !proto.Equal(got, replies[i]) {
					return fmt.Errorf("indexed=%t retry=%d got=%v want=%v err=%v", indexed, i, got, replies[i], err)
				}
			}
			after, err := fullLocalHistory(ctx, client, ns, current)
			if err != nil || !proto.Equal(before, after) {
				return fmt.Errorf("indexed=%t changed history for %s: %v %v", indexed, runID, after, err)
			}
			return nil
		})
	}
	if err := loss.crash(impl); err != nil {
		return err
	}
	if err := loss.restart(impl); err != nil {
		return err
	}
	for _, address := range []string{other, first} {
		fresh, err := connect(address)
		if err != nil {
			return err
		}
		defer fresh.Close()
		for _, replay := range replays {
			if err := replay(wf.NewWorkflowServiceClient(fresh)); err != nil {
				return fmt.Errorf("listener %s: %w", address, err)
			}
		}
	}
	if reset {
		fmt.Printf("Lifecycle replacement frontend=%s losses=4 retries=8 cancellations=2 successors=2 duplicates=0\n", impl)
		return nil
	}
	fmt.Printf("Signal replacement frontend=%s losses=6 retries=12 runs=2 signals=6 duplicates=0\n", impl)
	return nil
}
